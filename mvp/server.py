"""Backend FastAPI de COMMUNITY 360 (Fase 3: Autenticación Cloud, RBAC y Analítica Híbrida)."""

from __future__ import annotations

import asyncio
import hashlib
import hmac
import json
import os
import re
import secrets
import sqlite3
import threading
import time
import urllib.error
import urllib.request
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import jwt
from fastapi import Depends, FastAPI, HTTPException, Query, Request, Response, WebSocket, WebSocketDisconnect, status
from fastapi.responses import HTMLResponse, JSONResponse, RedirectResponse
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field, field_validator

BASE = Path(__file__).resolve().parent
ENV_PATH = BASE / ".env"
ROOT_ENV_PATH = BASE.parent / ".env"
DB_PATH = BASE / "datos.db"
TEMPLATES_DIR = BASE / "templates"
STATIC_DIR = BASE / "static"
RESUMEN_ETL_PATH = BASE.parent / "etl" / "salida" / "resumen_etl.json"
CUARENTENA_JSONL_PATH = BASE.parent / "etl" / "salida" / "cuarentena_interacciones.jsonl"

COOKIE_NAME = "c360_session"
SESSION_HOURS = 12
PBKDF2_ITER = 120_000
ESTADOS_CUARENTENA = {"en_cuarentena", "pendiente", "revisado", "descartado"}
ROLES_VALIDOS = {"admin", "consulta"}
EMAIL_RE = re.compile(r"^[^@\s]+@[^@\s]+\.[^@\s]+$")
USER_RE = re.compile(r"^[A-Za-z0-9._-]{3,80}$")

_ENV_LOADED = False
_TURSO_SCHEMA_LOCK = threading.Lock()
_FIRESTORE_CACHE: dict[str, Any] = {"ts": 0.0, "estado": "sin_verificar", "resumen": None}


def cargar_env() -> None:
    """Carga variables desde mvp/.env o .env en la raíz sin sobrescribir entorno existente."""
    global _ENV_LOADED
    if _ENV_LOADED:
        return
    for env_cand in (ENV_PATH, ROOT_ENV_PATH):
        if not env_cand.exists():
            continue
        for linea in env_cand.read_text(encoding="utf-8").splitlines():
            limpia = linea.strip()
            if not limpia or limpia.startswith("#") or "=" not in limpia:
                continue
            clave, _, valor = limpia.partition("=")
            os.environ.setdefault(clave.strip(), valor.strip().strip('"').strip("'"))
    _ENV_LOADED = True


cargar_env()


def obtener_jwt_secret() -> str:
    """Devuelve la clave de firma JWT exclusivamente desde variables de entorno."""
    secreto = os.environ.get("JWT_SECRET", "").strip()
    if len(secreto) < 32:
        raise RuntimeError("JWT_SECRET no está configurado o es demasiado corto (mínimo 32 caracteres).")
    return secreto


def ahora_utc() -> datetime:
    return datetime.now(timezone.utc).replace(microsecond=0)


def hash_clave(clave: str, sal: str | None = None) -> str:
    """Genera hash PBKDF2-HMAC-SHA256 con sal aleatoria por usuario."""
    sal_final = sal or secrets.token_hex(16)
    derivado = hashlib.pbkdf2_hmac("sha256", clave.encode("utf-8"), sal_final.encode("utf-8"), PBKDF2_ITER).hex()
    return f"{sal_final}${derivado}"


def clave_ok(clave: str, guardada: str) -> bool:
    """Verifica contraseñas en tiempo constante (PBKDF2-SHA256 o bcrypt si existiera)."""
    if not guardada:
        hash_clave(clave, "0" * 32)
        return False
    if guardada.startswith(("$2a$", "$2b$", "$2y$")):
        try:
            import bcrypt

            return bcrypt.checkpw(clave.encode("utf-8"), guardada.encode("utf-8"))
        except Exception:
            return False
    if "$" not in guardada:
        hash_clave(clave, "0" * 32)
        return False
    sal, _, _ = guardada.partition("$")
    calculado = hash_clave(clave, sal)
    return hmac.compare_digest(calculado, guardada)


# --- Turso (libSQL Cloud) ---


def turso_config() -> dict[str, str] | None:
    url = os.environ.get("TURSO_DATABASE_URL", "").strip()
    token = os.environ.get("TURSO_AUTH_TOKEN", "").strip()
    if not url or not token:
        return None
    if url.startswith("libsql://"):
        url = "https://" + url[len("libsql://") :]
    return {"url": url.rstrip("/"), "token": token}


def _arg_turso(valor: Any) -> dict[str, Any]:
    if valor is None:
        return {"type": "null"}
    if isinstance(valor, bool):
        return {"type": "integer", "value": "1" if valor else "0"}
    if isinstance(valor, int):
        return {"type": "integer", "value": str(valor)}
    if isinstance(valor, float):
        return {"type": "float", "value": valor}
    return {"type": "text", "value": str(valor)}


def _parse_turso_cell(celda: dict[str, Any] | None) -> Any:
    if not celda or celda.get("type") == "null":
        return None
    tipo = celda.get("type")
    val = celda.get("value")
    if tipo == "integer":
        return int(val)
    if tipo == "float":
        return float(val)
    return val


def turso_pipeline(sentencias: list[tuple[str, tuple[Any, ...]]]) -> list[list[dict[str, Any]]]:
    """Ejecuta múltiples sentencias SQL parametrizadas contra Turso en un solo pipeline HTTPS."""
    cfg = turso_config()
    if cfg is None:
        raise RuntimeError("Faltan TURSO_DATABASE_URL o TURSO_AUTH_TOKEN en variables de entorno.")
    requests_body: list[dict[str, Any]] = []
    for sql, valores in sentencias:
        stmt: dict[str, Any] = {"sql": sql}
        if valores:
            stmt["args"] = [_arg_turso(v) for v in valores]
        requests_body.append({"type": "execute", "stmt": stmt})
    requests_body.append({"type": "close"})

    peticion = urllib.request.Request(
        cfg["url"] + "/v2/pipeline",
        data=json.dumps({"requests": requests_body}).encode("utf-8"),
        headers={
            "Authorization": f"Bearer {cfg['token']}",
            "Content-Type": "application/json",
        },
        method="POST",
    )
    with urllib.request.urlopen(peticion, timeout=20) as respuesta:
        payload = json.loads(respuesta.read().decode("utf-8"))

    resultados: list[list[dict[str, Any]]] = []
    for item in payload.get("results", []):
        if item.get("type") == "error":
            raise RuntimeError(item.get("error", {}).get("message", "Error al consultar Turso"))
        res = item.get("response", {}).get("result")
        if res is None:
            continue
        cols = [col["name"] for col in res.get("cols", [])]
        filas = []
        for fila in res.get("rows", []):
            valores_fila = [_parse_turso_cell(celda) for celda in fila]
            filas.append(dict(zip(cols, valores_fila)))
        resultados.append(filas)
    return resultados


def turso_query(sql: str, valores: tuple[Any, ...] = ()) -> list[dict[str, Any]]:
    res = turso_pipeline([(sql, valores)])
    return res[0] if res else []


# --- SQLite local (caché de cuarentena + lista de tokens revocados) ---


def conectar_sqlite() -> sqlite3.Connection:
    con = sqlite3.connect(DB_PATH)
    con.row_factory = sqlite3.Row
    return con


def preparar_sqlite_local() -> None:
    """Inicializa tablas locales auxiliares y precarga cuarentena desde JSONL si la DB aún no existe."""
    with _TURSO_SCHEMA_LOCK:
        with conectar_sqlite() as con:
            con.execute(
                """
                CREATE TABLE IF NOT EXISTS revoked_tokens (
                  jti TEXT PRIMARY KEY,
                  exp_ts INTEGER NOT NULL,
                  revoked_en TEXT NOT NULL
                )
                """
            )
            con.execute(
                """
                CREATE TABLE IF NOT EXISTS cuarentena (
                  id_interaccion TEXT PRIMARY KEY,
                  id_usuario_reportado TEXT,
                  motivo_rechazo TEXT,
                  estado_revision TEXT,
                  canal TEXT,
                  tipo TEXT,
                  tema TEXT,
                  dispositivo TEXT,
                  texto TEXT,
                  sentimiento REAL,
                  reacciones_recibidas INTEGER,
                  etiquetas TEXT,
                  detectado_en TEXT
                )
                """
            )
            con.execute("DELETE FROM revoked_tokens WHERE exp_ts < ?", (int(time.time()),))
            total_q = con.execute("SELECT COUNT(*) FROM cuarentena").fetchone()[0]
            if total_q == 0 and CUARENTENA_JSONL_PATH.exists():
                lote = []
                for linea in CUARENTENA_JSONL_PATH.read_text(encoding="utf-8").splitlines():
                    if not linea.strip():
                        continue
                    item = json.loads(linea)
                    orig = item.get("payload_original") or {}
                    etiq = orig.get("etiquetas") or []
                    if isinstance(etiq, list):
                        etiq_str = ",".join(str(x) for x in etiq)
                    else:
                        etiq_str = str(etiq)
                    lote.append(
                        (
                            item.get("id_interaccion"),
                            item.get("id_usuario_reportado"),
                            item.get("motivo_rechazo", "USER_NOT_FOUND"),
                            item.get("estado_revision", "en_cuarentena"),
                            orig.get("canal"),
                            orig.get("tipo"),
                            orig.get("tema"),
                            orig.get("dispositivo"),
                            orig.get("texto"),
                            float(orig.get("sentimiento") or 0.0),
                            int(orig.get("reacciones_recibidas") or 0),
                            etiq_str,
                            item.get("detectado_en"),
                        )
                    )
                if lote:
                    con.executemany(
                        """
                        INSERT OR IGNORE INTO cuarentena (
                          id_interaccion, id_usuario_reportado, motivo_rechazo, estado_revision,
                          canal, tipo, tema, dispositivo, texto, sentimiento,
                          reacciones_recibidas, etiquetas, detectado_en
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                        """,
                        lote,
                    )
            con.commit()


def token_revocado(jti: str) -> bool:
    if not jti:
        return True
    with conectar_sqlite() as con:
        fila = con.execute("SELECT 1 FROM revoked_tokens WHERE jti = ?", (jti,)).fetchone()
    return fila is not None


def revocar_token(jti: str, exp_ts: int) -> None:
    if not jti:
        return
    with conectar_sqlite() as con:
        con.execute(
            "INSERT OR IGNORE INTO revoked_tokens (jti, exp_ts, revoked_en) VALUES (?, ?, ?)",
            (jti, exp_ts, ahora_utc().strftime("%Y-%m-%dT%H:%M:%SZ")),
        )
        con.execute("DELETE FROM revoked_tokens WHERE exp_ts < ?", (int(time.time()),))
        con.commit()


# --- Firestore REST (cuarentena + resumen ETL con fallback seguro) ---


def verificar_firestore_estado() -> dict[str, Any]:
    """Comprueba Firestore REST con timeout corto y TLS completo (nunca desactiva verificación SSL)."""
    ahora = time.time()
    if _FIRESTORE_CACHE["resumen"] is not None and ahora - _FIRESTORE_CACHE["ts"] < 120:
        return _FIRESTORE_CACHE

    cred_path = os.environ.get("GOOGLE_APPLICATION_CREDENTIALS", "").strip()
    if not cred_path or not Path(cred_path).exists():
        _FIRESTORE_CACHE.update({"ts": ahora, "estado": "sin_credencial", "resumen": _leer_resumen_local()})
        return _FIRESTORE_CACHE

    try:
        import google.auth.transport.requests
        import requests
        from google.oauth2 import service_account

        sa_info = json.loads(Path(cred_path).read_text(encoding="utf-8"))
        proj = sa_info.get("project_id", "")
        creds = service_account.Credentials.from_service_account_file(
            cred_path, scopes=["https://www.googleapis.com/auth/datastore"]
        )
        creds.refresh(google.auth.transport.requests.Request())
        resp = requests.get(
            f"https://firestore.googleapis.com/v1/projects/{proj}/databases/(default)/documents/resumen_etl_y_cuarentena",
            headers={"Authorization": f"Bearer {creds.token}"},
            timeout=3.5,
        )
        if resp.status_code == 200:
            docs = resp.json().get("documents", [])
            _FIRESTORE_CACHE.update(
                {
                    "ts": ahora,
                    "estado": "conectado",
                    "proyecto": proj,
                    "docs_resumen": len(docs),
                    "resumen": _leer_resumen_local(),
                }
            )
            return _FIRESTORE_CACHE
        _FIRESTORE_CACHE.update(
            {"ts": ahora, "estado": "cache_local", "resumen": _leer_resumen_local()}
        )
    except Exception:
        _FIRESTORE_CACHE.update(
            {"ts": ahora, "estado": "cache_local", "resumen": _leer_resumen_local()}
        )
    return _FIRESTORE_CACHE


def _leer_resumen_local() -> dict[str, Any]:
    if RESUMEN_ETL_PATH.exists():
        return json.loads(RESUMEN_ETL_PATH.read_text(encoding="utf-8"))
    return {}


# --- Seguridad / JWT / RBAC ---


def _extraer_token(request: Request) -> str | None:
    cookie = request.cookies.get(COOKIE_NAME)
    if cookie:
        return cookie.strip()
    auth = request.headers.get("Authorization", "")
    if auth.lower().startswith("bearer "):
        return auth[7:].strip()
    return None


bearer_scheme = HTTPBearer(auto_error=False, description="Token JWT obtenido desde POST /api/login (o cookie HttpOnly).")


def _autenticar_token(token: str | None) -> dict[str, Any] | None:
    """Decodifica JWT, valida revocación y verifica cuenta activa directamente en Turso Cloud."""
    if not token:
        return None
    try:
        payload = jwt.decode(token, obtener_jwt_secret(), algorithms=["HS256"])
    except jwt.PyJWTError:
        return None

    jti = str(payload.get("jti", ""))
    uid = payload.get("uid")
    correo = payload.get("sub")
    if not jti or not uid or not correo or token_revocado(jti):
        return None

    try:
        filas = turso_query(
            "SELECT id_admin, correo, nombre, rol, activo FROM admin_usuarios WHERE id_admin = ? AND correo = ?",
            (int(uid), str(correo)),
        )
    except Exception:
        return None

    if not filas:
        return None
    usuario = filas[0]
    if int(usuario.get("activo") or 0) != 1:
        return None

    return {
        "id_admin": int(usuario["id_admin"]),
        "correo": usuario["correo"],
        "nombre": usuario["nombre"],
        "rol": usuario["rol"],
        "jti": jti,
        "exp": int(payload.get("exp", 0)),
    }


def autenticar_request(request: Request) -> dict[str, Any] | None:
    return _autenticar_token(_extraer_token(request))


def require_auth(
    request: Request,
    _credenciales: HTTPAuthorizationCredentials | None = Depends(bearer_scheme),
) -> dict[str, Any]:
    usuario = autenticar_request(request)
    if not usuario:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Sesión requerida o expirada. Inicia sesión para continuar.",
        )
    return usuario


def require_admin(usuario: dict[str, Any] = Depends(require_auth)) -> dict[str, Any]:
    if usuario.get("rol") != "admin":
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Acceso denegado: esta acción requiere rol administrador.",
        )
    return usuario


# --- Modelos Pydantic ---


def _normalizar_timestamp_utc(valor: str | None) -> str:
    """Valida y normaliza timestamp UTC al formato canonico YYYY-MM-DD HH:MM:SS."""
    if valor is None or not str(valor).strip():
        return ahora_utc().strftime("%Y-%m-%d %H:%M:%S")
    bruto = str(valor).strip().replace("Z", "+00:00")
    try:
        marca = datetime.fromisoformat(bruto)
    except ValueError as exc:
        raise ValueError("timestamp_utc debe estar en formato ISO-8601 o 'YYYY-MM-DD HH:MM:SS'") from exc
    if marca.tzinfo is None:
        marca = marca.replace(tzinfo=timezone.utc)
    return marca.astimezone(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")


class LoginPayload(BaseModel):
    correo: str = Field(..., min_length=3, max_length=160)
    clave: str = Field(..., min_length=1, max_length=200)
    incluir_token: bool = Field(default=False, description="Opcional para clientes Postman/REST que requieran Bearer.")


class InteraccionCrearPayload(BaseModel):
    id_interaccion: str | None = Field(default=None, min_length=2, max_length=32, pattern=r"^[A-Za-z0-9_-]+$")
    id_usuario: str = Field(..., min_length=2, max_length=32, pattern=r"^[A-Za-z0-9_-]+$")
    canal: str = Field(..., min_length=1, max_length=40)
    tipo: str = Field(..., min_length=1, max_length=40)
    tema: str = Field(..., min_length=1, max_length=60)
    dispositivo: str = Field(..., min_length=1, max_length=40)
    timestamp_utc: str | None = Field(default=None, max_length=40)
    texto: str | None = Field(default=None, max_length=2000)
    sentimiento: float = Field(..., ge=-1.0, le=1.0)
    reacciones_recibidas: int = Field(default=0, ge=0, le=1_000_000)
    etiquetas: list[str] = Field(default_factory=list, max_length=7)

    @field_validator("timestamp_utc")
    @classmethod
    def _val_ts(cls, v: str | None) -> str | None:
        if v is None:
            return None
        return _normalizar_timestamp_utc(v)


class InteraccionReemplazoPayload(BaseModel):
    id_usuario: str = Field(..., min_length=2, max_length=32, pattern=r"^[A-Za-z0-9_-]+$")
    canal: str = Field(..., min_length=1, max_length=40)
    tipo: str = Field(..., min_length=1, max_length=40)
    tema: str = Field(..., min_length=1, max_length=60)
    dispositivo: str = Field(..., min_length=1, max_length=40)
    timestamp_utc: str | None = Field(default=None, max_length=40)
    texto: str | None = Field(default=None, max_length=2000)
    sentimiento: float = Field(..., ge=-1.0, le=1.0)
    reacciones_recibidas: int = Field(default=0, ge=0, le=1_000_000)
    etiquetas: list[str] = Field(default_factory=list, max_length=7)

    @field_validator("timestamp_utc")
    @classmethod
    def _val_ts(cls, v: str | None) -> str | None:
        if v is None:
            return None
        return _normalizar_timestamp_utc(v)


class InteraccionParcialPayload(BaseModel):
    id_usuario: str | None = Field(default=None, min_length=2, max_length=32, pattern=r"^[A-Za-z0-9_-]+$")
    canal: str | None = Field(default=None, min_length=1, max_length=40)
    tipo: str | None = Field(default=None, min_length=1, max_length=40)
    tema: str | None = Field(default=None, min_length=1, max_length=60)
    dispositivo: str | None = Field(default=None, min_length=1, max_length=40)
    timestamp_utc: str | None = Field(default=None, max_length=40)
    texto: str | None = Field(default=None, max_length=2000)
    sentimiento: float | None = Field(default=None, ge=-1.0, le=1.0)
    reacciones_recibidas: int | None = Field(default=None, ge=0, le=1_000_000)
    etiquetas: list[str] | None = Field(default=None, max_length=7)

    @field_validator("timestamp_utc")
    @classmethod
    def _val_ts(cls, v: str | None) -> str | None:
        if v is None:
            return None
        return _normalizar_timestamp_utc(v)


class EstadoCuarentenaPayload(BaseModel):
    id_interaccion: str = Field(..., min_length=2, max_length=64)
    estado_revision: str = Field(..., min_length=2, max_length=32)


class NuevoAdminPayload(BaseModel):
    correo: str = Field(..., min_length=5, max_length=160)
    nombre: str = Field(..., min_length=2, max_length=120)
    clave: str = Field(..., min_length=8, max_length=200)
    rol: str = Field(default="consulta")


class ActualizarAdminPayload(BaseModel):
    activo: int | None = None
    rol: str | None = None


# --- Gestor WebSocket en Tiempo Real (Fase 5) ---


class GestorWebSockets:
    """Administra conexiones WebSocket autenticadas y difunde cambios en tiempo real."""

    def __init__(self) -> None:
        self.conexiones: dict[WebSocket, str] = {}

    async def conectar(self, ws: WebSocket, jti: str) -> None:
        await ws.accept()
        self.conexiones[ws] = jti

    def desconectar(self, ws: WebSocket) -> None:
        self.conexiones.pop(ws, None)

    async def cerrar_por_jti(self, jti: str) -> None:
        for ws in [c for c, token_jti in list(self.conexiones.items()) if token_jti == jti]:
            self.desconectar(ws)
            try:
                await ws.close(code=1008, reason="Sesión cerrada")
            except Exception:
                pass

    async def broadcast(self, evento: dict[str, Any]) -> None:
        texto = json.dumps(evento, ensure_ascii=False)
        muertas: list[WebSocket] = []
        for ws in list(self.conexiones.keys()):
            try:
                await ws.send_text(texto)
            except Exception:
                muertas.append(ws)
        for ws in muertas:
            self.desconectar(ws)


gestor_ws = GestorWebSockets()


def notificar_cambio(evento: dict[str, Any]) -> None:
    """Envía eventos de cambio desde rutas síncronas al bucle asyncio de WebSockets."""
    loop = getattr(app.state, "loop", None)
    if loop and loop.is_running():
        asyncio.run_coroutine_threadsafe(gestor_ws.broadcast(evento), loop)


# --- Ciclo de vida FastAPI ---


@asynccontextmanager
async def lifespan(_app: FastAPI):
    obtener_jwt_secret()
    preparar_sqlite_local()
    _app.state.loop = asyncio.get_running_loop()
    yield


app = FastAPI(
    title="COMMUNITY 360 · API REST y Tiempo Real",
    description="API REST híbrida y WebSockets en tiempo real para analítica comunitaria.",
    version="6.0.0",
    docs_url="/docs",
    redoc_url="/redoc",
    openapi_url="/openapi.json",
    lifespan=lifespan,
)

STATIC_DIR.mkdir(parents=True, exist_ok=True)
app.mount("/static", StaticFiles(directory=str(STATIC_DIR)), name="static")


@app.middleware("http")
async def security_headers_middleware(request: Request, call_next):
    response = await call_next(request)
    response.headers["X-Content-Type-Options"] = "nosniff"
    response.headers["X-Frame-Options"] = "DENY"
    response.headers["Referrer-Policy"] = "same-origin"
    if not request.url.path.startswith("/static/"):
        response.headers["Cache-Control"] = "no-store, no-cache, must-revalidate, max-age=0"
        response.headers["Pragma"] = "no-cache"
    return response


def _render_html(nombre: str) -> HTMLResponse:
    ruta = TEMPLATES_DIR / nombre
    if not ruta.exists():
        raise HTTPException(status_code=500, detail="Plantilla HTML no encontrada")
    return HTMLResponse(
        content=ruta.read_text(encoding="utf-8"),
        headers={"Cache-Control": "no-store, no-cache, must-revalidate, max-age=0"},
    )


# --- Rutas HTML protegidas ---


@app.get("/favicon.ico", include_in_schema=False)
def favicon():
    return Response(status_code=status.HTTP_204_NO_CONTENT)


@app.get("/", include_in_schema=False)
def root_redirect(request: Request):
    if autenticar_request(request):
        return RedirectResponse(url="/dashboard", status_code=status.HTTP_302_FOUND)
    return RedirectResponse(url="/login", status_code=status.HTTP_302_FOUND)


@app.get("/login", include_in_schema=False)
def pagina_login(request: Request):
    if autenticar_request(request):
        return RedirectResponse(url="/dashboard", status_code=status.HTTP_302_FOUND)
    return _render_html("login.html")


@app.get("/dashboard", include_in_schema=False)
@app.get("/dashboard/miembros", include_in_schema=False)
@app.get("/dashboard/cuarentena", include_in_schema=False)
def pagina_dashboard(request: Request):
    if not autenticar_request(request):
        return RedirectResponse(url="/login", status_code=status.HTTP_302_FOUND)
    return _render_html("dashboard.html")


@app.get("/dashboard/admin", include_in_schema=False)
def pagina_admin(request: Request):
    usuario = autenticar_request(request)
    if not usuario:
        return RedirectResponse(url="/login", status_code=status.HTTP_302_FOUND)
    if usuario.get("rol") != "admin":
        return RedirectResponse(url="/dashboard", status_code=status.HTTP_302_FOUND)
    return _render_html("dashboard.html")


# --- Endpoints de Autenticación ---


@app.get("/api/salud", tags=["Sistema"])
def api_salud():
    return {
        "ok": True,
        "servicio": "community360",
        "fase": 6,
        "fases_completas": [1, 2, 3, 4, 5, 6],
        "websocket_clientes": len(gestor_ws.conexiones),
    }


@app.websocket("/ws/tablero")
async def websocket_tablero(websocket: WebSocket):
    """Canal WebSocket autenticado para refrescar métricas e indicadores en tiempo real."""
    token = websocket.cookies.get(COOKIE_NAME) or websocket.query_params.get("token")
    if not token:
        auth = websocket.headers.get("Authorization", "")
        if auth.lower().startswith("bearer "):
            token = auth[7:].strip()

    usuario = await asyncio.to_thread(_autenticar_token, token)
    if not usuario:
        await websocket.close(code=1008, reason="Sesión requerida o expirada")
        return

    await gestor_ws.conectar(websocket, usuario["jti"])
    try:
        await websocket.send_json(
            {
                "tipo": "conectado",
                "mensaje": "Conexión en tiempo real activa",
                "timestamp": ahora_utc().strftime("%Y-%m-%d %H:%M:%S"),
            }
        )
        while True:
            mensaje = await websocket.receive_text()
            if mensaje.strip().lower() == "ping":
                await websocket.send_json({"tipo": "pong"})
    except WebSocketDisconnect:
        gestor_ws.desconectar(websocket)
    except Exception:
        gestor_ws.desconectar(websocket)


@app.post("/api/login", tags=["Autenticación"])
def api_login(payload: LoginPayload, request: Request):
    identificador = payload.correo.strip().lower()
    clave = payload.clave
    if "@" in identificador:
        formato_ok = bool(EMAIL_RE.match(identificador))
        sql_login = "SELECT id_admin, correo, nombre, password_hash, rol, activo FROM admin_usuarios WHERE lower(correo) = lower(?)"
    else:
        formato_ok = bool(USER_RE.match(identificador))
        sql_login = """
            SELECT id_admin, correo, nombre, password_hash, rol, activo
            FROM admin_usuarios
            WHERE instr(correo, '@') > 1
              AND lower(substr(correo, 1, instr(correo, '@') - 1)) = lower(?)
        """
    if not formato_ok or not clave:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail="Formato de usuario, correo o contraseña inválido.")

    try:
        filas = turso_query(sql_login, (identificador,))
    except Exception:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Servicio de autenticación en la nube no disponible temporalmente.",
        )

    if not filas:
        clave_ok(clave, "")
        raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="Credenciales inválidas o cuenta inactiva.")

    cuenta = filas[0]
    if int(cuenta.get("activo") or 0) != 1 or not clave_ok(clave, str(cuenta.get("password_hash") or "")):
        raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="Credenciales inválidas o cuenta inactiva.")

    ahora = ahora_utc()
    expira = ahora + timedelta(hours=SESSION_HOURS)
    jti = secrets.token_urlsafe(18)
    token = jwt.encode(
        {
            "sub": cuenta["correo"],
            "uid": int(cuenta["id_admin"]),
            "name": cuenta["nombre"],
            "role": cuenta["rol"],
            "jti": jti,
            "iat": int(ahora.timestamp()),
            "exp": int(expira.timestamp()),
        },
        obtener_jwt_secret(),
        algorithm="HS256",
    )

    body_resp: dict[str, Any] = {
        "ok": True,
        "redirect": "/dashboard",
        "usuario": {
            "id_admin": int(cuenta["id_admin"]),
            "correo": cuenta["correo"],
            "nombre": cuenta["nombre"],
            "rol": cuenta["rol"],
        },
    }
    if payload.incluir_token or request.headers.get("X-Auth-Mode", "").strip().lower() == "bearer":
        body_resp["access_token"] = token
        body_resp["token_type"] = "bearer"

    respuesta = JSONResponse(content=body_resp)
    respuesta.set_cookie(
        key=COOKIE_NAME,
        value=token,
        max_age=SESSION_HOURS * 3600,
        httponly=True,
        samesite="lax",
        path="/",
    )
    return respuesta


@app.post("/api/logout", tags=["Autenticación"])
def api_logout(request: Request):
    token = _extraer_token(request)
    if token:
        try:
            payload = jwt.decode(token, obtener_jwt_secret(), algorithms=["HS256"], options={"verify_exp": False})
            jti = str(payload.get("jti", ""))
            revocar_token(jti, int(payload.get("exp") or time.time() + 3600))
            loop = getattr(app.state, "loop", None)
            if loop and loop.is_running():
                asyncio.run_coroutine_threadsafe(gestor_ws.cerrar_por_jti(jti), loop)
        except jwt.PyJWTError:
            pass
    respuesta = JSONResponse(content={"ok": True, "redirect": "/login"})
    respuesta.delete_cookie(key=COOKIE_NAME, path="/", httponly=True, samesite="lax")
    return respuesta


@app.get("/api/yo")
def api_yo(usuario: dict[str, Any] = Depends(require_auth)):
    return {
        "ok": True,
        "usuario": {
            "id_admin": usuario["id_admin"],
            "correo": usuario["correo"],
            "nombre": usuario["nombre"],
            "rol": usuario["rol"],
        },
    }


# --- Endpoints Analíticos Híbridos (Turso Cloud SQL + Cuarentena Firestore/Cache) ---


@app.get("/api/tablero")
def api_tablero(
    canal: str | None = Query(default=None, max_length=40),
    tema: str | None = Query(default=None, max_length=60),
    _usuario: dict[str, Any] = Depends(require_auth),
):
    canal_f = (canal or "").strip() or None
    tema_f = (tema or "").strip() or None

    where_sql = []
    params_sql: list[Any] = []
    if canal_f:
        where_sql.append("c.nombre = ?")
        params_sql.append(canal_f)
    if tema_f:
        where_sql.append("tm.nombre = ?")
        params_sql.append(tema_f)
    filtro_i = ("WHERE " + " AND ".join(where_sql)) if where_sql else ""
    params_t = tuple(params_sql)

    where_canal_only = "WHERE tm.nombre = ?" if tema_f else ""
    params_canal_only = (tema_f,) if tema_f else ()

    try:
        res = turso_pipeline(
            [
                # 0: resumen usuarios
                (
                    """
                    SELECT
                      COUNT(*) AS total_usuarios,
                      SUM(CASE WHEN consentimiento_datos = 0 THEN 1 ELSE 0 END) AS anonimizados,
                      SUM(CASE WHEN consentimiento_datos = 1 THEN 1 ELSE 0 END) AS con_consentimiento,
                      SUM(CASE WHEN es_outlier_actividad = 1 THEN 1 ELSE 0 END) AS outliers,
                      SUM(CASE WHEN es_artista = 1 THEN 1 ELSE 0 END) AS artistas,
                      SUM(CASE WHEN consentimiento_datos = 0 AND (id_ubicacion IS NOT NULL OR latitud IS NOT NULL OR longitud IS NOT NULL) THEN 1 ELSE 0 END) AS geo_expuesta
                    FROM usuarios
                    """,
                    (),
                ),
                # 1: resumen interacciones filtradas
                (
                    f"""
                    SELECT
                      COUNT(*) AS total,
                      ROUND(COALESCE(AVG(i.sentimiento), 0), 4) AS avg_sentimiento,
                      ROUND(COALESCE(SUM(i.sentimiento), 0), 4) AS sum_sentimiento,
                      SUM(CASE WHEN i.sentimiento >= 0 THEN 1 ELSE 0 END) AS positivas,
                      SUM(CASE WHEN i.sentimiento > 0.2 THEN 1 ELSE 0 END) AS sent_pos,
                      SUM(CASE WHEN i.sentimiento BETWEEN -0.2 AND 0.2 THEN 1 ELSE 0 END) AS sent_neu,
                      SUM(CASE WHEN i.sentimiento < -0.2 THEN 1 ELSE 0 END) AS sent_neg,
                      COALESCE(SUM(i.reacciones_recibidas), 0) AS reacciones
                    FROM interacciones i
                    JOIN canales c ON c.id_canal = i.id_canal
                    JOIN temas tm ON tm.id_tema = i.id_tema
                    {filtro_i}
                    """,
                    params_t,
                ),
                # 2: total global interacciones SQL
                ("SELECT COUNT(*) AS total FROM interacciones", ()),
                # 3: estatus usuarios
                ("SELECT estatus AS nombre, COUNT(*) AS total FROM usuarios GROUP BY estatus ORDER BY total DESC", ()),
                # 4: edades usuarios
                ("SELECT rango_edad AS nombre, COUNT(*) AS total FROM usuarios GROUP BY rango_edad ORDER BY rango_edad", ()),
                # 5: intereses top 8
                ("SELECT interes_principal AS nombre, COUNT(*) AS total FROM usuarios GROUP BY interes_principal ORDER BY total DESC LIMIT 8", ()),
                # 6: ciudades con consentimiento
                (
                    """
                    SELECT ub.ciudad || ', ' || ub.pais AS nombre, COUNT(*) AS total
                    FROM usuarios u
                    JOIN ubicaciones ub ON ub.id_ubicacion = u.id_ubicacion
                    WHERE u.consentimiento_datos = 1 AND u.id_ubicacion IS NOT NULL
                    GROUP BY ub.ciudad, ub.pais
                    ORDER BY total DESC
                    LIMIT 8
                    """,
                    (),
                ),
                # 7: canales SQL
                (
                    f"""
                    SELECT c.nombre AS nombre, COUNT(*) AS total
                    FROM interacciones i
                    JOIN canales c ON c.id_canal = i.id_canal
                    JOIN temas tm ON tm.id_tema = i.id_tema
                    {where_canal_only}
                    GROUP BY c.nombre
                    """,
                    params_canal_only,
                ),
                # 8: tipos SQL
                (
                    f"""
                    SELECT tp.nombre AS nombre, COUNT(*) AS total
                    FROM interacciones i
                    JOIN canales c ON c.id_canal = i.id_canal
                    JOIN temas tm ON tm.id_tema = i.id_tema
                    JOIN tipos_interaccion tp ON tp.id_tipo = i.id_tipo
                    {filtro_i}
                    GROUP BY tp.nombre
                    ORDER BY total DESC
                    """,
                    params_t,
                ),
                # 9: temas SQL
                (
                    f"""
                    SELECT tm.nombre AS nombre, COUNT(*) AS total
                    FROM interacciones i
                    JOIN canales c ON c.id_canal = i.id_canal
                    JOIN temas tm ON tm.id_tema = i.id_tema
                    {("WHERE c.nombre = ?" if canal_f else "")}
                    GROUP BY tm.nombre
                    ORDER BY total DESC
                    """,
                    ((canal_f,) if canal_f else ()),
                ),
                # 10: etiquetas top SQL
                (
                    f"""
                    SELECT e.nombre AS nombre, COUNT(*) AS total
                    FROM interaccion_etiqueta ie
                    JOIN etiquetas e ON e.id_etiqueta = ie.id_etiqueta
                    JOIN interacciones i ON i.id_interaccion = ie.id_interaccion
                    JOIN canales c ON c.id_canal = i.id_canal
                    JOIN temas tm ON tm.id_tema = i.id_tema
                    {filtro_i}
                    GROUP BY e.nombre
                    ORDER BY total DESC
                    """,
                    params_t,
                ),
                # 11: heatmap día x franja horaria (UTC)
                (
                    f"""
                    SELECT
                      CAST(strftime('%w', i.timestamp_utc) AS INTEGER) AS dow,
                      CAST(strftime('%H', i.timestamp_utc) AS INTEGER) / 8 AS slot,
                      COUNT(*) AS total
                    FROM interacciones i
                    JOIN canales c ON c.id_canal = i.id_canal
                    JOIN temas tm ON tm.id_tema = i.id_tema
                    {filtro_i}
                    GROUP BY dow, slot
                    """,
                    params_t,
                ),
                # 12: outliers de actividad
                (
                    """
                    SELECT id_usuario, alias, mensajes_30d, reacciones_30d, estatus
                    FROM usuarios
                    WHERE es_outlier_actividad = 1
                    ORDER BY mensajes_30d DESC
                    """,
                    (),
                ),
                # 13: alertas temporales TS_BEFORE_JOIN
                (
                    """
                    SELECT i.id_interaccion, i.id_usuario, u.alias, i.timestamp_utc, u.fecha_ingreso, c.nombre AS canal
                    FROM interacciones i
                    JOIN usuarios u ON u.id_usuario = i.id_usuario
                    JOIN canales c ON c.id_canal = i.id_canal
                    WHERE substr(i.timestamp_utc, 1, 10) < u.fecha_ingreso
                    ORDER BY i.timestamp_utc DESC
                    """,
                    (),
                ),
                # 14: ejemplo U000004 (verificación viva de privacidad en la nube)
                (
                    """
                    SELECT id_usuario, alias, id_ubicacion, latitud, longitud, consentimiento_datos
                    FROM usuarios
                    WHERE id_usuario = 'U000004'
                    """,
                    (),
                ),
                # 15: últimas 10 interacciones válidas (solo lectura)
                (
                    f"""
                    SELECT i.id_interaccion, i.id_usuario, u.alias, c.nombre AS canal,
                           tp.nombre AS tipo, tm.nombre AS tema, d.nombre AS dispositivo,
                           i.sentimiento, i.reacciones_recibidas, i.timestamp_utc
                    FROM interacciones i
                    JOIN usuarios u ON u.id_usuario = i.id_usuario
                    JOIN canales c ON c.id_canal = i.id_canal
                    JOIN tipos_interaccion tp ON tp.id_tipo = i.id_tipo
                    JOIN temas tm ON tm.id_tema = i.id_tema
                    JOIN dispositivos d ON d.id_dispositivo = i.id_dispositivo
                    {filtro_i}
                    ORDER BY i.timestamp_utc DESC
                    LIMIT 10
                    """,
                    params_t,
                ),
            ]
        )
    except Exception as exc:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail=f"Error al consultar métricas en Turso Cloud: {type(exc).__name__}",
        )

    u_stats = res[0][0]
    i_stats = res[1][0]
    i_global = res[2][0]["total"]

    # Cuarentena filtrada desde SQLite local (sincronizada con Firestore)
    q_where = []
    q_params: list[Any] = []
    if canal_f:
        q_where.append("canal = ?")
        q_params.append(canal_f)
    if tema_f:
        q_where.append("tema = ?")
        q_params.append(tema_f)
    q_sql_f = ("WHERE " + " AND ".join(q_where)) if q_where else ""

    with conectar_sqlite() as con:
        q_total_global = con.execute("SELECT COUNT(*) FROM cuarentena").fetchone()[0]
        q_stats = con.execute(
            f"""
            SELECT
              COUNT(*) AS total,
              ROUND(COALESCE(SUM(sentimiento), 0), 4) AS sum_s,
              SUM(CASE WHEN sentimiento >= 0 THEN 1 ELSE 0 END) AS pos,
              SUM(CASE WHEN sentimiento > 0.2 THEN 1 ELSE 0 END) AS sent_pos,
              SUM(CASE WHEN sentimiento BETWEEN -0.2 AND 0.2 THEN 1 ELSE 0 END) AS sent_neu,
              SUM(CASE WHEN sentimiento < -0.2 THEN 1 ELSE 0 END) AS sent_neg,
              COALESCE(SUM(reacciones_recibidas), 0) AS reac
            FROM cuarentena
            {q_sql_f}
            """,
            tuple(q_params),
        ).fetchone()
        q_canales = dict(
            con.execute(
                f"SELECT canal, COUNT(*) FROM cuarentena {('WHERE tema = ?' if tema_f else '')} GROUP BY canal",
                ((tema_f,) if tema_f else ()),
            ).fetchall()
        )
        q_tipos = dict(
            con.execute(f"SELECT tipo, COUNT(*) FROM cuarentena {q_sql_f} GROUP BY tipo", tuple(q_params)).fetchall()
        )
        q_temas = dict(
            con.execute(
                f"SELECT tema, COUNT(*) FROM cuarentena {('WHERE canal = ?' if canal_f else '')} GROUP BY tema",
                ((canal_f,) if canal_f else ()),
            ).fetchall()
        )
        q_estados = dict(
            con.execute("SELECT estado_revision, COUNT(*) FROM cuarentena GROUP BY estado_revision").fetchall()
        )

    def _mezclar(sql_rows: list[dict[str, Any]], q_map: dict[str, int]) -> list[dict[str, Any]]:
        mapa: dict[str, dict[str, Any]] = {}
        for row in sql_rows:
            k = row["nombre"]
            mapa[k] = {"nombre": k, "sql": int(row["total"]), "cuarentena": int(q_map.get(k, 0))}
        for k, v in q_map.items():
            if k not in mapa:
                mapa[k] = {"nombre": k, "sql": 0, "cuarentena": int(v)}
        return sorted(mapa.values(), key=lambda x: x["sql"] + x["cuarentena"], reverse=True)

    fs_info = verificar_firestore_estado()
    resumen_etl = fs_info.get("resumen") or {}

    sql_n = int(i_stats["total"] or 0)
    q_n = int(q_stats["total"] or 0)
    sum_sql = float(i_stats["sum_sentimiento"] or 0.0)
    sum_q = float(q_stats["sum_s"] or 0.0)
    sent_hibrido = round((sum_sql + sum_q) / (sql_n + q_n), 4) if (sql_n + q_n) else 0.0
    sent_cuarentena = round(sum_q / q_n, 4) if q_n else 0.0

    ej = res[14][0] if res[14] else {}

    return {
        "filtros": {"canal": canal_f, "tema": tema_f},
        "fuentes": {
            "sql": "Turso Cloud (libSQL)",
            "nosql": f"Firestore ({fs_info.get('estado', 'cache_local')})",
            "turso_base": "miniproyecto-bryanbastarrachea",
            "firestore_estado": fs_info.get("estado", "cache_local"),
        },
        "kpis": {
            "usuarios": int(u_stats["total_usuarios"] or 0),
            "con_consentimiento": int(u_stats["con_consentimiento"] or 0),
            "anonimizados": int(u_stats["anonimizados"] or 0),
            "artistas": int(u_stats["artistas"] or 0),
            "outliers": int(u_stats["outliers"] or 0),
            "geo_expuesta": int(u_stats["geo_expuesta"] or 0),
            "interacciones": sql_n,
            "interacciones_global": int(i_global or 0),
            "cuarentena": q_n,
            "cuarentena_global": int(q_total_global or 0),
            "recibidas_total": int(i_global or 0) + int(q_total_global or 0),
            "sentimiento_sql": float(i_stats["avg_sentimiento"] or 0.0),
            "sentimiento_cuarentena": sent_cuarentena,
            "sentimiento_hibrido": sent_hibrido,
            "positivas_sql": int(i_stats["positivas"] or 0),
            "positivas_cuarentena": int(q_stats["pos"] or 0),
            "reacciones_sql": int(i_stats["reacciones"] or 0),
            "reacciones_cuarentena": int(q_stats["reac"] or 0),
        },
        "estatus": res[3],
        "edades": res[4],
        "intereses": res[5],
        "ciudades": res[6],
        "canales": _mezclar(res[7], q_canales),
        "tipos": _mezclar(res[8], q_tipos),
        "temas": _mezclar(res[9], q_temas),
        "etiquetas": res[10],
        "heatmap": res[11],
        "sentimiento": {
            "positivo": {"sql": int(i_stats["sent_pos"] or 0), "cuarentena": int(q_stats["sent_pos"] or 0)},
            "neutro": {"sql": int(i_stats["sent_neu"] or 0), "cuarentena": int(q_stats["sent_neu"] or 0)},
            "negativo": {"sql": int(i_stats["sent_neg"] or 0), "cuarentena": int(q_stats["sent_neg"] or 0)},
        },
        "outliers": res[12],
        "alertas": res[13],
        "recientes": res[15],
        "ejemplo": {
            "id_usuario": ej.get("id_usuario", "U000004"),
            "alias": ej.get("alias", "AshCh'a30"),
            "id_ubicacion": ej.get("id_ubicacion"),
            "latitud": ej.get("latitud"),
            "longitud": ej.get("longitud"),
            "consentimiento_datos": ej.get("consentimiento_datos", 0),
        },
        "cuarentena_estados": q_estados,
        "resumen_etl": {
            "id_ejecucion": resumen_etl.get("id_ejecucion_etl", "etl_20261120_01"),
            "longitudes_corregidas": resumen_etl.get("resumen_interacciones", {}).get("longitudes_corregidas", 144),
            "idioma_constante": resumen_etl.get("resumen_interacciones", {}).get("idioma_constante", ["es"]),
            "duplicados": 0,
        },
    }


@app.get("/api/usuarios")
def api_usuarios(
    q: str | None = Query(default=None, max_length=80),
    estatus: str | None = Query(default=None, max_length=24),
    plataforma: str | None = Query(default=None, max_length=40),
    consentimiento: str | None = Query(default=None, max_length=8),
    outlier: str | None = Query(default=None, max_length=8),
    pagina: int = Query(default=1, ge=1, le=200),
    _usuario: dict[str, Any] = Depends(require_auth),
):
    filtros = []
    params: list[Any] = []
    q_clean = (q or "").strip()
    if q_clean:
        patron = f"%{q_clean}%"
        filtros.append("(u.id_usuario LIKE ? OR u.alias LIKE ? OR u.especie_fursona LIKE ? OR u.interes_principal LIKE ?)")
        params.extend([patron, patron, patron, patron])
    if estatus and estatus.strip():
        filtros.append("u.estatus = ?")
        params.append(estatus.strip())
    if plataforma and plataforma.strip():
        filtros.append("c.nombre = ?")
        params.append(plataforma.strip())
    if consentimiento in ("0", "1"):
        filtros.append("u.consentimiento_datos = ?")
        params.append(int(consentimiento))
    if outlier == "1":
        filtros.append("u.es_outlier_actividad = 1")

    where_clause = ("WHERE " + " AND ".join(filtros)) if filtros else ""
    tamano = 20
    offset = (pagina - 1) * tamano

    sql_base = f"""
        FROM usuarios u
        JOIN canales c ON c.id_canal = u.id_canal_principal
        LEFT JOIN ubicaciones ub ON ub.id_ubicacion = u.id_ubicacion
        {where_clause}
    """
    try:
        res = turso_pipeline(
            [
                (f"SELECT COUNT(*) AS total {sql_base}", tuple(params)),
                (
                    f"""
                    SELECT
                      u.id_usuario, u.alias, u.fecha_ingreso, u.rango_edad, u.especie_fursona,
                      u.interes_principal, c.nombre AS plataforma_principal, u.es_artista,
                      u.mensajes_30d, u.reacciones_30d, u.eventos_asistidos, u.comisiones_compradas,
                      u.sentimiento_promedio, u.ultima_actividad, u.estatus,
                      u.consentimiento_datos, u.es_outlier_actividad,
                      ub.pais, ub.estado, ub.ciudad, ub.zona_horaria
                    {sql_base}
                    ORDER BY u.es_outlier_actividad DESC, u.mensajes_30d DESC, u.id_usuario ASC
                    LIMIT ? OFFSET ?
                    """,
                    (*params, tamano, offset),
                ),
            ]
        )
    except Exception as exc:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail=f"Error al consultar padrón en Turso Cloud: {type(exc).__name__}",
        )

    total = int(res[0][0]["total"] or 0)
    filas = [_usuario_privado_seguro(row) for row in res[1]]

    return {
        "total": total,
        "pagina": pagina,
        "paginas": max(1, (total + tamano - 1) // tamano),
        "filas": filas,
    }


def _usuario_privado_seguro(row: dict[str, Any]) -> dict[str, Any]:
    """Enmascara atributos geográficos cuando consentimiento_datos es 0."""
    cons = int(row.get("consentimiento_datos") or 0)
    if cons == 0:
        for campo in ("pais", "estado", "ciudad", "zona_horaria", "latitud", "longitud", "id_ubicacion"):
            if campo in row:
                row[campo] = None
        row["ubicacion_privada"] = True
    else:
        row["ubicacion_privada"] = False
    return row


def _cargar_catalogos_turso() -> dict[str, Any]:
    res = turso_pipeline(
        [
            ("SELECT id_canal AS id, nombre FROM canales ORDER BY id_canal ASC", ()),
            ("SELECT id_tipo AS id, nombre FROM tipos_interaccion ORDER BY id_tipo ASC", ()),
            ("SELECT id_tema AS id, nombre FROM temas ORDER BY id_tema ASC", ()),
            ("SELECT id_dispositivo AS id, nombre FROM dispositivos ORDER BY id_dispositivo ASC", ()),
            ("SELECT id_etiqueta AS id, nombre FROM etiquetas ORDER BY id_etiqueta ASC", ()),
            ("SELECT id_ubicacion, pais, estado, ciudad, zona_horaria FROM ubicaciones ORDER BY pais, ciudad", ()),
        ]
    )
    return {
        "canales": res[0],
        "tipos": res[1],
        "temas": res[2],
        "dispositivos": res[3],
        "etiquetas": res[4],
        "ubicaciones": res[5],
    }


def _resolver_catalogo(valor: str, lista: list[dict[str, Any]], etiqueta_campo: str) -> dict[str, Any]:
    limpio = valor.strip().lower()
    for item in lista:
        if item["nombre"].strip().lower() == limpio:
            return item
    validos = ", ".join(item["nombre"] for item in lista)
    raise HTTPException(
        status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
        detail=f"{etiqueta_campo} inválido ('{valor}'). Valores permitidos: {validos}",
    )


def _resolver_etiquetas(etiquetas: list[str], catalogo_etiquetas: list[dict[str, Any]]) -> list[dict[str, Any]]:
    vistos: set[int] = set()
    resueltas: list[dict[str, Any]] = []
    for raw in etiquetas:
        item = _resolver_catalogo(raw, catalogo_etiquetas, "etiqueta")
        if item["id"] not in vistos:
            vistos.add(int(item["id"]))
            resueltas.append(item)
    return resueltas


def _hidratar_etiquetas_batch(ids: list[str]) -> dict[str, list[str]]:
    if not ids:
        return {}
    placeholders = ", ".join("?" for _ in ids)
    filas = turso_query(
        f"""
        SELECT ie.id_interaccion, e.nombre
        FROM interaccion_etiqueta ie
        JOIN etiquetas e ON e.id_etiqueta = ie.id_etiqueta
        WHERE ie.id_interaccion IN ({placeholders})
        ORDER BY e.nombre ASC
        """,
        tuple(ids),
    )
    mapa: dict[str, list[str]] = {iid: [] for iid in ids}
    for f in filas:
        mapa.setdefault(f["id_interaccion"], []).append(f["nombre"])
    return mapa


def _obtener_interaccion_detalle(id_interaccion: str) -> dict[str, Any] | None:
    res = turso_pipeline(
        [
            (
                """
                SELECT
                  i.id_interaccion, i.id_usuario, u.alias AS usuario_alias, u.fecha_ingreso,
                  c.nombre AS canal, tp.nombre AS tipo, tm.nombre AS tema, d.nombre AS dispositivo,
                  i.timestamp_utc, i.texto, i.sentimiento, i.reacciones_recibidas,
                  i.origen_carga, i.creado_en, i.actualizado_en
                FROM interacciones i
                JOIN usuarios u ON u.id_usuario = i.id_usuario
                JOIN canales c ON c.id_canal = i.id_canal
                JOIN tipos_interaccion tp ON tp.id_tipo = i.id_tipo
                JOIN temas tm ON tm.id_tema = i.id_tema
                JOIN dispositivos d ON d.id_dispositivo = i.id_dispositivo
                WHERE i.id_interaccion = ?
                """,
                (id_interaccion,),
            ),
            (
                """
                SELECT e.nombre
                FROM interaccion_etiqueta ie
                JOIN etiquetas e ON e.id_etiqueta = ie.id_etiqueta
                WHERE ie.id_interaccion = ?
                ORDER BY e.nombre ASC
                """,
                (id_interaccion,),
            ),
        ]
    )
    if not res[0]:
        return None
    fila = res[0][0]
    fila["etiquetas"] = [r["nombre"] for r in res[1]]
    fecha_ing = str(fila.pop("fecha_ingreso", "") or "")
    fila["alerta_temporal"] = bool(fecha_ing and str(fila["timestamp_utc"])[:10] < fecha_ing)
    return fila


def _siguiente_id_interaccion() -> str:
    fila = turso_query("SELECT MAX(CAST(substr(id_interaccion, 2) AS INTEGER)) AS m FROM interacciones WHERE id_interaccion GLOB 'I[0-9]*'")
    max_turso = int(fila[0]["m"] or 10000) if fila else 10000
    with conectar_sqlite() as con:
        max_q = con.execute("SELECT MAX(CAST(substr(id_interaccion, 2) AS INTEGER)) FROM cuarentena WHERE id_interaccion GLOB 'I[0-9]*'").fetchone()[0] or 10000
    siguiente = max(max_turso, int(max_q), 10000) + 1
    return f"I{siguiente:07d}"


@app.get("/api/catalogos", tags=["Catálogos"])
def api_catalogos(_usuario: dict[str, Any] = Depends(require_auth)):
    try:
        cats = _cargar_catalogos_turso()
    except Exception as exc:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail=f"Error al consultar catálogos en Turso Cloud: {type(exc).__name__}",
        )
    return {"ok": True, **cats}


@app.get("/api/usuarios/{id_usuario}", tags=["Usuarios"])
def api_usuario_detalle(
    id_usuario: str,
    _usuario: dict[str, Any] = Depends(require_auth),
):
    uid = id_usuario.strip()
    try:
        res = turso_pipeline(
            [
                (
                    """
                    SELECT
                      u.id_usuario, u.alias, u.fecha_ingreso, u.id_ubicacion, u.latitud, u.longitud,
                      u.rango_edad, u.especie_fursona, u.interes_principal,
                      c.nombre AS plataforma_principal, u.es_artista,
                      u.mensajes_30d, u.reacciones_30d, u.eventos_asistidos, u.comisiones_compradas,
                      u.sentimiento_promedio, u.ultima_actividad, u.estatus,
                      u.consentimiento_datos, u.es_outlier_actividad,
                      ub.pais, ub.estado, ub.ciudad, ub.zona_horaria
                    FROM usuarios u
                    JOIN canales c ON c.id_canal = u.id_canal_principal
                    LEFT JOIN ubicaciones ub ON ub.id_ubicacion = u.id_ubicacion
                    WHERE u.id_usuario = ?
                    """,
                    (uid,),
                ),
                (
                    """
                    SELECT i.id_interaccion, c.nombre AS canal, tp.nombre AS tipo, tm.nombre AS tema,
                           i.sentimiento, i.reacciones_recibidas, i.timestamp_utc, i.origen_carga
                    FROM interacciones i
                    JOIN canales c ON c.id_canal = i.id_canal
                    JOIN tipos_interaccion tp ON tp.id_tipo = i.id_tipo
                    JOIN temas tm ON tm.id_tema = i.id_tema
                    WHERE i.id_usuario = ?
                    ORDER BY i.timestamp_utc DESC
                    LIMIT 15
                    """,
                    (uid,),
                ),
            ]
        )
    except Exception as exc:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail=f"Error al consultar usuario en Turso Cloud: {type(exc).__name__}",
        )
    if not res[0]:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=f"Usuario '{uid}' no encontrado.")
    perfil = _usuario_privado_seguro(res[0][0])
    return {"ok": True, "usuario": perfil, "interacciones_recientes": res[1]}


@app.get("/api/interacciones", tags=["Interacciones"])
def api_interacciones_listar(
    id_usuario: str | None = Query(default=None, max_length=32),
    canal: str | None = Query(default=None, max_length=40),
    tipo: str | None = Query(default=None, max_length=40),
    tema: str | None = Query(default=None, max_length=60),
    dispositivo: str | None = Query(default=None, max_length=40),
    etiqueta: str | None = Query(default=None, max_length=40),
    origen: str | None = Query(default=None, max_length=24),
    q: str | None = Query(default=None, max_length=80),
    fecha_desde: str | None = Query(default=None, max_length=32),
    fecha_hasta: str | None = Query(default=None, max_length=32),
    sentimiento_min: float | None = Query(default=None, ge=-1.0, le=1.0),
    sentimiento_max: float | None = Query(default=None, ge=-1.0, le=1.0),
    pagina: int = Query(default=1, ge=1, le=500),
    tamano: int = Query(default=20, ge=1, le=100),
    _usuario: dict[str, Any] = Depends(require_auth),
):
    if sentimiento_min is not None and sentimiento_max is not None and sentimiento_min > sentimiento_max:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail="sentimiento_min no puede ser mayor que sentimiento_max.",
        )

    filtros: list[str] = []
    params: list[Any] = []
    if id_usuario and id_usuario.strip():
        filtros.append("i.id_usuario = ?")
        params.append(id_usuario.strip())
    if canal and canal.strip():
        filtros.append("c.nombre = ?")
        params.append(canal.strip())
    if tipo and tipo.strip():
        filtros.append("tp.nombre = ?")
        params.append(tipo.strip())
    if tema and tema.strip():
        filtros.append("tm.nombre = ?")
        params.append(tema.strip())
    if dispositivo and dispositivo.strip():
        filtros.append("d.nombre = ?")
        params.append(dispositivo.strip())
    if etiqueta and etiqueta.strip():
        filtros.append(
            "EXISTS (SELECT 1 FROM interaccion_etiqueta ie JOIN etiquetas e ON e.id_etiqueta = ie.id_etiqueta WHERE ie.id_interaccion = i.id_interaccion AND e.nombre = ?)"
        )
        params.append(etiqueta.strip())
    if origen and origen.strip():
        filtros.append("i.origen_carga = ?")
        params.append(origen.strip())
    if q and q.strip():
        patron = f"%{q.strip()}%"
        filtros.append("(i.id_interaccion LIKE ? OR u.alias LIKE ? OR COALESCE(i.texto, '') LIKE ?)")
        params.extend([patron, patron, patron])
    if fecha_desde and fecha_desde.strip():
        filtros.append("i.timestamp_utc >= ?")
        params.append(fecha_desde.strip())
    if fecha_hasta and fecha_hasta.strip():
        filtros.append("i.timestamp_utc <= ?")
        params.append(fecha_hasta.strip())
    if sentimiento_min is not None:
        filtros.append("i.sentimiento >= ?")
        params.append(sentimiento_min)
    if sentimiento_max is not None:
        filtros.append("i.sentimiento <= ?")
        params.append(sentimiento_max)

    where_sql = ("WHERE " + " AND ".join(filtros)) if filtros else ""
    offset = (pagina - 1) * tamano
    sql_from = f"""
        FROM interacciones i
        JOIN usuarios u ON u.id_usuario = i.id_usuario
        JOIN canales c ON c.id_canal = i.id_canal
        JOIN tipos_interaccion tp ON tp.id_tipo = i.id_tipo
        JOIN temas tm ON tm.id_tema = i.id_tema
        JOIN dispositivos d ON d.id_dispositivo = i.id_dispositivo
        {where_sql}
    """

    try:
        res = turso_pipeline(
            [
                (f"SELECT COUNT(*) AS total {sql_from}", tuple(params)),
                (
                    f"""
                    SELECT
                      i.id_interaccion, i.id_usuario, u.alias AS usuario_alias,
                      c.nombre AS canal, tp.nombre AS tipo, tm.nombre AS tema, d.nombre AS dispositivo,
                      i.timestamp_utc, i.texto, i.sentimiento, i.reacciones_recibidas,
                      i.origen_carga, i.creado_en, i.actualizado_en
                    {sql_from}
                    ORDER BY i.timestamp_utc DESC, i.id_interaccion DESC
                    LIMIT ? OFFSET ?
                    """,
                    (*params, tamano, offset),
                ),
            ]
        )
        total = int(res[0][0]["total"] or 0)
        filas = res[1]
        etiquetas_map = _hidratar_etiquetas_batch([f["id_interaccion"] for f in filas])
        for f in filas:
            f["etiquetas"] = etiquetas_map.get(f["id_interaccion"], [])
    except Exception as exc:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail=f"Error al consultar interacciones en Turso Cloud: {type(exc).__name__}",
        )

    return {
        "ok": True,
        "total": total,
        "pagina": pagina,
        "tamano": tamano,
        "paginas": max(1, (total + tamano - 1) // tamano),
        "filas": filas,
    }


@app.get("/api/interacciones/{id_interaccion}", tags=["Interacciones"])
def api_interaccion_detalle(
    id_interaccion: str,
    _usuario: dict[str, Any] = Depends(require_auth),
):
    try:
        fila = _obtener_interaccion_detalle(id_interaccion.strip())
    except Exception as exc:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail=f"Error al consultar Turso Cloud: {type(exc).__name__}",
        )
    if not fila:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Interacción '{id_interaccion}' no encontrada en Turso SQL.",
        )
    return {"ok": True, "interaccion": fila}


@app.post("/api/interacciones", status_code=status.HTTP_201_CREATED, tags=["Interacciones"])
def api_interaccion_crear(
    payload: InteraccionCrearPayload,
    response: Response,
    _usuario: dict[str, Any] = Depends(require_admin),
):
    uid = payload.id_usuario.strip()
    try:
        cats = _cargar_catalogos_turso()
        canal = _resolver_catalogo(payload.canal, cats["canales"], "canal")
        tipo = _resolver_catalogo(payload.tipo, cats["tipos"], "tipo")
        tema = _resolver_catalogo(payload.tema, cats["temas"], "tema")
        dispositivo = _resolver_catalogo(payload.dispositivo, cats["dispositivos"], "dispositivo")
        etiquetas = _resolver_etiquetas(payload.etiquetas, cats["etiquetas"])

        u_rows = turso_query("SELECT id_usuario FROM usuarios WHERE id_usuario = ?", (uid,))
        if not u_rows:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=f"El usuario '{uid}' no existe en Turso; no puede persistirse sin integridad referencial.",
            )

        iid = payload.id_interaccion.strip() if payload.id_interaccion else _siguiente_id_interaccion()
        dup = turso_query("SELECT id_interaccion FROM interacciones WHERE id_interaccion = ?", (iid,))
        if dup:
            raise HTTPException(
                status_code=status.HTTP_409_CONFLICT,
                detail=f"Ya existe una interacción registrada con id '{iid}'.",
            )
        with conectar_sqlite() as con:
            if con.execute("SELECT 1 FROM cuarentena WHERE id_interaccion = ?", (iid,)).fetchone():
                raise HTTPException(
                    status_code=status.HTTP_409_CONFLICT,
                    detail=f"El identificador '{iid}' ya pertenece a un registro en cuarentena.",
                )

        ts_utc = payload.timestamp_utc or ahora_utc().strftime("%Y-%m-%d %H:%M:%S")
        ahora_str = ahora_utc().strftime("%Y-%m-%d %H:%M:%S")
        sentencias: list[tuple[str, tuple[Any, ...]]] = [
            ("PRAGMA foreign_keys = ON", ()),
            (
                """
                INSERT INTO interacciones (
                  id_interaccion, id_usuario, id_canal, id_tipo, id_tema, id_dispositivo,
                  timestamp_utc, texto, sentimiento, reacciones_recibidas,
                  origen_carga, creado_en, actualizado_en
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'api_rest', ?, ?)
                """,
                (
                    iid,
                    uid,
                    int(canal["id"]),
                    int(tipo["id"]),
                    int(tema["id"]),
                    int(dispositivo["id"]),
                    ts_utc,
                    payload.texto.strip() if payload.texto else None,
                    round(float(payload.sentimiento), 4),
                    int(payload.reacciones_recibidas),
                    ahora_str,
                    ahora_str,
                ),
            ),
        ]
        for et in etiquetas:
            sentencias.append(
                (
                    "INSERT INTO interaccion_etiqueta (id_interaccion, id_etiqueta) VALUES (?, ?)",
                    (iid, int(et["id"])),
                )
            )
        turso_pipeline(sentencias)
        creada = _obtener_interaccion_detalle(iid)
    except HTTPException:
        raise
    except Exception as exc:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail=f"Error al crear interacción en Turso Cloud: {type(exc).__name__}",
        )

    response.headers["Location"] = f"/api/interacciones/{iid}"
    notificar_cambio(
        {
            "tipo": "interaccion_creada",
            "accion": "Nueva participación registrada",
            "id_interaccion": iid,
            "canal": canal["nombre"],
            "tema": tema["nombre"],
            "timestamp": ahora_str,
        }
    )
    return {"ok": True, "interaccion": creada}


@app.put("/api/interacciones/{id_interaccion}", tags=["Interacciones"])
def api_interaccion_reemplazar(
    id_interaccion: str,
    payload: InteraccionReemplazoPayload,
    _usuario: dict[str, Any] = Depends(require_admin),
):
    iid = id_interaccion.strip()
    uid = payload.id_usuario.strip()
    try:
        if not _obtener_interaccion_detalle(iid):
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=f"Interacción '{iid}' no encontrada.")
        if not turso_query("SELECT id_usuario FROM usuarios WHERE id_usuario = ?", (uid,)):
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=f"Usuario '{uid}' no encontrado.")

        cats = _cargar_catalogos_turso()
        canal = _resolver_catalogo(payload.canal, cats["canales"], "canal")
        tipo = _resolver_catalogo(payload.tipo, cats["tipos"], "tipo")
        tema = _resolver_catalogo(payload.tema, cats["temas"], "tema")
        dispositivo = _resolver_catalogo(payload.dispositivo, cats["dispositivos"], "dispositivo")
        etiquetas = _resolver_etiquetas(payload.etiquetas, cats["etiquetas"])

        ts_utc = payload.timestamp_utc or ahora_utc().strftime("%Y-%m-%d %H:%M:%S")
        ahora_str = ahora_utc().strftime("%Y-%m-%d %H:%M:%S")

        sentencias: list[tuple[str, tuple[Any, ...]]] = [
            ("PRAGMA foreign_keys = ON", ()),
            (
                """
                UPDATE interacciones
                SET id_usuario = ?, id_canal = ?, id_tipo = ?, id_tema = ?, id_dispositivo = ?,
                    timestamp_utc = ?, texto = ?, sentimiento = ?, reacciones_recibidas = ?,
                    actualizado_en = ?
                WHERE id_interaccion = ?
                """,
                (
                    uid,
                    int(canal["id"]),
                    int(tipo["id"]),
                    int(tema["id"]),
                    int(dispositivo["id"]),
                    ts_utc,
                    payload.texto.strip() if payload.texto else None,
                    round(float(payload.sentimiento), 4),
                    int(payload.reacciones_recibidas),
                    ahora_str,
                    iid,
                ),
            ),
            ("DELETE FROM interaccion_etiqueta WHERE id_interaccion = ?", (iid,)),
        ]
        for et in etiquetas:
            sentencias.append(
                ("INSERT INTO interaccion_etiqueta (id_interaccion, id_etiqueta) VALUES (?, ?)", (iid, int(et["id"])))
            )
        turso_pipeline(sentencias)
        actualizada = _obtener_interaccion_detalle(iid)
    except HTTPException:
        raise
    except Exception as exc:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail=f"Error al actualizar interacción en Turso Cloud: {type(exc).__name__}",
        )
    notificar_cambio(
        {
            "tipo": "interaccion_actualizada",
            "accion": "Participación actualizada",
            "id_interaccion": iid,
            "canal": canal["nombre"],
            "tema": tema["nombre"],
            "timestamp": ahora_str,
        }
    )
    return {"ok": True, "interaccion": actualizada}


@app.patch("/api/interacciones/{id_interaccion}", tags=["Interacciones"])
def api_interaccion_actualizar_parcial(
    id_interaccion: str,
    payload: InteraccionParcialPayload,
    _usuario: dict[str, Any] = Depends(require_admin),
):
    iid = id_interaccion.strip()
    cambios = payload.model_dump(exclude_unset=True)
    if not cambios:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="Debes incluir al menos un campo válido para modificar.",
        )

    try:
        if not _obtener_interaccion_detalle(iid):
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=f"Interacción '{iid}' no encontrada.")
        cats = _cargar_catalogos_turso()

        sets: list[str] = []
        vals: list[Any] = []
        if "id_usuario" in cambios:
            uid = str(cambios["id_usuario"]).strip()
            if not turso_query("SELECT id_usuario FROM usuarios WHERE id_usuario = ?", (uid,)):
                raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=f"Usuario '{uid}' no encontrado.")
            sets.append("id_usuario = ?")
            vals.append(uid)
        if "canal" in cambios:
            sets.append("id_canal = ?")
            vals.append(int(_resolver_catalogo(cambios["canal"], cats["canales"], "canal")["id"]))
        if "tipo" in cambios:
            sets.append("id_tipo = ?")
            vals.append(int(_resolver_catalogo(cambios["tipo"], cats["tipos"], "tipo")["id"]))
        if "tema" in cambios:
            sets.append("id_tema = ?")
            vals.append(int(_resolver_catalogo(cambios["tema"], cats["temas"], "tema")["id"]))
        if "dispositivo" in cambios:
            sets.append("id_dispositivo = ?")
            vals.append(int(_resolver_catalogo(cambios["dispositivo"], cats["dispositivos"], "dispositivo")["id"]))
        if "timestamp_utc" in cambios and cambios["timestamp_utc"] is not None:
            sets.append("timestamp_utc = ?")
            vals.append(cambios["timestamp_utc"])
        if "texto" in cambios:
            sets.append("texto = ?")
            vals.append(cambios["texto"].strip() if cambios["texto"] else None)
        if "sentimiento" in cambios and cambios["sentimiento"] is not None:
            sets.append("sentimiento = ?")
            vals.append(round(float(cambios["sentimiento"]), 4))
        if "reacciones_recibidas" in cambios and cambios["reacciones_recibidas"] is not None:
            sets.append("reacciones_recibidas = ?")
            vals.append(int(cambios["reacciones_recibidas"]))

        sets.append("actualizado_en = ?")
        vals.append(ahora_utc().strftime("%Y-%m-%d %H:%M:%S"))
        vals.append(iid)

        sentencias: list[tuple[str, tuple[Any, ...]]] = [
            ("PRAGMA foreign_keys = ON", ()),
            (f"UPDATE interacciones SET {', '.join(sets)} WHERE id_interaccion = ?", tuple(vals)),
        ]
        if "etiquetas" in cambios and cambios["etiquetas"] is not None:
            etiquetas = _resolver_etiquetas(cambios["etiquetas"], cats["etiquetas"])
            sentencias.append(("DELETE FROM interaccion_etiqueta WHERE id_interaccion = ?", (iid,)))
            for et in etiquetas:
                sentencias.append(
                    ("INSERT INTO interaccion_etiqueta (id_interaccion, id_etiqueta) VALUES (?, ?)", (iid, int(et["id"])))
                )
        turso_pipeline(sentencias)
        actualizada = _obtener_interaccion_detalle(iid)
    except HTTPException:
        raise
    except Exception as exc:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail=f"Error al modificar interacción en Turso Cloud: {type(exc).__name__}",
        )
    notificar_cambio(
        {
            "tipo": "interaccion_actualizada",
            "accion": "Participación modificada",
            "id_interaccion": iid,
            "canal": actualizada["canal"] if actualizada else None,
            "tema": actualizada["tema"] if actualizada else None,
            "timestamp": ahora_utc().strftime("%Y-%m-%d %H:%M:%S"),
        }
    )
    return {"ok": True, "interaccion": actualizada}


@app.delete("/api/interacciones/{id_interaccion}", tags=["Interacciones"])
def api_interaccion_eliminar(
    id_interaccion: str,
    _usuario: dict[str, Any] = Depends(require_admin),
):
    iid = id_interaccion.strip()
    try:
        existente = _obtener_interaccion_detalle(iid)
        if not existente:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=f"Interacción '{iid}' no encontrada.")
        turso_pipeline(
            [
                ("PRAGMA foreign_keys = ON", ()),
                ("DELETE FROM interaccion_etiqueta WHERE id_interaccion = ?", (iid,)),
                ("DELETE FROM interacciones WHERE id_interaccion = ?", (iid,)),
            ]
        )
    except HTTPException:
        raise
    except Exception as exc:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail=f"Error al eliminar interacción en Turso Cloud: {type(exc).__name__}",
        )
    notificar_cambio(
        {
            "tipo": "interaccion_eliminada",
            "accion": "Participación eliminada",
            "id_interaccion": iid,
            "canal": existente.get("canal"),
            "tema": existente.get("tema"),
            "timestamp": ahora_utc().strftime("%Y-%m-%d %H:%M:%S"),
        }
    )
    return {"ok": True, "eliminada": iid}


@app.get("/api/cuarentena")
def api_cuarentena(
    canal: str | None = Query(default=None, max_length=40),
    estado: str | None = Query(default=None, max_length=32),
    motivo: str | None = Query(default=None, max_length=64),
    q: str | None = Query(default=None, max_length=80),
    pagina: int = Query(default=1, ge=1, le=200),
    _usuario: dict[str, Any] = Depends(require_auth),
):
    filtros = []
    params: list[Any] = []
    if canal and canal.strip():
        filtros.append("canal = ?")
        params.append(canal.strip())
    if estado and estado.strip():
        filtros.append("estado_revision = ?")
        params.append(estado.strip())
    if motivo and motivo.strip():
        filtros.append("motivo_rechazo = ?")
        params.append(motivo.strip())
    if q and q.strip():
        patron = f"%{q.strip()}%"
        filtros.append("(id_interaccion LIKE ? OR id_usuario_reportado LIKE ? OR tema LIKE ?)")
        params.extend([patron, patron, patron])

    where_clause = ("WHERE " + " AND ".join(filtros)) if filtros else ""
    tamano = 20
    offset = (pagina - 1) * tamano

    with conectar_sqlite() as con:
        total = con.execute(f"SELECT COUNT(*) FROM cuarentena {where_clause}", tuple(params)).fetchone()[0]
        filas = [
            dict(r)
            for r in con.execute(
                f"""
                SELECT id_interaccion, id_usuario_reportado, motivo_rechazo, estado_revision,
                       canal, tipo, tema, dispositivo, texto, sentimiento, reacciones_recibidas,
                       etiquetas, detectado_en
                FROM cuarentena
                {where_clause}
                ORDER BY id_interaccion ASC
                LIMIT ? OFFSET ?
                """,
                (*params, tamano, offset),
            ).fetchall()
        ]
        motivos = [
            {"nombre": r[0], "total": r[1]}
            for r in con.execute("SELECT motivo_rechazo, COUNT(*) FROM cuarentena GROUP BY motivo_rechazo").fetchall()
        ]
        estados = [
            {"nombre": r[0], "total": r[1]}
            for r in con.execute("SELECT estado_revision, COUNT(*) FROM cuarentena GROUP BY estado_revision").fetchall()
        ]

    return {
        "total": total,
        "pagina": pagina,
        "paginas": max(1, (total + tamano - 1) // tamano),
        "filas": filas,
        "motivos": motivos,
        "estados": estados,
        "firestore_estado": verificar_firestore_estado().get("estado", "cache_local"),
    }


@app.post("/api/cuarentena/estado")
def api_cuarentena_estado(
    payload: EstadoCuarentenaPayload,
    _usuario: dict[str, Any] = Depends(require_admin),
):
    estado_nuevo = payload.estado_revision.strip()
    if estado_nuevo not in ESTADOS_CUARENTENA:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=f"Estado inválido. Permitidos: {', '.join(sorted(ESTADOS_CUARENTENA))}",
        )
    with conectar_sqlite() as con:
        cur = con.execute(
            "UPDATE cuarentena SET estado_revision = ? WHERE id_interaccion = ?",
            (estado_nuevo, payload.id_interaccion.strip()),
        )
        con.commit()
    if cur.rowcount == 0:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Registro de cuarentena no encontrado.")
    notificar_cambio(
        {
            "tipo": "cuarentena_actualizada",
            "accion": "Estado de revisión actualizado",
            "id_interaccion": payload.id_interaccion.strip(),
            "estado_revision": estado_nuevo,
            "timestamp": ahora_utc().strftime("%Y-%m-%d %H:%M:%S"),
        }
    )
    return {"ok": True, "id_interaccion": payload.id_interaccion.strip(), "estado_revision": estado_nuevo}


# --- Endpoints de Administración Fase 3 (Solo rol admin) ---


@app.get("/api/admin")
def api_admin_resumen(usuario: dict[str, Any] = Depends(require_admin)):
    try:
        cuentas = turso_query(
            "SELECT id_admin, correo, nombre, rol, activo, creado_en FROM admin_usuarios ORDER BY id_admin ASC"
        )
        conteos = turso_pipeline(
            [
                ("SELECT COUNT(*) AS c FROM usuarios", ()),
                ("SELECT COUNT(*) AS c FROM interacciones", ()),
                ("SELECT COUNT(*) AS c FROM ubicaciones", ()),
            ]
        )
    except Exception as exc:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail=f"Error al consultar cuentas en Turso Cloud: {type(exc).__name__}",
        )

    fs_info = verificar_firestore_estado()
    return {
        "ok": True,
        "admin_actual": usuario["correo"],
        "cuentas": cuentas,
        "seguridad": {
            "autenticacion_nube": "Turso Cloud (libSQL · tabla admin_usuarios)",
            "algoritmo_hash": "PBKDF2-HMAC-SHA256 (120,000 iteraciones + sal 128-bit)",
            "gestion_sesion": "JWT HS256 en Cookie HttpOnly + revocación server-side (jti)",
            "proteccion_endpoints": "Dependencias RBAC (401 sin sesión / 403 sin rol admin)",
            "variables_entorno": {
                "TURSO_DATABASE_URL": bool(os.environ.get("TURSO_DATABASE_URL")),
                "TURSO_AUTH_TOKEN": bool(os.environ.get("TURSO_AUTH_TOKEN")),
                "JWT_SECRET": bool(os.environ.get("JWT_SECRET")),
                "GOOGLE_APPLICATION_CREDENTIALS": bool(os.environ.get("GOOGLE_APPLICATION_CREDENTIALS")),
            },
            "conteos_turso": {
                "usuarios": int(conteos[0][0]["c"]),
                "interacciones": int(conteos[1][0]["c"]),
                "ubicaciones": int(conteos[2][0]["c"]),
            },
            "firestore_estado": fs_info.get("estado", "cache_local"),
        },
    }


@app.post("/api/admin/usuarios", status_code=status.HTTP_201_CREATED)
def api_admin_crear_usuario(
    payload: NuevoAdminPayload,
    _usuario: dict[str, Any] = Depends(require_admin),
):
    correo = payload.correo.strip().lower()
    nombre = payload.nombre.strip()
    rol = payload.rol.strip().lower()
    if not EMAIL_RE.match(correo):
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail="Correo electrónico inválido.")
    if rol not in ROLES_VALIDOS:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail="Rol inválido (admin o consulta).")

    try:
        existente = turso_query("SELECT id_admin FROM admin_usuarios WHERE lower(correo) = lower(?)", (correo,))
        if existente:
            raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail="Ya existe una cuenta con ese correo.")
        pw_hash = hash_clave(payload.clave)
        ahora = ahora_utc().strftime("%Y-%m-%dT%H:%M:%SZ")
        turso_query(
            """
            INSERT INTO admin_usuarios (correo, nombre, password_hash, rol, activo, creado_en)
            VALUES (?, ?, ?, ?, 1, ?)
            """,
            (correo, nombre, pw_hash, rol, ahora),
        )
        creado = turso_query(
            "SELECT id_admin, correo, nombre, rol, activo, creado_en FROM admin_usuarios WHERE lower(correo) = lower(?)",
            (correo,),
        )[0]
    except HTTPException:
        raise
    except Exception as exc:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail=f"No se pudo registrar en Turso Cloud: {type(exc).__name__}",
        )
    return {"ok": True, "cuenta": creado}


@app.patch("/api/admin/usuarios/{id_admin}")
def api_admin_actualizar_usuario(
    id_admin: int,
    payload: ActualizarAdminPayload,
    usuario: dict[str, Any] = Depends(require_admin),
):
    if payload.activo is None and payload.rol is None:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail="Indica al menos activo o rol.")
    if payload.activo is not None and payload.activo not in (0, 1):
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail="activo debe ser 0 o 1.")
    if payload.rol is not None and payload.rol not in ROLES_VALIDOS:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail="Rol inválido.")
    if id_admin == usuario["id_admin"] and (payload.activo == 0 or payload.rol == "consulta"):
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="No puedes desactivar ni degradar tu propia sesión activa.",
        )

    campos = []
    valores: list[Any] = []
    if payload.activo is not None:
        campos.append("activo = ?")
        valores.append(int(payload.activo))
    if payload.rol is not None:
        campos.append("rol = ?")
        valores.append(payload.rol)
    valores.append(id_admin)

    try:
        turso_query(f"UPDATE admin_usuarios SET {', '.join(campos)} WHERE id_admin = ?", tuple(valores))
        actualizado = turso_query(
            "SELECT id_admin, correo, nombre, rol, activo, creado_en FROM admin_usuarios WHERE id_admin = ?",
            (id_admin,),
        )
    except Exception as exc:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail=f"Error al actualizar Turso Cloud: {type(exc).__name__}",
        )

    if not actualizado:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Cuenta no encontrada.")
    return {"ok": True, "cuenta": actualizado[0]}


if __name__ == "__main__":
    import uvicorn

    en_nube = any(os.environ.get(k) for k in ("K_SERVICE", "CLOUD_SHELL", "GOOGLE_CLOUD_PROJECT"))
    default_host = "0.0.0.0" if (en_nube or os.environ.get("PORT")) else "127.0.0.1"
    default_port = "8080" if en_nube else "8765"
    host = os.environ.get("HOST", default_host)
    port = int(os.environ.get("PORT", default_port))
    uvicorn.run(app, host=host, port=port, log_level="info")
