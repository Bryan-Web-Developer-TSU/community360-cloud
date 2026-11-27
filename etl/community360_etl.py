# COMMUNITY 360 · Fase 2
# Limpia los dos CSV y, si hay credenciales, carga TiDB y Firestore.
# Uso: python community360_etl.py --ejecucion etl_20261120_01

from __future__ import annotations

import argparse
import csv
import json
import os
from collections import Counter
from datetime import date, datetime, timezone
from decimal import Decimal, InvalidOperation
from pathlib import Path

BASE = Path(__file__).resolve().parent
DATOS = BASE.parent
SALIDA = BASE / "salida"
SCHEMA = BASE / "schema.sql"
SCHEMA_TURSO = BASE / "schema_turso.sql"

ARCHIVO_USUARIOS = DATOS / "comunidad_virtual_usuarios.csv"
ARCHIVO_INTERACCIONES = DATOS / "comunidad_virtual_1000_interacciones.csv"

# Cola de la distribución: el siguiente queda en 186 mensajes y 493 reacciones.
CORTE_MENSAJES = 200
CORTE_REACCIONES = 500

RANGOS_EDAD = {"18-24", "25-31", "32-38", "39+"}
ESTATUS = {"activo", "en_riesgo", "inactivo"}


def leer_csv(ruta: Path) -> list[dict]:
    with ruta.open(encoding="utf-8-sig", newline="") as archivo:
        return list(csv.DictReader(archivo))


def vacio(valor) -> bool:
    return valor is None or str(valor).strip() == ""


def texto(valor) -> str:
    return "" if valor is None else str(valor).strip()


def quitar_duplicados(filas: list[dict], campos: list[str], nombre: str) -> tuple[list[dict], dict]:
    """Conserva la primera fila de cada identificador. El resto sale del lote."""
    vistos = {campo: set() for campo in campos}
    limpias = []
    tiradas = Counter()
    for fila in filas:
        repetida = False
        for campo in campos:
            clave = texto(fila.get(campo))
            if clave and clave in vistos[campo]:
                tiradas[campo] += 1
                repetida = True
                break
        if repetida:
            continue
        for campo in campos:
            clave = texto(fila.get(campo))
            if clave:
                vistos[campo].add(clave)
        limpias.append(fila)
    return limpias, {"conjunto": nombre, "recibidas": len(filas), "conservadas": len(limpias), "duplicadas": dict(tiradas)}


def normalizar_vacios(fila: dict, columnas: list[str]) -> dict:
    """Una cadena vacía no es un dato: pasa a None."""
    salida = {}
    for columna in columnas:
        valor = fila.get(columna)
        salida[columna] = None if vacio(valor) else str(valor).strip()
    return salida


def parse_fecha(valor: str) -> date:
    return datetime.strptime(valor, "%d/%m/%Y").date()


def parse_timestamp(valor: str) -> datetime:
    bruto = valor.strip().replace("Z", "+00:00")
    marca = datetime.fromisoformat(bruto)
    if marca.tzinfo is None:
        marca = marca.replace(tzinfo=timezone.utc)
    return marca.astimezone(timezone.utc).replace(tzinfo=None)


def parse_decimal(valor: str) -> Decimal:
    return Decimal(str(valor).strip())


def parse_entero(valor: str) -> int:
    numero = int(str(valor).strip())
    if numero < 0:
        raise ValueError("entero negativo")
    return numero


def parse_bool_01(valor: str) -> bool:
    if valor not in {"0", "1"}:
        raise ValueError(valor)
    return valor == "1"


def parse_consentimiento(valor: str) -> bool:
    palabra = valor.strip().lower()
    if palabra not in {"si", "no"}:
        raise ValueError(valor)
    return palabra == "si"


def validar_usuario(fila: dict) -> dict:
    ingreso = parse_fecha(fila["fecha_ingreso"])
    actividad = parse_fecha(fila["ultima_actividad"])
    if actividad < ingreso:
        raise ValueError("ultima_actividad anterior a fecha_ingreso")
    sentimiento = parse_decimal(fila["sentimiento_promedio"])
    if sentimiento < Decimal("-1") or sentimiento > Decimal("1"):
        raise ValueError("sentimiento_promedio fuera de rango")
    if fila["rango_edad"] not in RANGOS_EDAD:
        raise ValueError("rango_edad desconocido")
    if fila["estatus"] not in ESTATUS:
        raise ValueError("estatus desconocido")
    latitud = None if fila["latitud"] is None else parse_decimal(fila["latitud"])
    longitud = None if fila["longitud"] is None else parse_decimal(fila["longitud"])
    if latitud is not None and (latitud < Decimal("-90") or latitud > Decimal("90")):
        raise ValueError("latitud fuera de rango")
    if longitud is not None and (longitud < Decimal("-180") or longitud > Decimal("180")):
        raise ValueError("longitud fuera de rango")
    mensajes = parse_entero(fila["mensajes_30d"])
    reacciones = parse_entero(fila["reacciones_30d"])
    return {
        "id_usuario": fila["id_usuario"],
        "alias": fila["alias"],
        "fecha_ingreso": ingreso,
        "pais": fila["pais"],
        "estado": fila["estado"],
        "ciudad": fila["ciudad"],
        "zona_horaria": fila["zona_horaria"],
        "latitud": latitud,
        "longitud": longitud,
        "rango_edad": fila["rango_edad"],
        "especie_fursona": fila["especie_fursona"],
        "interes_principal": fila["interes_principal"],
        "plataforma_principal": fila["plataforma_principal"],
        "es_artista": parse_bool_01(fila["es_artista"]),
        "mensajes_30d": mensajes,
        "reacciones_30d": reacciones,
        "eventos_asistidos": parse_entero(fila["eventos_asistidos"]),
        "comisiones_compradas": parse_entero(fila["comisiones_compradas"]),
        "sentimiento_promedio": sentimiento,
        "ultima_actividad": actividad,
        "estatus": fila["estatus"],
        "consentimiento_datos": parse_consentimiento(fila["consentimiento_datos"]),
        "es_outlier_actividad": mensajes > CORTE_MENSAJES or reacciones > CORTE_REACCIONES,
    }


def validar_interaccion(fila: dict) -> dict:
    sentimiento = parse_decimal(fila["sentimiento"])
    if sentimiento < Decimal("-1") or sentimiento > Decimal("1"):
        raise ValueError("sentimiento fuera de rango")
    etiquetas = []
    if fila["etiquetas"]:
        etiquetas = [parte.strip().lower() for parte in fila["etiquetas"].split("|") if parte.strip()]
    texto = fila["texto"]
    longitud_reportada = fila["longitud_texto"]
    longitud_corrupta = texto is None and longitud_reportada not in (None, "0")
    return {
        "id_interaccion": fila["id_interaccion"],
        "id_usuario": fila["id_usuario"],
        "timestamp_utc": parse_timestamp(fila["timestamp"]),
        "canal": fila["canal"],
        "tipo": fila["tipo"],
        "tema": fila["tema"],
        "dispositivo": fila["dispositivo"],
        "texto": texto,
        "sentimiento": sentimiento,
        "reacciones_recibidas": parse_entero(fila["reacciones_recibidas"]),
        "etiquetas": etiquetas,
        "idioma": fila["idioma"],
        "longitud_corrupta": longitud_corrupta,
    }


def validar_lote(filas: list[dict], validador, nombre: str) -> tuple[list[dict], list[dict]]:
    buenas = []
    malas = []
    for fila in filas:
        try:
            buenas.append(validador(fila))
        except (ValueError, InvalidOperation, KeyError) as error:
            malas.append({"conjunto": nombre, "id": fila.get("id_usuario") or fila.get("id_interaccion"), "motivo": str(error)})
    return buenas, malas


def aplicar_privacidad(usuarios: list[dict]) -> int:
    """Quien no autorizó no conserva país, ciudad, zona ni coordenadas."""
    anonimizados = 0
    for usuario in usuarios:
        if usuario["consentimiento_datos"]:
            continue
        anonimizados += 1
        usuario["pais"] = None
        usuario["estado"] = None
        usuario["ciudad"] = None
        usuario["zona_horaria"] = None
        usuario["latitud"] = None
        usuario["longitud"] = None
    return anonimizados


def separar_huerfanas(interacciones: list[dict], usuarios: list[dict]) -> tuple[list[dict], list[dict], list[dict]]:
    padrón = {usuario["id_usuario"]: usuario for usuario in usuarios}
    validas = []
    huerfanas = []
    alertas = []
    for fila in interacciones:
        usuario = padrón.get(fila["id_usuario"])
        if usuario is None:
            huerfanas.append(fila)
            continue
        if fila["timestamp_utc"].date() < usuario["fecha_ingreso"]:
            fila["alerta_temporal"] = True
            alertas.append({
                "id": fila["id_interaccion"],
                "id_usuario": fila["id_usuario"],
                "regla": "TS_BEFORE_JOIN",
                "timestamp": fila["timestamp_utc"].strftime("%Y-%m-%dT%H:%M:%SZ"),
                "fecha_ingreso": usuario["fecha_ingreso"].isoformat(),
            })
        else:
            fila["alerta_temporal"] = False
        validas.append(fila)
    return validas, huerfanas, alertas


def expediente_cuarentena(fila: dict, ejecucion: str, detectado: str) -> dict:
    return {
        "id_interaccion": fila["id_interaccion"],
        "id_usuario_reportado": fila["id_usuario"],
        "id_ejecucion_etl": ejecucion,
        "motivo_rechazo": "USER_NOT_FOUND",
        "estado_revision": "en_cuarentena",
        "origen": "etl",
        "detectado_en": detectado,
        "payload_original": {
            "timestamp": fila["timestamp_utc"].strftime("%Y-%m-%dT%H:%M:%SZ"),
            "canal": fila["canal"],
            "tipo": fila["tipo"],
            "tema": fila["tema"],
            "dispositivo": fila["dispositivo"],
            "texto": fila["texto"],
            "sentimiento": float(fila["sentimiento"]),
            "reacciones_recibidas": fila["reacciones_recibidas"],
            "etiquetas": fila["etiquetas"],
        },
    }


def agregados_cuarentena(filas: list[dict]) -> dict:
    sentimientos = [fila["sentimiento"] for fila in filas]
    return {
        "total": len(filas),
        "suma_sentimiento": float(sum(sentimientos, Decimal("0"))),
        "positivas": sum(1 for valor in sentimientos if valor > 0),
        "negativas": sum(1 for valor in sentimientos if valor < 0),
        "suma_reacciones": sum(fila["reacciones_recibidas"] for fila in filas),
        "por_canal": dict(Counter(fila["canal"] for fila in filas)),
        "por_tipo": dict(Counter(fila["tipo"] for fila in filas)),
        "por_tema": dict(Counter(fila["tema"] for fila in filas)),
    }


def escribir_csv(ruta: Path, filas: list[dict], columnas: list[str]) -> None:
    with ruta.open("w", encoding="utf-8-sig", newline="") as archivo:
        writer = csv.DictWriter(archivo, fieldnames=columnas, extrasaction="ignore")
        writer.writeheader()
        for fila in filas:
            plano = {}
            for columna in columnas:
                valor = fila.get(columna)
                if isinstance(valor, bool):
                    if columna == "consentimiento_datos":
                        plano[columna] = "si" if valor else "no"
                    else:
                        plano[columna] = "1" if valor else "0"
                elif isinstance(valor, (date, datetime)):
                    plano[columna] = valor.isoformat(sep=" ") if isinstance(valor, datetime) else valor.isoformat()
                elif isinstance(valor, Decimal):
                    plano[columna] = format(valor, "f")
                elif isinstance(valor, list):
                    plano[columna] = "|".join(valor)
                elif valor is None:
                    plano[columna] = ""
                else:
                    plano[columna] = valor
            writer.writerow(plano)


def exportar(usuarios, validas, huerfanas, resumen, ejecucion: str) -> None:
    SALIDA.mkdir(parents=True, exist_ok=True)
    escribir_csv(
        SALIDA / "usuarios_depurados.csv",
        usuarios,
        [
            "id_usuario", "alias", "fecha_ingreso", "pais", "estado", "ciudad", "zona_horaria",
            "latitud", "longitud", "rango_edad", "especie_fursona", "interes_principal",
            "plataforma_principal", "es_artista", "mensajes_30d", "reacciones_30d",
            "eventos_asistidos", "comisiones_compradas", "sentimiento_promedio",
            "ultima_actividad", "estatus", "consentimiento_datos", "es_outlier_actividad",
        ],
    )
    escribir_csv(
        SALIDA / "interacciones_validas.csv",
        validas,
        [
            "id_interaccion", "id_usuario", "timestamp_utc", "canal", "tipo", "tema",
            "dispositivo", "texto", "sentimiento", "reacciones_recibidas", "etiquetas",
            "alerta_temporal",
        ],
    )
    documentos = [expediente_cuarentena(fila, ejecucion, resumen["ejecutado_en"]) for fila in huerfanas]
    with (SALIDA / "cuarentena_interacciones.jsonl").open("w", encoding="utf-8") as archivo:
        for documento in documentos:
            archivo.write(json.dumps(documento, ensure_ascii=False) + "\n")
    (SALIDA / "resumen_etl.json").write_text(json.dumps(resumen, ensure_ascii=False, indent=2), encoding="utf-8")


def catalogo(valores: list[str]) -> dict[str, int]:
    return {nombre: indice for indice, nombre in enumerate(sorted(set(valores)), start=1)}


def armar_carga(usuarios, validas, momento: datetime) -> dict:
    canales = catalogo([u["plataforma_principal"] for u in usuarios] + [f["canal"] for f in validas])
    tipos = catalogo([f["tipo"] for f in validas])
    temas = catalogo([f["tema"] for f in validas])
    dispositivos = catalogo([f["dispositivo"] for f in validas])
    nombres_etiqueta = sorted({etiqueta for fila in validas for etiqueta in fila["etiquetas"]})
    etiquetas = {nombre: indice for indice, nombre in enumerate(nombres_etiqueta, start=1)}

    ubicaciones = {}
    for usuario in usuarios:
        if not usuario["consentimiento_datos"] or not usuario["ciudad"]:
            continue
        clave = (usuario["pais"], usuario["estado"], usuario["ciudad"])
        ubicaciones.setdefault(clave, usuario["zona_horaria"])
    id_ubicacion = {clave: indice for indice, clave in enumerate(sorted(ubicaciones), start=1)}

    return {
        "canales": canales,
        "tipos": tipos,
        "temas": temas,
        "dispositivos": dispositivos,
        "etiquetas": etiquetas,
        "ubicaciones": ubicaciones,
        "id_ubicacion": id_ubicacion,
        "momento": momento,
    }


def verificar_privacidad_local(usuarios: list[dict]) -> dict:
    sin_permiso = [u for u in usuarios if not u["consentimiento_datos"]]
    con_geo = [
        u["id_usuario"] for u in sin_permiso
        if any(u[campo] is not None for campo in ("pais", "estado", "ciudad", "zona_horaria", "latitud", "longitud"))
    ]
    return {"sin_consentimiento": len(sin_permiso), "con_geo_todavia": len(con_geo), "ids": con_geo[:5]}


def variables_tidb() -> dict | None:
    claves = ("TIDB_HOST", "TIDB_USER", "TIDB_PASSWORD", "TIDB_DATABASE")
    if not all(os.environ.get(clave) for clave in claves):
        return None
    return {
        "host": os.environ["TIDB_HOST"],
        "port": int(os.environ.get("TIDB_PORT", "4000")),
        "user": os.environ["TIDB_USER"],
        "password": os.environ["TIDB_PASSWORD"],
        "database": os.environ["TIDB_DATABASE"],
        "ca": os.environ.get("TIDB_SSL_CA"),
    }


def pares(mapa: dict[str, int]) -> list[tuple]:
    return [(indice, nombre) for nombre, indice in mapa.items()]


def cargar_tidb_filas(usuarios, validas, carga, cfg) -> dict:
    import pymysql

    ssl = {"ca": cfg["ca"]} if cfg["ca"] else {}
    conexion = pymysql.connect(
        host=cfg["host"],
        port=cfg["port"],
        user=cfg["user"],
        password=cfg["password"],
        database=cfg["database"],
        charset="utf8mb4",
        autocommit=False,
        ssl=ssl or None,
    )
    momento = carga["momento"].strftime("%Y-%m-%d %H:%M:%S")
    try:
        with conexion.cursor() as cursor:
            for sentencia in [parte.strip() for parte in SCHEMA.read_text(encoding="utf-8").split(";") if parte.strip()]:
                cursor.execute(sentencia)
            cursor.execute("SET FOREIGN_KEY_CHECKS = 0")
            for tabla in (
                "interaccion_etiqueta", "interacciones", "usuarios", "etiquetas",
                "dispositivos", "temas", "tipos_interaccion", "canales", "ubicaciones",
            ):
                cursor.execute(f"TRUNCATE TABLE {tabla}")
            cursor.execute("SET FOREIGN_KEY_CHECKS = 1")
            cursor.executemany("INSERT INTO canales (id_canal, nombre) VALUES (%s, %s)", pares(carga["canales"]))
            cursor.executemany("INSERT INTO tipos_interaccion (id_tipo, nombre) VALUES (%s, %s)", pares(carga["tipos"]))
            cursor.executemany("INSERT INTO temas (id_tema, nombre) VALUES (%s, %s)", pares(carga["temas"]))
            cursor.executemany("INSERT INTO dispositivos (id_dispositivo, nombre) VALUES (%s, %s)", pares(carga["dispositivos"]))
            cursor.executemany("INSERT INTO etiquetas (id_etiqueta, nombre) VALUES (%s, %s)", pares(carga["etiquetas"]))
            cursor.executemany(
                "INSERT INTO ubicaciones (id_ubicacion, pais, estado, ciudad, zona_horaria) VALUES (%s, %s, %s, %s, %s)",
                [
                    (carga["id_ubicacion"][clave], clave[0], clave[1], clave[2], zona)
                    for clave, zona in carga["ubicaciones"].items()
                ],
            )
            cursor.executemany(
                """
                INSERT INTO usuarios (
                  id_usuario, alias, fecha_ingreso, id_ubicacion, latitud, longitud,
                  rango_edad, especie_fursona, interes_principal, id_canal_principal,
                  es_artista, mensajes_30d, reacciones_30d, eventos_asistidos, comisiones_compradas,
                  sentimiento_promedio, ultima_actividad, estatus, consentimiento_datos, es_outlier_actividad
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                """,
                [
                    (
                        u["id_usuario"], u["alias"], u["fecha_ingreso"],
                        carga["id_ubicacion"].get((u["pais"], u["estado"], u["ciudad"])) if u["ciudad"] else None,
                        u["latitud"], u["longitud"], u["rango_edad"], u["especie_fursona"], u["interes_principal"],
                        carga["canales"][u["plataforma_principal"]], int(u["es_artista"]),
                        u["mensajes_30d"], u["reacciones_30d"], u["eventos_asistidos"], u["comisiones_compradas"],
                        u["sentimiento_promedio"], u["ultima_actividad"], u["estatus"],
                        int(u["consentimiento_datos"]), int(u["es_outlier_actividad"]),
                    )
                    for u in usuarios
                ],
            )
            cursor.executemany(
                """
                INSERT INTO interacciones (
                  id_interaccion, id_usuario, id_canal, id_tipo, id_tema, id_dispositivo,
                  timestamp_utc, texto, sentimiento, reacciones_recibidas, origen_carga, creado_en, actualizado_en
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, 'etl', %s, %s)
                """,
                [
                    (
                        f["id_interaccion"], f["id_usuario"], carga["canales"][f["canal"]], carga["tipos"][f["tipo"]],
                        carga["temas"][f["tema"]], carga["dispositivos"][f["dispositivo"]],
                        f["timestamp_utc"].strftime("%Y-%m-%d %H:%M:%S"), f["texto"], f["sentimiento"],
                        f["reacciones_recibidas"], momento, momento,
                    )
                    for f in validas
                ],
            )
            puentes = [
                (f["id_interaccion"], carga["etiquetas"][etiqueta])
                for f in validas for etiqueta in f["etiquetas"]
            ]
            if puentes:
                cursor.executemany(
                    "INSERT INTO interaccion_etiqueta (id_interaccion, id_etiqueta) VALUES (%s, %s)",
                    puentes,
                )
            cursor.execute(
                """
                SELECT COUNT(*) FROM usuarios
                WHERE consentimiento_datos = 0
                  AND (id_ubicacion IS NOT NULL OR latitud IS NOT NULL OR longitud IS NOT NULL)
                """
            )
            geo_residual = cursor.fetchone()[0]
            cursor.execute("SELECT COUNT(*) FROM usuarios")
            total_usuarios = cursor.fetchone()[0]
            cursor.execute("SELECT COUNT(*) FROM interacciones")
            total_interacciones = cursor.fetchone()[0]
        conexion.commit()
    except Exception:
        conexion.rollback()
        raise
    finally:
        conexion.close()
    return {
        "motor": "tidb",
        "usuarios": total_usuarios,
        "interacciones": total_interacciones,
        "sin_consentimiento_con_geo": geo_residual,
    }


def cargar_firestore(huerfanas, resumen, ejecucion: str) -> dict:
    import firebase_admin
    from firebase_admin import credentials, firestore

    credencial = os.environ.get("GOOGLE_APPLICATION_CREDENTIALS")
    if not credencial:
        raise RuntimeError("falta GOOGLE_APPLICATION_CREDENTIALS")
    if not firebase_admin._apps:
        firebase_admin.initialize_app(credentials.Certificate(credencial))
    base = firestore.client()
    for nombre in ("cuarentena_interacciones", "resumen_etl_y_cuarentena"):
        coleccion = base.collection(nombre)
        while True:
            pagina = list(coleccion.limit(200).stream())
            if not pagina:
                break
            lote = base.batch()
            for documento in pagina:
                lote.delete(documento.reference)
            lote.commit()
    lote = base.batch()
    pendientes = 0
    for fila in huerfanas:
        documento = expediente_cuarentena(fila, ejecucion, resumen["ejecutado_en"])
        lote.set(base.collection("cuarentena_interacciones").document(fila["id_interaccion"]), documento)
        pendientes += 1
        if pendientes == 400:
            lote.commit()
            lote = base.batch()
            pendientes = 0
    if pendientes:
        lote.commit()
    base.collection("resumen_etl_y_cuarentena").document(ejecucion).set(resumen)
    return {"motor": "firestore", "cuarentena": len(huerfanas), "resumen": ejecucion}


def variables_turso() -> dict | None:
    url = os.environ.get("TURSO_DATABASE_URL", "").strip()
    token = os.environ.get("TURSO_AUTH_TOKEN", "").strip()
    if not url or not token:
        return None
    if url.startswith("libsql://"):
        url = "https://" + url[len("libsql://"):]
    return {"url": url.rstrip("/"), "token": token}


def _arg_turso(valor):
    if valor is None:
        return {"type": "null"}
    if isinstance(valor, bool):
        return {"type": "integer", "value": str(int(valor))}
    if isinstance(valor, int):
        return {"type": "integer", "value": str(valor)}
    if isinstance(valor, Decimal):
        return {"type": "float", "value": float(valor)}
    if isinstance(valor, float):
        return {"type": "float", "value": valor}
    if isinstance(valor, datetime):
        return {"type": "text", "value": valor.strftime("%Y-%m-%d %H:%M:%S")}
    if isinstance(valor, date):
        return {"type": "text", "value": valor.isoformat()}
    return {"type": "text", "value": str(valor)}


def _stmt_turso(sql: str, valores=()):
    cuerpo = {"sql": sql}
    if valores:
        cuerpo["args"] = [_arg_turso(valor) for valor in valores]
    return {"type": "execute", "stmt": cuerpo}


def _turso_pipeline(cfg: dict, sentencias: list[dict]) -> list[dict]:
    import json as _json
    import urllib.request

    respuestas = []
    for inicio in range(0, len(sentencias), 80):
        lote = sentencias[inicio:inicio + 80]
        cuerpo = _json.dumps({"requests": [*lote, {"type": "close"}]}).encode("utf-8")
        peticion = urllib.request.Request(
            cfg["url"] + "/v2/pipeline",
            data=cuerpo,
            headers={"Authorization": "Bearer " + cfg["token"], "Content-Type": "application/json"},
            method="POST",
        )
        with urllib.request.urlopen(peticion, timeout=120) as respuesta:
            payload = _json.loads(respuesta.read().decode("utf-8"))
        for item in payload.get("results", []):
            if item.get("type") == "error":
                raise RuntimeError(item.get("error", {}).get("message", "error de Turso"))
            respuestas.append(item)
    return respuestas


def _valor_celda(celda) -> str:
    if celda is None or celda.get("type") == "null":
        return ""
    return str(celda.get("value", ""))


def _filas_turso(resultado_execute) -> list[list[str]]:
    resultado = resultado_execute["response"]["result"]
    return [[_valor_celda(celda) for celda in fila] for fila in resultado.get("rows", [])]


def _sentencias_sql(texto: str) -> list[str]:
    lineas = [linea for linea in texto.splitlines() if not linea.strip().startswith("--")]
    return [parte.strip() for parte in "\n".join(lineas).split(";") if parte.strip()]


def cargar_turso(usuarios, validas, carga) -> dict:
    cfg = variables_turso()
    momento = carga["momento"].strftime("%Y-%m-%d %H:%M:%S")
    sentencias = [
        _stmt_turso("PRAGMA foreign_keys = OFF"),
        _stmt_turso("DROP TABLE IF EXISTS interaccion_etiqueta"),
        _stmt_turso("DROP TABLE IF EXISTS interacciones"),
        _stmt_turso("DROP TABLE IF EXISTS usuarios"),
        _stmt_turso("DROP TABLE IF EXISTS admin_usuarios"),
        _stmt_turso("DROP TABLE IF EXISTS etiquetas"),
        _stmt_turso("DROP TABLE IF EXISTS dispositivos"),
        _stmt_turso("DROP TABLE IF EXISTS temas"),
        _stmt_turso("DROP TABLE IF EXISTS tipos_interaccion"),
        _stmt_turso("DROP TABLE IF EXISTS canales"),
        _stmt_turso("DROP TABLE IF EXISTS ubicaciones"),
    ]
    for sentencia in _sentencias_sql(SCHEMA_TURSO.read_text(encoding="utf-8")):
        sentencias.append(_stmt_turso(sentencia))
    sentencias.append(_stmt_turso("PRAGMA foreign_keys = ON"))
    for indice, nombre in pares(carga["canales"]):
        sentencias.append(_stmt_turso("INSERT INTO canales (id_canal, nombre) VALUES (?, ?)", (indice, nombre)))
    for indice, nombre in pares(carga["tipos"]):
        sentencias.append(_stmt_turso("INSERT INTO tipos_interaccion (id_tipo, nombre) VALUES (?, ?)", (indice, nombre)))
    for indice, nombre in pares(carga["temas"]):
        sentencias.append(_stmt_turso("INSERT INTO temas (id_tema, nombre) VALUES (?, ?)", (indice, nombre)))
    for indice, nombre in pares(carga["dispositivos"]):
        sentencias.append(_stmt_turso("INSERT INTO dispositivos (id_dispositivo, nombre) VALUES (?, ?)", (indice, nombre)))
    for indice, nombre in pares(carga["etiquetas"]):
        sentencias.append(_stmt_turso("INSERT INTO etiquetas (id_etiqueta, nombre) VALUES (?, ?)", (indice, nombre)))
    for clave, zona in carga["ubicaciones"].items():
        sentencias.append(_stmt_turso(
            "INSERT INTO ubicaciones (id_ubicacion, pais, estado, ciudad, zona_horaria) VALUES (?, ?, ?, ?, ?)",
            (carga["id_ubicacion"][clave], clave[0], clave[1], clave[2], zona),
        ))
    for usuario in usuarios:
        ubicacion = carga["id_ubicacion"].get((usuario["pais"], usuario["estado"], usuario["ciudad"])) if usuario["ciudad"] else None
        sentencias.append(_stmt_turso(
            """
            INSERT INTO usuarios (
              id_usuario, alias, fecha_ingreso, id_ubicacion, latitud, longitud,
              rango_edad, especie_fursona, interes_principal, id_canal_principal,
              es_artista, mensajes_30d, reacciones_30d, eventos_asistidos, comisiones_compradas,
              sentimiento_promedio, ultima_actividad, estatus, consentimiento_datos, es_outlier_actividad
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                usuario["id_usuario"], usuario["alias"], usuario["fecha_ingreso"], ubicacion,
                usuario["latitud"], usuario["longitud"], usuario["rango_edad"], usuario["especie_fursona"],
                usuario["interes_principal"], carga["canales"][usuario["plataforma_principal"]],
                int(usuario["es_artista"]), usuario["mensajes_30d"], usuario["reacciones_30d"],
                usuario["eventos_asistidos"], usuario["comisiones_compradas"], usuario["sentimiento_promedio"],
                usuario["ultima_actividad"], usuario["estatus"], int(usuario["consentimiento_datos"]),
                int(usuario["es_outlier_actividad"]),
            ),
        ))
    for fila in validas:
        sentencias.append(_stmt_turso(
            """
            INSERT INTO interacciones (
              id_interaccion, id_usuario, id_canal, id_tipo, id_tema, id_dispositivo,
              timestamp_utc, texto, sentimiento, reacciones_recibidas, origen_carga, creado_en, actualizado_en
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'etl', ?, ?)
            """,
            (
                fila["id_interaccion"], fila["id_usuario"], carga["canales"][fila["canal"]],
                carga["tipos"][fila["tipo"]], carga["temas"][fila["tema"]], carga["dispositivos"][fila["dispositivo"]],
                fila["timestamp_utc"], fila["texto"], fila["sentimiento"], fila["reacciones_recibidas"], momento, momento,
            ),
        ))
    for fila in validas:
        for etiqueta in fila["etiquetas"]:
            sentencias.append(_stmt_turso(
                "INSERT INTO interaccion_etiqueta (id_interaccion, id_etiqueta) VALUES (?, ?)",
                (fila["id_interaccion"], carga["etiquetas"][etiqueta]),
            ))
    _turso_pipeline(cfg, sentencias)
    consulta = _turso_pipeline(cfg, [
        _stmt_turso("SELECT name FROM sqlite_schema WHERE type = 'table' AND name NOT LIKE 'sqlite_%' ORDER BY name"),
        _stmt_turso("SELECT COUNT(*) FROM usuarios"),
        _stmt_turso("SELECT COUNT(*) FROM interacciones"),
        _stmt_turso("SELECT COUNT(*) FROM interaccion_etiqueta"),
        _stmt_turso("SELECT COUNT(*) FROM ubicaciones"),
        _stmt_turso(
            """
            SELECT COUNT(*) FROM usuarios
            WHERE consentimiento_datos = 0
              AND (id_ubicacion IS NOT NULL OR latitud IS NOT NULL OR longitud IS NOT NULL)
            """
        ),
        _stmt_turso(
            "SELECT id_usuario, alias, id_ubicacion, latitud, longitud FROM usuarios WHERE id_usuario = 'U000004'"
        ),
    ])
    tablas = [fila[0] for fila in _filas_turso(consulta[0])]
    conteos = [int(_filas_turso(item)[0][0]) for item in consulta[1:6]]
    ejemplo = _filas_turso(consulta[6])
    return {
        "motor": "turso",
        "base": "miniproyecto-bryanbastarrachea",
        "region": "aws-ca-central-1",
        "tablas": tablas,
        "usuarios": conteos[0],
        "interacciones": conteos[1],
        "etiquetas_puente": conteos[2],
        "ubicaciones": conteos[3],
        "sin_consentimiento_con_geo": conteos[4],
        "U000004": ejemplo[0] if ejemplo else [],
    }


def cargar_nube(usuarios, validas, huerfanas, resumen, carga, ejecucion: str) -> dict:
    resultado = {"turso": None, "tidb": None, "firestore": None}
    if variables_turso():
        resultado["turso"] = {"estado": "CARGADA", **cargar_turso(usuarios, validas, carga)}
        resultado["tidb"] = {"estado": "NO_USADA", "motivo": "el registro de TiDB Cloud no terminó; el SQL quedó en Turso"}
    else:
        cfg = variables_tidb()
        if cfg is None:
            resultado["tidb"] = {"estado": "OMITIDA", "motivo": "faltan TIDB_HOST, TIDB_USER, TIDB_PASSWORD o TIDB_DATABASE"}
        else:
            resultado["tidb"] = {"estado": "CARGADA", **cargar_tidb_filas(usuarios, validas, carga, cfg)}
    if not os.environ.get("GOOGLE_APPLICATION_CREDENTIALS"):
        resultado["firestore"] = {"estado": "OMITIDA", "motivo": "falta GOOGLE_APPLICATION_CREDENTIALS"}
    else:
        resultado["firestore"] = {"estado": "CARGADA", **cargar_firestore(huerfanas, resumen, ejecucion)}
    return resultado


def procesar(ejecucion: str) -> dict:
    crudos_usuarios = leer_csv(ARCHIVO_USUARIOS)
    crudas_interacciones = leer_csv(ARCHIVO_INTERACCIONES)
    columnas_u = list(crudos_usuarios[0].keys())
    columnas_i = list(crudas_interacciones[0].keys())

    usuarios_sin_dup, rep_u = quitar_duplicados(crudos_usuarios, ["id_usuario", "alias"], "usuarios")
    interacciones_sin_dup, rep_i = quitar_duplicados(crudas_interacciones, ["id_interaccion"], "interacciones")

    usuarios_norm = [normalizar_vacios(fila, columnas_u) for fila in usuarios_sin_dup]
    interacciones_norm = [normalizar_vacios(fila, columnas_i) for fila in interacciones_sin_dup]

    usuarios, errores_u = validar_lote(usuarios_norm, validar_usuario, "usuarios")
    interacciones, errores_i = validar_lote(interacciones_norm, validar_interaccion, "interacciones")
    if errores_u or errores_i:
        raise SystemExit(f"tipos invalidos: usuarios={len(errores_u)} interacciones={len(errores_i)} {errores_u[:3]} {errores_i[:3]}")

    idiomas = {fila["idioma"] for fila in interacciones}
    anonimizados = aplicar_privacidad(usuarios)
    validas, huerfanas, alertas = separar_huerfanas(interacciones, usuarios)
    privacidad = verificar_privacidad_local(usuarios)
    if privacidad["con_geo_todavia"]:
        raise SystemExit(f"privacidad incompleta: {privacidad}")

    ahora = datetime.now(timezone.utc).replace(microsecond=0)
    outliers = [u["id_usuario"] for u in usuarios if u["es_outlier_actividad"]]
    longitudes = sum(1 for fila in interacciones if fila["longitud_corrupta"])
    resumen = {
        "id_ejecucion_etl": ejecucion,
        "ejecutado_en": ahora.strftime("%Y-%m-%dT%H:%M:%SZ"),
        "estado": "COMPLETADO",
        "resumen_usuarios": {
            "recibidos": len(crudos_usuarios),
            "duplicados": sum(rep_u["duplicadas"].values()),
            "aceptados_sql": len(usuarios),
            "anonimizados": anonimizados,
            "outliers": len(outliers),
            "ids_outlier": outliers,
        },
        "resumen_interacciones": {
            "recibidas": len(crudas_interacciones),
            "duplicadas": sum(rep_i["duplicadas"].values()),
            "aceptadas_sql": len(validas),
            "cuarentena": len(huerfanas),
            "longitudes_corregidas": longitudes,
            "alertas_temporales": len(alertas),
            "idioma_constante": sorted(idiomas),
        },
        "agregados_cuarentena": agregados_cuarentena(huerfanas),
        "alertas_detectadas": alertas,
        "privacidad_local": privacidad,
        "ejemplo_anonimo": next(u["id_usuario"] + " " + u["alias"] for u in usuarios if u["id_usuario"] == "U000004"),
    }
    exportar(usuarios, validas, huerfanas, resumen, ejecucion)
    carga = armar_carga(usuarios, validas, ahora)
    resumen["carga_nube"] = cargar_nube(usuarios, validas, huerfanas, resumen, carga, ejecucion)
    (SALIDA / "resumen_etl.json").write_text(json.dumps(resumen, ensure_ascii=False, indent=2), encoding="utf-8")
    return resumen


def imprimir(resumen: dict) -> str:
    usuarios = resumen["resumen_usuarios"]
    interacciones = resumen["resumen_interacciones"]
    privacidad = resumen["privacidad_local"]
    lineas = [
        "COMMUNITY 360 · ETL",
        f"ejecucion {resumen['id_ejecucion_etl']}  {resumen['ejecutado_en']}  {resumen['estado']}",
        "",
        "[1] duplicados",
        f"    usuarios {usuarios['recibidos']} recibidos, {usuarios['duplicados']} duplicados, {usuarios['aceptados_sql']} conservados",
        f"    interacciones {interacciones['recibidas']} recibidas, {interacciones['duplicadas']} duplicadas",
        "[2] vacios a nulo  (latitud/longitud, texto de reacciones, etiquetas, ciudad de interacciones)",
        "[3] fechas a ISO, etiquetas separadas por |, idioma constante omitido: " + ",".join(interacciones["idioma_constante"]),
        "[4] tipos validados antes de armar la carga (enteros, decimales, fechas, booleanos)",
        "[5] referencias",
        f"    validas hacia SQL {interacciones['aceptadas_sql']}",
        f"    cuarentena USER_NOT_FOUND {interacciones['cuarentena']}",
        f"    alertas timestamp < fecha_ingreso {interacciones['alertas_temporales']} (no se borran)",
        "[6] privacidad",
        f"    anonimizados {usuarios['anonimizados']}",
        f"    sin consentimiento con geo todavia {privacidad['con_geo_todavia']}",
        f"    ejemplo {resumen['ejemplo_anonimo']}: ciudad y zona eliminadas",
        f"    outliers (mensajes>{CORTE_MENSAJES} o reacciones>{CORTE_REACCIONES}): {', '.join(usuarios['ids_outlier'])}",
        f"    longitudes de texto corregidas {interacciones['longitudes_corregidas']}",
        "[7] archivos",
        "    salida/usuarios_depurados.csv",
        "    salida/interacciones_validas.csv",
        "    salida/cuarentena_interacciones.jsonl",
        "    salida/resumen_etl.json",
        "[8] nube",
        "    Turso: " + json.dumps(resumen["carga_nube"].get("turso"), ensure_ascii=False),
        "    Firestore: " + json.dumps(resumen["carga_nube"]["firestore"], ensure_ascii=False),
    ]
    texto_log = "\n".join(lineas)
    print(texto_log)
    (SALIDA / "consola.txt").write_text(texto_log + "\n", encoding="utf-8")
    return texto_log


def cargar_env() -> None:
    """Lee .env local sin pisar variables que ya vengan del sistema."""
    for ruta in (BASE / ".env", DATOS.parent / ".env"):
        if not ruta.exists():
            continue
        for linea in ruta.read_text(encoding="utf-8").splitlines():
            linea = linea.strip()
            if not linea or linea.startswith("#") or "=" not in linea:
                continue
            clave, _, valor = linea.partition("=")
            os.environ.setdefault(clave.strip(), valor.strip().strip('"').strip("'"))


def main() -> None:
    cargar_env()
    parser = argparse.ArgumentParser()
    parser.add_argument("--ejecucion", default="etl_20261120_01")
    args = parser.parse_args()
    resumen = procesar(args.ejecucion)
    imprimir(resumen)


if __name__ == "__main__":
    main()
