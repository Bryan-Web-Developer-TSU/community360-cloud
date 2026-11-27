# COMMUNITY 360 · Analítica de Comunidad en Tiempo Real

Sistema web híbrido de análisis de datos comunitarios sobre **Turso Cloud** (modelo relacional normalizado de 10 tablas) y **Firebase Cloud Firestore / respaldo local de cuarentena** (auditoría de registros sin usuario validado), con autenticación **JWT + PBKDF2-HMAC-SHA256**, **API REST (FastAPI)** y **WebSockets en tiempo real**.

- **Despliegue en Google Cloud Shell:** https://8080-cs-876f7836-e53d-4b56-9029-e0d1ee273406.cs-us-east1-rtep.cloudshell.dev/login
- **Documentación OpenAPI / Swagger:** https://8080-cs-876f7836-e53d-4b56-9029-e0d1ee273406.cs-us-east1-rtep.cloudshell.dev/docs
- **Documento Técnico Final (PDF):** [PROY_U3_Documento_Tecnico_Final_Bastarrachea_Bryan.pdf](PROY_U3_Documento_Tecnico_Final_Bastarrachea_Bryan.pdf)

---

## Arquitectura del Proyecto (Fases 1 a 6)

| Fase | Alcance implementado | Ubicación principal |
| :--- | :--- | :--- |
| **Fase 1** | Modelado relacional de 10 tablas, diccionario de datos y justificación híbrida | [schema_turso.sql](etl/schema_turso.sql) |
| **Fase 2** | Script ETL: deduplicación, limpieza numérica, privacidad geográfica (`consentimiento_datos = no`), cuarentena e ingesta cloud | [community360_etl.py](etl/community360_etl.py) |
| **Fase 3** | Login protegido, hash `PBKDF2-HMAC-SHA256`, JWT en cookie `HttpOnly`, rutas protegidas (`302 -> /login`) y RBAC (`401` / `403`) | [server.py](mvp/server.py) · [login.html](mvp/templates/login.html) |
| **Fase 4** | API REST documentada (`/docs`) para consultas históricas y administración CRUD de interacciones | [COMMUNITY_360_Fase4_Postman_Collection.json](mvp/COMMUNITY_360_Fase4_Postman_Collection.json) |
| **Fase 5** | WebSockets autenticados (`/ws/tablero`) con difusión en tiempo real ante eventos desde Postman/REST | [server.py](mvp/server.py) |
| **Fase 6** | Dashboard analítico responsivo con actualización sin recarga y definiciones matemáticas consistentes | [dashboard.html](mvp/templates/dashboard.html) |

---

## Despliegue rápido en Google Cloud Console (Cloud Shell / VM / Cloud Run)

### Opción A · Ejecución directa en Cloud Shell o máquina virtual (VM)

1. **Clonar el repositorio:**
   ```bash
   git clone <URL_DEL_REPOSITORIO>
   cd <NOMBRE_REPO>
   ```

2. **Crear archivo `.env` dentro de `mvp/.env`** (o en la raíz del repo):
   ```bash
   cat << 'EOF' > mvp/.env
   TURSO_DATABASE_URL=libsql://tu-base.turso.io
   TURSO_AUTH_TOKEN=tu-token-turso
   JWT_SECRET=$(python3 -c "import secrets; print(secrets.token_hex(32))")
   HOST=0.0.0.0
   PORT=8080
   # Opcional si agregas el JSON de Firebase Admin SDK:
   # GOOGLE_APPLICATION_CREDENTIALS=/ruta/al/firebase-adminsdk.json
   EOF
   ```

3. **Instalar dependencias e iniciar servidor:**
   ```bash
   python3 -m venv .venv
   source .venv/bin/activate
   pip install -r mvp/requirements.txt
   python3 mvp/server.py
   ```
   > Al arrancar sin `datos.db`, el servidor crea automáticamente la base auxiliar local y precarga los registros de cuarentena desde [cuarentena_interacciones.jsonl](etl/salida/cuarentena_interacciones.jsonl). En Cloud Shell usa **Vista previa en la web -> Puerto 8080**.

### Opción B · Despliegue en Google Cloud Run

```bash
gcloud run deploy community360 \
  --source . \
  --region us-central1 \
  --allow-unauthenticated \
  --set-env-vars "TURSO_DATABASE_URL=libsql://tu-base.turso.io,TURSO_AUTH_TOKEN=tu-token,JWT_SECRET=tu-secreto-largo"
```

---

## Demostración en Tiempo Real (Postman + Dashboard)

1. Inicia sesión en `/login` con una cuenta con permiso **Administrador**.
2. Mantén abierta la vista `/dashboard` (verás el indicador verde **`En vivo`**).
3. Importa [COMMUNITY_360_Fase4_Postman_Collection.json](mvp/COMMUNITY_360_Fase4_Postman_Collection.json) en Postman (o entra a `/docs`), obtén el token con `POST /api/login` y ejecuta `POST`, `PATCH`, `PUT` o `DELETE /api/interacciones`.
4. Las gráficas, los totales y la tabla de actividad reciente del dashboard se actualizarán automáticamente vía WebSocket sin recargar la página.
