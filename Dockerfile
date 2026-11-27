FROM python:3.12-slim

WORKDIR /app

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    HOST=0.0.0.0 \
    PORT=8080

COPY mvp/requirements.txt ./mvp/requirements.txt
RUN pip install --no-cache-dir -r mvp/requirements.txt

COPY mvp ./mvp
COPY etl/salida/resumen_etl.json ./etl/salida/resumen_etl.json
COPY etl/salida/cuarentena_interacciones.jsonl ./etl/salida/cuarentena_interacciones.jsonl

EXPOSE 8080

CMD ["python", "mvp/server.py"]
