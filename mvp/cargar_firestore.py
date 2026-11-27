"""Sube la cuarentena y el resumen de la fase 2 a Firestore.

Lee la llave desde GOOGLE_APPLICATION_CREDENTIALS o desde P3/mvp/.env.
No copia la llave al repositorio.
"""

from __future__ import annotations

import json
import os
from pathlib import Path

SALIDA = Path(__file__).resolve().parents[1] / "etl" / "salida"
ENV = Path(__file__).resolve().parent / ".env"


def cargar_env() -> None:
    if not ENV.exists():
        return
    for linea in ENV.read_text(encoding="utf-8").splitlines():
        linea = linea.strip()
        if not linea or linea.startswith("#") or "=" not in linea:
            continue
        clave, _, valor = linea.partition("=")
        os.environ.setdefault(clave.strip(), valor.strip().strip('"').strip("'"))


def documentos() -> tuple[list[dict], dict]:
    filas = []
    with (SALIDA / "cuarentena_interacciones.jsonl").open(encoding="utf-8") as archivo:
        for linea in archivo:
            linea = linea.strip()
            if linea:
                filas.append(json.loads(linea))
    resumen = json.loads((SALIDA / "resumen_etl.json").read_text(encoding="utf-8"))
    return filas, resumen


def subir() -> dict:
    cargar_env()
    ruta = os.environ.get("GOOGLE_APPLICATION_CREDENTIALS", "").strip()
    if not ruta or not Path(ruta).is_file():
        raise SystemExit("No encuentro la llave de Firebase. Revisa GOOGLE_APPLICATION_CREDENTIALS.")

    import firebase_admin
    from firebase_admin import credentials, firestore

    if not firebase_admin._apps:
        firebase_admin.initialize_app(credentials.Certificate(ruta))
    base = firestore.client()
    filas, resumen = documentos()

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

    coleccion = base.collection("cuarentena_interacciones")
    lote = base.batch()
    pendientes = 0
    for fila in filas:
        lote.set(coleccion.document(fila["id_interaccion"]), fila)
        pendientes += 1
        if pendientes == 400:
            lote.commit()
            lote = base.batch()
            pendientes = 0
    if pendientes:
        lote.commit()

    ejecucion = resumen["id_ejecucion_etl"]
    base.collection("resumen_etl_y_cuarentena").document(ejecucion).set(resumen)
    conteo = sum(1 for _ in coleccion.stream())
    return {"proyecto": "community-360-132bf", "cuarentena": conteo, "resumen": ejecucion}


if __name__ == "__main__":
    print(json.dumps(subir(), ensure_ascii=False))
