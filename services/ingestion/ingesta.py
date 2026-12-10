"""Ingesta de partidos en MongoDB para la plataforma distribuida.

Lee el snapshot data/partidos.json (o recolecta desde Soccerway con
--recolectar) y lo guarda en la colección cruda `partidos`. La inserción es
idempotente: cada partido usa el ID de Soccerway como _id y se escribe con
upsert + $setOnInsert, así que re-ejecutar la ingesta no duplica ni modifica
documentos existentes.

Aquí solo se descartan registros que no se pueden identificar (sin _id o sin
equipos). Los partidos no finalizados se guardan igual: la limpieza la hace
Spark.

Uso:
    python ingesta.py                 # modo offline, desde el snapshot
    python ingesta.py --recolectar    # scrapea Soccerway y luego ingesta
"""
import argparse
import csv
import json
import os
import time
from datetime import datetime, timezone
from pathlib import Path

from pymongo import MongoClient, UpdateOne

import recolectar

MONGO_URI = os.getenv("MONGO_URI", "mongodb://mongo:27017")
MONGO_DB = os.getenv("MONGO_DB", "distributed_data_platform")
MONGO_COLLECTION = os.getenv("MONGO_COLLECTION", "partidos")
SNAPSHOT = Path("data/partidos.json")
REGISTRO = Path(os.getenv("RESULTADOS_DIR", "/analytics_results")) / "ingestas.csv"


def a_documento(partido: dict, ahora: datetime) -> dict:
    doc = {k: v for k, v in partido.items() if k != "match_id"}
    doc["_id"] = partido.get("match_id")
    doc["ingestado_en"] = ahora
    return doc


def es_identificable(doc: dict) -> bool:
    return bool(doc.get("_id") and doc.get("equipo_local") and doc.get("equipo_visita"))


def preparar(partidos: list) -> tuple[list, dict]:
    """Valida y deduplica dentro del lote; devuelve los documentos y los conteos."""
    ahora = datetime.now(timezone.utc)
    docs, vistos = [], set()
    descartados = duplicados_lote = 0
    for p in partidos:
        doc = a_documento(p, ahora)
        if not es_identificable(doc):
            descartados += 1
        elif doc["_id"] in vistos:
            duplicados_lote += 1
        else:
            vistos.add(doc["_id"])
            docs.append(doc)
    return docs, {"leidos": len(partidos), "descartados": descartados,
                  "duplicados_lote": duplicados_lote}


def insertar(coleccion, docs: list) -> dict:
    ops = [UpdateOne({"_id": d["_id"]}, {"$setOnInsert": d}, upsert=True) for d in docs]
    t0 = time.perf_counter()
    r = coleccion.bulk_write(ops, ordered=False) if ops else None
    ms = (time.perf_counter() - t0) * 1000
    return {"insertados": r.upserted_count if r else 0,
            "omitidos_existentes": r.matched_count if r else 0,
            "ms": round(ms, 2)}


def registrar(fila: dict):
    REGISTRO.parent.mkdir(parents=True, exist_ok=True)
    nuevo = not REGISTRO.exists()
    with REGISTRO.open("a", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=list(fila))
        if nuevo:
            w.writeheader()
        w.writerow(fila)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--recolectar", action="store_true",
                    help="scrapear Soccerway antes de ingestar (por defecto usa el snapshot)")
    a = ap.parse_args()

    if a.recolectar:
        partidos, resumen = recolectar.recolectar(2017, recolectar.TEMPORADA_ACTUAL)
        SNAPSHOT.write_text(json.dumps(partidos, ensure_ascii=False, indent=1), encoding="utf-8")
        SNAPSHOT.with_name("resumen_recoleccion.json").write_text(json.dumps(
            {"fecha": datetime.now(timezone.utc).date().isoformat(), "total": len(partidos),
             "unicos": len({p["match_id"] for p in partidos}), "temporadas": resumen},
            ensure_ascii=False, indent=1), encoding="utf-8")
        print(f"Recolectados desde Soccerway: {len(partidos)}")
    else:
        partidos = json.loads(SNAPSHOT.read_text(encoding="utf-8"))
        print(f"Leídos desde el snapshot {SNAPSHOT}: {len(partidos)}")

    docs, conteos = preparar(partidos)
    cliente = MongoClient(MONGO_URI, serverSelectionTimeoutMS=10000)
    try:
        coleccion = cliente[MONGO_DB][MONGO_COLLECTION]
        conteos.update(insertar(coleccion, docs))
        conteos["total_coleccion"] = coleccion.count_documents({})
    finally:
        cliente.close()

    print(f"Descartados por inconsistencia: {conteos['descartados']}")
    print(f"Duplicados dentro del lote:     {conteos['duplicados_lote']}")
    print(f"Insertados:                     {conteos['insertados']}")
    print(f"Omitidos (ya existían):         {conteos['omitidos_existentes']}")
    print(f"Total en '{MONGO_COLLECTION}':  {conteos['total_coleccion']}  ({conteos['ms']} ms)")
    registrar({"fecha": datetime.now(timezone.utc).isoformat(timespec="seconds"),
               "origen": "soccerway" if a.recolectar else "snapshot", **conteos})


if __name__ == "__main__":
    main()
