"""Benchmark de rendimiento de MongoDB para la plataforma distribuida.

Mide de forma aislada, sobre el dataset completo de la colección `partidos`:

- Escritura: tiempo total y por documento al guardar el dataset en una
  colección aparte (`bench_partidos`, se vacía antes de cada repetición, así
  que `partidos` no se modifica). Se compara el método de la ingesta (upsert
  con $setOnInsert) sin índice secundario y con índice {temporada: 1}, más
  insert_many como referencia sin idempotencia.
- Lectura hacia Spark: find() del dataset completo (E/S de MongoDB) separado
  de sc.parallelize + count() (cómputo en Spark).
- Búsqueda por temporada en `bench_partidos`, sin y con índice, registrando
  los documentos examinados según explain().

Cada prueba hace 1 repetición de calentamiento (no se guarda) y REPETICIONES
medidas. Salida: runtime/spark/benchmark_mongo.csv y resumen_benchmark_mongo.csv.

Uso (con mongo levantado):
    See README.md for Docker Compose execution instructions.
"""
import csv
import os
import statistics
import time
import uuid

from pyspark import SparkConf, SparkContext
from pymongo import ASCENDING, MongoClient, UpdateOne

MONGO_URI = os.getenv("MONGO_URI", "mongodb://mongo:27017")
MONGO_DB = os.getenv("MONGO_DB", "distributed_data_platform")
MONGO_COLLECTION = os.getenv("MONGO_COLLECTION", "partidos")
BENCH_COLLECTION = "bench_partidos_" + uuid.uuid4().hex
TEMPORADA_BUSQUEDA = 2024
REPETICIONES = 10

OUTPUT_DIR = os.path.abspath(os.getenv(
    "SPARK_BENCHMARK_DIR",
    os.path.join(os.path.dirname(__file__), "..", "..", "runtime", "spark")
))

OUTPUT_FILE = os.path.join(OUTPUT_DIR, "benchmark_mongo.csv")
RESUMEN_FILE = os.path.join(OUTPUT_DIR, "resumen_benchmark_mongo.csv")
CAMPOS = ["prueba", "variante", "rep", "docs", "docs_examinados", "ms", "ms_por_doc"]


def cronometrar(funcion):
    t0 = time.perf_counter()
    resultado = funcion()
    return resultado, (time.perf_counter() - t0) * 1000


def preparar_bench(db, con_indice):
    # La colección se crea fuera del cronómetro en todas las variantes; si no,
    # la variante sin índice mediría además la creación implícita.
    db.drop_collection(BENCH_COLLECTION)
    coleccion = db.create_collection(BENCH_COLLECTION)
    if con_indice:
        coleccion.create_index([("temporada", ASCENDING)])
    return coleccion


def escribir_upsert(coleccion, documentos):
    # Mismo método que services/ingestion/ingesta.py: idempotente por _id.
    ops = [UpdateOne({"_id": d["_id"]}, {"$setOnInsert": d}, upsert=True) for d in documentos]
    return coleccion.bulk_write(ops, ordered=False).upserted_count


def escribir_insert_many(coleccion, documentos):
    # insert_many modifica los dicts que recibe; se pasan copias.
    return len(coleccion.insert_many([dict(d) for d in documentos], ordered=False).inserted_ids)


def fila(prueba, variante, rep, docs, ms, docs_examinados=""):
    return {"prueba": prueba, "variante": variante, "rep": rep, "docs": docs,
            "docs_examinados": docs_examinados, "ms": round(ms, 3),
            "ms_por_doc": round(ms / docs, 6) if docs else ""}


def medir_escritura(db, documentos):
    variantes = [
        ("upsert_sin_indice", escribir_upsert, False),
        ("upsert_indice_temporada", escribir_upsert, True),
        ("insert_many_sin_indice", escribir_insert_many, False),
    ]
    # Las variantes se intercalan en cada repetición para que ninguna cargue
    # sola con el calentamiento de MongoDB o con el orden de ejecución.
    filas = []
    for rep in range(REPETICIONES + 1):
        for variante, escribir, con_indice in variantes:
            coleccion = preparar_bench(db, con_indice)
            escritos, ms = cronometrar(lambda: escribir(coleccion, documentos))
            if escritos != len(documentos) or coleccion.count_documents({}) != len(documentos):
                raise RuntimeError(f"{variante}: se escribieron {escritos} de {len(documentos)}")
            if rep > 0:
                filas.append(fila("escritura", variante, rep, escritos, ms))
    return filas


def medir_lectura(sc, coleccion, particiones):
    filas = []
    for rep in range(REPETICIONES + 1):
        documentos, ms_find = cronometrar(lambda: list(coleccion.find({})))
        cantidad, ms_spark = cronometrar(lambda: sc.parallelize(documentos, particiones).count())
        if cantidad != len(documentos):
            raise RuntimeError(f"Spark contó {cantidad} de {len(documentos)} documentos")
        if rep > 0:
            filas.append(fila("lectura", "find_mongo", rep, cantidad, ms_find))
            filas.append(fila("lectura", "parallelize_count", rep, cantidad, ms_spark))
            filas.append(fila("lectura", "total_hacia_spark", rep, cantidad, ms_find + ms_spark))
    return filas


def medir_busqueda(db, documentos):
    filtro = {"temporada": TEMPORADA_BUSQUEDA}
    filas = []
    for variante, con_indice in [("sin_indice", False), ("indice_temporada", True)]:
        coleccion = preparar_bench(db, con_indice)
        escribir_upsert(coleccion, documentos)
        plan = coleccion.find(filtro).explain()["executionStats"]
        for rep in range(REPETICIONES + 1):
            encontrados, ms = cronometrar(lambda: len(list(coleccion.find(filtro))))
            if rep > 0:
                filas.append(fila(f"busqueda_temporada_{TEMPORADA_BUSQUEDA}", variante, rep,
                                  encontrados, ms, plan["totalDocsExamined"]))
    return filas


def resumir(filas):
    grupos = {}
    for f in filas:
        grupos.setdefault((f["prueba"], f["variante"]), []).append(f)
    resumen = []
    for (prueba, variante), grupo in grupos.items():
        tiempos = [f["ms"] for f in grupo]
        docs = grupo[0]["docs"]
        promedio = statistics.mean(tiempos)
        resumen.append({
            "prueba": prueba,
            "variante": variante,
            "repeticiones": len(tiempos),
            "docs": docs,
            "docs_examinados": grupo[0]["docs_examinados"],
            "promedio_ms": round(promedio, 3),
            "desviacion_ms": round(statistics.stdev(tiempos), 3) if len(tiempos) > 1 else 0,
            "min_ms": round(min(tiempos), 3),
            "max_ms": round(max(tiempos), 3),
            "promedio_ms_por_doc": round(promedio / docs, 6) if docs else "",
        })
    return resumen


def guardar(ruta, filas):
    os.makedirs(OUTPUT_DIR, exist_ok=True)
    with open(ruta, "w", newline="", encoding="utf-8") as archivo:
        writer = csv.DictWriter(archivo, fieldnames=list(filas[0]))
        writer.writeheader()
        writer.writerows(filas)


def main():
    conf = (
        SparkConf()
        .setAppName("DistributedDataPlatform-MongoBenchmark")
        .setMaster(os.getenv("SPARK_MASTER", "local[4]"))
    )
    sc = SparkContext(conf=conf)
    sc.setLogLevel("WARN")
    particiones = int(os.getenv("SPARK_PARTITIONS", "1"))
    cliente = MongoClient(MONGO_URI, serverSelectionTimeoutMS=10000)

    try:
        db = cliente[MONGO_DB]
        documentos = list(db[MONGO_COLLECTION].find({}))
        if not documentos:
            raise RuntimeError(f"La colección '{MONGO_COLLECTION}' está vacía; ejecutar la ingesta primero")
        print(f"Dataset: {len(documentos)} documentos de '{MONGO_COLLECTION}', "
              f"1 calentamiento + {REPETICIONES} medidas por prueba")

        filas = medir_escritura(db, documentos)
        filas += medir_lectura(sc, db[MONGO_COLLECTION], particiones)
        filas += medir_busqueda(db, documentos)
        resumen = resumir(filas)
        guardar(OUTPUT_FILE, filas)
        guardar(RESUMEN_FILE, resumen)

        print()
        print(f"{'prueba':<26}{'variante':<26}{'docs':>6}{'exam.':>7}{'prom ms':>10}{'desv':>9}{'ms/doc':>10}")
        for r in resumen:
            print(f"{r['prueba']:<26}{r['variante']:<26}{r['docs']:>6}{str(r['docs_examinados']):>7}"
                  f"{r['promedio_ms']:>10.2f}{r['desviacion_ms']:>9.2f}{r['promedio_ms_por_doc']:>10.4f}")
        print()
        print(f"Resultados guardados en: {OUTPUT_FILE}")
        print(f"Resumen guardado en:     {RESUMEN_FILE}")

    finally:
        try:
            cliente[MONGO_DB].drop_collection(BENCH_COLLECTION)
        finally:
            cliente.close()
            sc.stop()


if __name__ == "__main__":
    main()
