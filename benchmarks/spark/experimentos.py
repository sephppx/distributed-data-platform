import csv
import os
import statistics
import time

from pyspark import SparkConf, SparkContext, StorageLevel
from pymongo import MongoClient

from main import (
    limpiar_rdd,
    crear_rdd_contribuciones,
    consulta_1,
    consulta_2,
    consulta_3,
    consulta_4,
    consulta_5,
    consulta_6,
    consulta_7,
    consulta_8,
)


MONGO_URI = os.getenv(
    "MONGO_URI",
    "mongodb://mongo:27017"
)

MONGO_DB = os.getenv(
    "MONGO_DB",
    "distributed_data_platform"
)

MONGO_COLLECTION = os.getenv(
    "MONGO_COLLECTION",
    "partidos"
)

# N se calcula en main(): es la cantidad de partidos que deja la limpieza.
N = None
REPETICIONES = 5

OUTPUT_DIR = os.path.abspath(os.getenv(
    "SPARK_BENCHMARK_DIR",
    os.path.join(os.path.dirname(__file__), "..", "..", "runtime", "spark")
))

OUTPUT_FILE = os.path.join(
    OUTPUT_DIR,
    "resultados_experimentos.csv"
)


def cargar_desde_mongo(cantidad=None):
    cliente = MongoClient(MONGO_URI)

    try:
        coleccion = cliente[
            MONGO_DB
        ][
            MONGO_COLLECTION
        ]

        # Se lee la colección completa: los volúmenes se toman después de
        # la limpieza, para que cada escenario tenga solo partidos válidos.
        return list(
            coleccion
            .find({})
            .sort("_id", 1)
        )

    finally:
        cliente.close()


def contar_partidos_limpios(sc):
    rdd = sc.parallelize(
        cargar_desde_mongo(),
        numSlices=1
    )

    limpios, conteos = limpiar_rdd(
        rdd
    )

    limpios.unpersist(
        blocking=True
    )

    return conteos["final"]


def ejecutar_consulta(numero, partidos, contribuciones):
    if numero == 1:
        return consulta_1(
            contribuciones
        ).collect()

    if numero == 2:
        return consulta_2(
            contribuciones
        ).collect()

    if numero == 3:
        return consulta_3(
            contribuciones
        ).collect()

    if numero == 4:
        return consulta_4(
            partidos
        ).collect()

    if numero == 5:
        return consulta_5(
            partidos
        )

    if numero == 6:
        return consulta_6(
            partidos
        ).collect()

    if numero == 7:
        return consulta_7(
            contribuciones
        )

    if numero == 8:
        return consulta_8(
            partidos
        )

    raise ValueError(
        f"Consulta desconocida: Q{numero}"
    )


def medir_consulta(
    numero,
    partidos,
    contribuciones
):
    inicio = time.perf_counter()

    ejecutar_consulta(
        numero,
        partidos,
        contribuciones
    )

    fin = time.perf_counter()

    return (fin - inicio) * 1000


def preparar_dataset(
    sc,
    cantidad,
    particiones
):
    documentos = cargar_desde_mongo()

    rdd = sc.parallelize(
        documentos,
        numSlices=1
    )

    limpios, conteos = limpiar_rdd(
        rdd
    )

    if conteos["final"] < cantidad:
        raise RuntimeError(
            f"Se solicitaron {cantidad} partidos, "
            f"pero después de la limpieza quedaron "
            f"{conteos['final']}"
        )

    # Primeros `cantidad` partidos limpios ordenados por _id, para que los
    # escenarios N/2 y N/4 sean subconjuntos reproducibles de N.
    partidos = (
        limpios
        .sortBy(
            lambda partido: str(partido.get("_id", "")),
            numPartitions=1
        )
        .zipWithIndex()
        .filter(
            lambda item: item[1] < cantidad
        )
        .map(
            lambda item: item[0]
        )
    )

    if particiones > 1:
        partidos = partidos.repartition(
            particiones
        )

    partidos = partidos.persist(
        StorageLevel.MEMORY_ONLY
    )

    volumen_obtenido = partidos.count()

    limpios.unpersist(
        blocking=True
    )

    if volumen_obtenido != cantidad:
        raise RuntimeError(
            f"Se solicitaron {cantidad} partidos, "
            f"pero después de la limpieza quedaron "
            f"{volumen_obtenido}"
        )

    contribuciones = crear_rdd_contribuciones(
        partidos
    )

    contribuciones = contribuciones.persist(
        StorageLevel.MEMORY_ONLY
    )

    contribuciones.count()

    return (
        partidos,
        contribuciones,
        conteos
    )


def ejecutar_configuracion(
    sc,
    nombre,
    cantidad,
    particiones
):
    partidos, contribuciones, conteos = preparar_dataset(
        sc,
        cantidad,
        particiones
    )

    resultados = []

    try:
        for numero_consulta in range(1, 9):
            medir_consulta(
                numero_consulta,
                partidos,
                contribuciones
            )

            tiempos = []

            for repeticion in range(
                1,
                REPETICIONES + 1
            ):
                tiempo = medir_consulta(
                    numero_consulta,
                    partidos,
                    contribuciones
                )

                tiempos.append(
                    tiempo
                )

                resultados.append({
                    "escenario": nombre,
                    "consulta": f"Q{numero_consulta}",
                    "rep": repeticion,
                    "ms": round(
                        tiempo,
                        6
                    ),
                })

            promedio = statistics.mean(
                tiempos
            )

            desviacion = (
                statistics.stdev(tiempos)
                if len(tiempos) > 1
                else 0
            )

            print(
                f"{nombre} | "
                f"Q{numero_consulta} | "
                f"n={cantidad} | "
                f"particiones={partidos.getNumPartitions()} | "
                f"promedio={promedio:.6f} ms | "
                f"desv={desviacion:.6f} ms"
            )

    finally:
        contribuciones.unpersist(
            blocking=True
        )

        partidos.unpersist(
            blocking=True
        )

    return resultados


def guardar_resultados(resultados):
    os.makedirs(
        OUTPUT_DIR,
        exist_ok=True
    )

    campos = [
        "escenario",
        "consulta",
        "rep",
        "ms",
    ]

    with open(
        OUTPUT_FILE,
        "w",
        newline="",
        encoding="utf-8"
    ) as archivo:
        writer = csv.DictWriter(
            archivo,
            fieldnames=campos
        )

        writer.writeheader()
        writer.writerows(
            resultados
        )


def main():
    conf = (
        SparkConf()
        .setAppName(
            "DistributedDataPlatform-SparkExperiments"
        )
        .setMaster(
            os.getenv(
                "SPARK_MASTER",
                "local[4]"
            )
        )
    )

    sc = SparkContext(
        conf=conf
    )

    sc.setLogLevel(
        "WARN"
    )

    n = (
        N
        if N is not None
        else contar_partidos_limpios(sc)
    )

    print(
        f"N = {n} partidos después de la limpieza"
    )

    configuraciones = [
        ("N_1_particion", n, 1),
        ("N_2_particiones", n, 2),
        ("N_4_particiones", n, 4),
        ("N_2", n // 2, 1),
        ("N_4", n // 4, 1),
    ]

    resultados = []

    try:
        for nombre, cantidad, particiones in configuraciones:
            print()
            print(
                f"Ejecutando {nombre}: "
                f"{cantidad} registros, "
                f"{particiones} particiones"
            )

            mediciones = ejecutar_configuracion(
                sc,
                nombre,
                cantidad,
                particiones
            )

            resultados.extend(
                mediciones
            )

        guardar_resultados(
            resultados
        )

        print()
        print(
            f"Resultados guardados en: "
            f"{OUTPUT_FILE}"
        )

    finally:
        sc.stop()


if __name__ == "__main__":
    main()
