import os

from pyspark import SparkConf, SparkContext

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

from test_consultas import crear_datos


def materializar(resultado):
    if hasattr(resultado, "collect"):
        return resultado.collect()
    return resultado


def canonizar(valor):
    if isinstance(valor, dict):
        elementos = [
            (repr(clave), canonizar(contenido))
            for clave, contenido in valor.items()
        ]
        return sorted(elementos, key=repr)

    if isinstance(valor, (list, tuple, set)):
        elementos = [
            canonizar(elemento)
            for elemento in valor
        ]
        return sorted(elementos, key=repr)

    return valor


def ejecutar_consultas(sc, numero_particiones):
    datos = crear_datos()

    rdd = sc.parallelize(
        datos,
        numero_particiones
    )

    partidos, conteos = limpiar_rdd(rdd)

    assert conteos["entrada"] == 10
    assert conteos["final"] == 9

    contribuciones = crear_rdd_contribuciones(
        partidos
    )

    contribuciones.count()

    resultados = {}

    consultas = [
        (1, consulta_1, contribuciones),
        (2, consulta_2, contribuciones),
        (3, consulta_3, contribuciones),
        (4, consulta_4, partidos),
        (5, consulta_5, partidos),
        (6, consulta_6, partidos),
        (7, consulta_7, contribuciones),
        (8, consulta_8, partidos),
    ]

    for numero, consulta, datos_consulta in consultas:
        resultado = consulta(
            datos_consulta
        )

        resultados[f"Q{numero}"] = canonizar(
            materializar(resultado)
        )

    contribuciones.unpersist(
        blocking=True
    )

    partidos.unpersist(
        blocking=True
    )

    return resultados


def main():
    conf = (
        SparkConf()
        .setAppName("Test-Particiones")
        .setMaster(
            os.getenv(
                "SPARK_MASTER",
                "local[4]"
            )
        )
    )

    sc = SparkContext(conf=conf)
    sc.setLogLevel("ERROR")

    try:
        resultados = {}

        for particiones in [1, 2, 4]:
            print(
                f"Probando {particiones} particion(es)..."
            )

            resultados[particiones] = ejecutar_consultas(
                sc,
                particiones
            )

        referencia = resultados[1]

        for particiones in [2, 4]:
            for numero in range(1, 9):
                consulta = f"Q{numero}"

                assert (
                    resultados[particiones][consulta]
                    == referencia[consulta]
                )

                print(
                    f"{consulta}: "
                    f"1 vs {particiones} particiones OK"
                )

        print()
        print(
            "Todas las consultas mantienen "
            "los mismos resultados con 1, 2 y 4 particiones."
        )

    finally:
        sc.stop()


if __name__ == "__main__":
    main()
