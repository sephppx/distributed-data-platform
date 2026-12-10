import os

from pyspark import SparkConf, SparkContext

from main import (
    limpiar_rdd,
    crear_rdd_contribuciones,
    consulta_1,
    consulta_2,
    consulta_4,
    consulta_5,
)

from test_consultas import crear_datos


def verificar_invariantes(sc, particiones):
    datos = crear_datos()

    rdd = sc.parallelize(datos, 1)

    if particiones > 1:
        rdd = rdd.repartition(particiones)

    partidos, conteos = limpiar_rdd(rdd)

    contribuciones = crear_rdd_contribuciones(partidos)

    try:
        total_partidos = partidos.count()

        assert conteos["entrada"] == 10
        assert total_partidos == 9

        q1 = consulta_1(contribuciones).collect()
        q2 = consulta_2(contribuciones).collect()
        q4 = dict(consulta_4(partidos).collect())
        q5 = consulta_5(partidos)

        total_pj = sum(
            valor["pj"] for _, valor in q1
        )

        total_victorias = sum(
            valor["victorias"] for _, valor in q1
        )

        total_derrotas = sum(
            valor["derrotas"] for _, valor in q1
        )

        total_empates_equipo = sum(
            valor["empates"] for _, valor in q1
        )

        total_gf = sum(
            valor["gf"] for _, valor in q2
        )

        total_gc = sum(
            valor["gc"] for _, valor in q2
        )

        total_resultados = sum(q4.values())

        assert total_pj == 2 * total_partidos
        assert total_victorias == total_derrotas
        assert total_gf == total_gc
        assert total_resultados == total_partidos
        assert total_empates_equipo == 2 * q4["empate"]

        assert total_gf == q5["goles_totales"]
        assert q5["partidos"] == total_partidos

        print(f"Particiones: {particiones}")
        print(f"Partidos válidos: {total_partidos}")
        print(f"PJ acumulados: {total_pj}")
        print(f"Victorias y derrotas: {total_victorias}")
        print(f"Empates por equipo: {total_empates_equipo}")
        print(f"GF y GC: {total_gf}")
        print(f"Resultados contabilizados: {total_resultados}")
        print("Invariantes: OK\n")

    finally:
        contribuciones.unpersist(blocking=True)
        partidos.unpersist(blocking=True)


def main():
    conf = (
        SparkConf()
        .setAppName("Test-Invariantes")
        .setMaster(os.getenv("SPARK_MASTER", "local[4]"))
    )

    sc = SparkContext(conf=conf)
    sc.setLogLevel("ERROR")

    try:
        for particiones in (1, 2, 4):
            verificar_invariantes(sc, particiones)

        print("Todas las pruebas de invariantes fueron exitosas.")

    finally:
        sc.stop()


if __name__ == "__main__":
    main()