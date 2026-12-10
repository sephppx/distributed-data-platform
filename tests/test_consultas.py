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


def crear_datos():
    return [
        {
            "_id": "1",
            "fecha": "2026-01-10",
            "temporada": 2026,
            "equipo_local": "Equipo A",
            "equipo_visita": "Equipo B",
            "goles_local": 2,
            "goles_visita": 1,
            "estado_etapa": "3",
        },
        {
            "_id": "2",
            "fecha": "2026-01-15",
            "temporada": 2026,
            "equipo_local": "Equipo C",
            "equipo_visita": "Equipo D",
            "goles_local": 0,
            "goles_visita": 0,
            "estado_etapa": "3",
        },
        {
            "_id": "3",
            "fecha": "2026-02-05",
            "temporada": 2026,
            "equipo_local": "Equipo A",
            "equipo_visita": "Equipo C",
            "goles_local": 5,
            "goles_visita": 2,
            "estado_etapa": "3",
        },
        {
            "_id": "4",
            "fecha": "2026-02-20",
            "temporada": 2026,
            "equipo_local": "Equipo B",
            "equipo_visita": "Equipo D",
            "goles_local": 1,
            "goles_visita": 3,
            "estado_etapa": "3",
        },
        {
            "_id": "5",
            "fecha": "2026-03-01",
            "temporada": 2026,
            "equipo_local": "Equipo A",
            "equipo_visita": "Equipo D",
            "goles_local": 1,
            "goles_visita": 1,
            "estado_etapa": "3",
        },
        {
            "_id": "6",
            "fecha": "2026-03-10",
            "temporada": 2026,
            "equipo_local": "Equipo B",
            "equipo_visita": "Equipo C",
            "goles_local": 4,
            "goles_visita": 0,
            "estado_etapa": "3",
        },
        {
            "_id": "7",
            "fecha": "2025-04-01",
            "temporada": 2025,
            "equipo_local": "Equipo A",
            "equipo_visita": "Equipo C",
            "goles_local": 0,
            "goles_visita": 2,
            "estado_etapa": "3",
        },
        {
            "_id": "8",
            "fecha": "2025-04-10",
            "temporada": 2025,
            "equipo_local": "Equipo D",
            "equipo_visita": "Equipo B",
            "goles_local": 2,
            "goles_visita": 5,
            "estado_etapa": "3",
        },
        {
            "_id": "9",
            "fecha": "2025-05-01",
            "temporada": 2025,
            "equipo_local": "Equipo C",
            "equipo_visita": "Equipo A",
            "goles_local": 3,
            "goles_visita": 3,
            "estado_etapa": "3",
        },
        {
            "_id": "10",
            "fecha": "2026-05-10",
            "temporada": 2026,
            "equipo_local": "Equipo A",
            "equipo_visita": "Equipo B",
            "goles_local": 2,
            "goles_visita": 2,
            "estado_etapa": "2",
        },
    ]


def comparar_diccionarios(actual, esperado):
    assert actual.keys() == esperado.keys()

    for clave in esperado:
        assert actual[clave] == esperado[clave]


def main():
    conf = (
        SparkConf()
        .setAppName("Test-Consultas")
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
        datos = crear_datos()

        rdd = sc.parallelize(
            datos,
            2
        )

        partidos, conteos = limpiar_rdd(
            rdd
        )

        assert conteos["entrada"] == 10
        assert conteos["final"] == 9

        contribuciones = crear_rdd_contribuciones(
            partidos
        )

        contribuciones.count()

        q1 = dict(
            consulta_1(
                contribuciones
            ).collect()
        )

        q1_esperado = {
            ("equipo-a", 2026): {
                "pj": 3,
                "victorias": 2,
                "empates": 1,
                "derrotas": 0,
            },
            ("equipo-b", 2026): {
                "pj": 3,
                "victorias": 1,
                "empates": 0,
                "derrotas": 2,
            },
            ("equipo-c", 2026): {
                "pj": 3,
                "victorias": 0,
                "empates": 1,
                "derrotas": 2,
            },
            ("equipo-d", 2026): {
                "pj": 3,
                "victorias": 1,
                "empates": 2,
                "derrotas": 0,
            },
            ("equipo-a", 2025): {
                "pj": 2,
                "victorias": 0,
                "empates": 1,
                "derrotas": 1,
            },
            ("equipo-b", 2025): {
                "pj": 1,
                "victorias": 1,
                "empates": 0,
                "derrotas": 0,
            },
            ("equipo-c", 2025): {
                "pj": 2,
                "victorias": 1,
                "empates": 1,
                "derrotas": 0,
            },
            ("equipo-d", 2025): {
                "pj": 1,
                "victorias": 0,
                "empates": 0,
                "derrotas": 1,
            },
        }

        comparar_diccionarios(
            q1,
            q1_esperado
        )

        q2 = dict(
            consulta_2(
                contribuciones
            ).collect()
        )

        q2_esperado = {
            ("equipo-a", 2026): {
                "gf": 8,
                "gc": 4,
                "diferencia": 4,
            },
            ("equipo-b", 2026): {
                "gf": 6,
                "gc": 5,
                "diferencia": 1,
            },
            ("equipo-c", 2026): {
                "gf": 2,
                "gc": 9,
                "diferencia": -7,
            },
            ("equipo-d", 2026): {
                "gf": 4,
                "gc": 2,
                "diferencia": 2,
            },
            ("equipo-a", 2025): {
                "gf": 3,
                "gc": 5,
                "diferencia": -2,
            },
            ("equipo-b", 2025): {
                "gf": 5,
                "gc": 2,
                "diferencia": 3,
            },
            ("equipo-c", 2025): {
                "gf": 5,
                "gc": 3,
                "diferencia": 2,
            },
            ("equipo-d", 2025): {
                "gf": 2,
                "gc": 5,
                "diferencia": -3,
            },
        }

        comparar_diccionarios(
            q2,
            q2_esperado
        )

        q3 = dict(
            consulta_3(
                contribuciones
            ).collect()
        )

        q3_esperado = {
            ("equipo-a", 2026): {
                "puntos": 7,
                "porcentaje_victorias": 200 / 3,
                "puntos_por_partido": 7 / 3,
            },
            ("equipo-b", 2026): {
                "puntos": 3,
                "porcentaje_victorias": 100 / 3,
                "puntos_por_partido": 1,
            },
            ("equipo-c", 2026): {
                "puntos": 1,
                "porcentaje_victorias": 0,
                "puntos_por_partido": 1 / 3,
            },
            ("equipo-d", 2026): {
                "puntos": 5,
                "porcentaje_victorias": 100 / 3,
                "puntos_por_partido": 5 / 3,
            },
            ("equipo-a", 2025): {
                "puntos": 1,
                "porcentaje_victorias": 0,
                "puntos_por_partido": 0.5,
            },
            ("equipo-b", 2025): {
                "puntos": 3,
                "porcentaje_victorias": 100,
                "puntos_por_partido": 3,
            },
            ("equipo-c", 2025): {
                "puntos": 4,
                "porcentaje_victorias": 50,
                "puntos_por_partido": 2,
            },
            ("equipo-d", 2025): {
                "puntos": 0,
                "porcentaje_victorias": 0,
                "puntos_por_partido": 0,
            },
        }

        for clave in q3_esperado:
            assert q3[clave]["puntos"] == q3_esperado[clave]["puntos"]
            assert abs(
                q3[clave]["porcentaje_victorias"]
                - q3_esperado[clave]["porcentaje_victorias"]
            ) < 0.000001
            assert abs(
                q3[clave]["puntos_por_partido"]
                - q3_esperado[clave]["puntos_por_partido"]
            ) < 0.000001

        q4 = dict(
            consulta_4(
                partidos
            ).collect()
        )

        q4_esperado = {
            "ganado_local": 3,
            "ganado_visita": 3,
            "empate": 3,
        }

        assert q4 == q4_esperado

        q5 = consulta_5(
            partidos
        )

        assert q5["goles_totales"] == 35
        assert q5["partidos"] == 9
        assert abs(
            q5["promedio_goles"] - (35 / 9)
        ) < 0.000001

        q6 = dict(
            consulta_6(
                partidos
            ).collect()
        )

        q6_esperado = {
            (2026, "2026-01"): 2,
            (2026, "2026-02"): 2,
            (2026, "2026-03"): 2,
            (2025, "2025-04"): 2,
            (2025, "2025-05"): 1,
        }

        assert q6 == q6_esperado

        q7 = dict(
            consulta_7(
                contribuciones
            )
        )

        q7_esperado = {
            "equipo-a": 11,
            "equipo-b": 11,
            "equipo-c": 7,
            "equipo-d": 6,
        }

        assert q7 == q7_esperado

        q8 = consulta_8(
            partidos
        )

        q8_esperado = {
            "1": 3,
            "2": 0,
            "3": 7,
            "4": 4,
            "5": 2,
            "6": 4,
            "7": 2,
            "8": 7,
            "9": 6,
        }

        q8_actual = {
            item[1]["id"]: item[1]["goles_totales"]
            for item in q8
        }

        assert q8_actual == q8_esperado

        print("Q1: OK")
        print("Q2: OK")
        print("Q3: OK")
        print("Q4: OK")
        print("Q5: OK")
        print("Q6: OK")
        print("Q7: OK")
        print("Q8: OK")
        print("Limpieza: OK")
        print("Todas las pruebas fueron exitosas.")

    finally:
        sc.stop()


if __name__ == "__main__":
    main()