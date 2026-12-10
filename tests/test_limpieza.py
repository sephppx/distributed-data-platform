import os

from pyspark import SparkConf, SparkContext

from main import limpiar_rdd


def crear_datos_limpieza():
    datos = [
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
            "_id": "1",
            "fecha": "2026-04-01",
            "temporada": 2026,
            "equipo_local": "Equipo A",
            "equipo_visita": "Equipo D",
            "goles_local": 4,
            "goles_visita": 0,
            "estado_etapa": "3",
        },
        {
            "_id": "102",
            "fecha": "2026-01-15",
            "temporada": 2026,
            "equipo_local": "Equipo C",
            "equipo_visita": "Equipo D",
            "goles_local": 2,
            "goles_visita": 1,
            "estado_etapa": "3",
        },
        {
            "_id": "7",
            "fecha": "2026-04-10",
            "temporada": 2026,
            "equipo_local": "Equipo A",
            "equipo_visita": "Equipo B",
            "goles_local": 1,
            "goles_visita": 0,
            "estado_etapa": "3",
            "competicion": "Liga de Primera",
            "ronda": "Semifinales",
        },
        {
            "_id": "ADJ54",
            "fecha": "2026-04-20",
            "temporada": 2026,
            "equipo_local": "Equipo C",
            "equipo_visita": "Equipo A",
            "goles_local": 2,
            "goles_visita": 1,
            "estado_etapa": "3",
            "estado_detalle": "54",
        },
        {
            "_id": "8",
            "fecha": "2026-04-25",
            "temporada": 2026,
            "equipo_local": "Equipo D",
            "equipo_visita": "Equipo A",
            "goles_local": -1,
            "goles_visita": 2,
            "estado_etapa": "3",
        },
        {
            "_id": "9",
            "fecha": "2026-04-30",
            "temporada": 2026,
            "equipo_local": None,
            "equipo_visita": "Equipo B",
            "goles_local": 1,
            "goles_visita": 0,
            "estado_etapa": "3",
        },
    ]

    return datos


def main():
    conf = (
        SparkConf()
        .setAppName("Test-Limpieza")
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
        datos = crear_datos_limpieza()

        rdd = sc.parallelize(
            datos,
            2
        )

        partidos, conteos = limpiar_rdd(rdd)

        assert conteos["entrada"] == 12
        assert conteos["con_datos"] == 11
        assert conteos["validos"] == 10
        assert conteos["normalizados"] == 10
        assert conteos["sin_duplicados_id"] == 9
        assert conteos["sin_duplicados_fecha_equipos"] == 8
        assert conteos["sin_liguilla"] == 7
        assert conteos["sin_codigo_54"] == 6
        assert conteos["final"] == 6

        resultados = partidos.collect()

        ids = [
            str(partido["_id"])
            for partido in resultados
        ]

        assert len(ids) == len(set(ids))
        assert "ADJ54" not in ids

        for partido in resultados:
            assert partido["equipo_local"] != partido["equipo_visita"]
            assert partido["goles_local"] >= 0
            assert partido["goles_visita"] >= 0
            assert partido["estado_etapa"] == "3"

        print("Entrada:", conteos["entrada"])
        print("Con datos:", conteos["con_datos"])
        print("Válidos:", conteos["validos"])
        print("Normalizados:", conteos["normalizados"])
        print("Sin duplicados por _id:", conteos["sin_duplicados_id"])
        print(
            "Sin duplicados por fecha + equipos:",
            conteos["sin_duplicados_fecha_equipos"]
        )
        print("Sin liguilla:", conteos["sin_liguilla"])
        print("Sin código 54:", conteos["sin_codigo_54"])
        print("Final:", conteos["final"])
        print("Prueba de limpieza: OK")

    finally:
        partidos.unpersist(blocking=True)
        sc.stop()


if __name__ == "__main__":
    main()