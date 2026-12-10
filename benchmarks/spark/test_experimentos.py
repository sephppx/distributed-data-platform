import csv
import os
import tempfile

from pyspark import SparkConf, SparkContext

import experimentos
from test_consultas import crear_datos


def main():
    conf = (
        SparkConf()
        .setAppName("Test-Experimentos")
        .setMaster(
            os.getenv(
                "SPARK_MASTER",
                "local[4]"
            )
        )
    )

    sc = SparkContext(conf=conf)
    sc.setLogLevel("ERROR")

    cargador_original = experimentos.cargar_desde_mongo
    n_original = experimentos.N

    experimentos.cargar_desde_mongo = lambda cantidad=None: crear_datos()
    experimentos.N = 9

    try:
        resultados = experimentos.ejecutar_configuracion(
            sc,
            "TEST",
            9,
            2
        )

        assert len(resultados) == 40

        consultas = {
            resultado["consulta"]
            for resultado in resultados
        }

        repeticiones = {
            resultado["rep"]
            for resultado in resultados
        }

        assert consultas == {
            "Q1",
            "Q2",
            "Q3",
            "Q4",
            "Q5",
            "Q6",
            "Q7",
            "Q8",
        }

        assert repeticiones == {
            1,
            2,
            3,
            4,
            5,
        }

        assert all(
            resultado["escenario"] == "TEST"
            for resultado in resultados
        )

        assert all(
            isinstance(resultado["ms"], float)
            and resultado["ms"] >= 0
            for resultado in resultados
        )

        with tempfile.TemporaryDirectory() as directorio:
            archivo = os.path.join(
                directorio,
                "resultados.csv"
            )

            experimento_original = experimentos.OUTPUT_DIR
            archivo_original = experimentos.OUTPUT_FILE

            experimentos.OUTPUT_DIR = directorio
            experimentos.OUTPUT_FILE = archivo

            try:
                experimentos.guardar_resultados(
                    resultados
                )

                with open(
                    archivo,
                    "r",
                    encoding="utf-8",
                    newline=""
                ) as entrada:
                    filas = list(
                        csv.DictReader(entrada)
                    )

                assert len(filas) == 40

                assert set(filas[0].keys()) == {
                    "escenario",
                    "consulta",
                    "rep",
                    "ms",
                }

            finally:
                experimentos.OUTPUT_DIR = experimento_original
                experimentos.OUTPUT_FILE = archivo_original

        print("Mediciones generadas:", len(resultados))
        print("Consultas:", len(consultas))
        print("Repeticiones:", len(repeticiones))
        print("Formato CSV: OK")
        print("Prueba de experimentos: OK")

    finally:
        experimentos.cargar_desde_mongo = cargador_original
        experimentos.N = n_original
        sc.stop()


if __name__ == "__main__":
    main()