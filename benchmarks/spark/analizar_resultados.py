import csv
import os
import statistics

import matplotlib.pyplot as plt


BASE_DIR = os.path.dirname(
    os.path.abspath(__file__)
)

RESULTADOS_DIR = os.path.abspath(os.getenv(
    "SPARK_BENCHMARK_DIR",
    os.path.join(BASE_DIR, "..", "..", "runtime", "spark")
))

INPUT_FILE = os.path.join(
    RESULTADOS_DIR,
    "resultados_experimentos.csv"
)

SUMMARY_FILE = os.path.join(
    RESULTADOS_DIR,
    "resumen_experimentos.csv"
)

GRAFICOS_DIR = os.path.join(
    RESULTADOS_DIR,
    "plots"
)


def cargar_resultados():
    with open(
        INPUT_FILE,
        "r",
        encoding="utf-8",
        newline=""
    ) as archivo:
        return list(
            csv.DictReader(archivo)
        )


def preparar_datos(filas):
    for fila in filas:
        fila["rep"] = int(fila["rep"])
        fila["ms"] = float(fila["ms"])

    return filas


def validar_resultados(filas):
    escenarios_esperados = {
        "N_1_particion",
        "N_2_particiones",
        "N_4_particiones",
        "N_2",
        "N_4",
    }

    escenarios = {
        fila["escenario"]
        for fila in filas
    }

    faltantes = (
        escenarios_esperados - escenarios
    )

    if faltantes:
        raise RuntimeError(
            f"Faltan escenarios: "
            f"{sorted(faltantes)}"
        )

    consultas_esperadas = {
        f"Q{i}"
        for i in range(1, 9)
    }

    for escenario in escenarios_esperados:
        datos_escenario = [
            fila
            for fila in filas
            if fila["escenario"] == escenario
        ]

        if len(datos_escenario) != 40:
            raise RuntimeError(
                f"{escenario} tiene "
                f"{len(datos_escenario)} mediciones, "
                f"se esperaban 40"
            )

        consultas = {
            fila["consulta"]
            for fila in datos_escenario
        }

        if consultas != consultas_esperadas:
            raise RuntimeError(
                f"{escenario} no contiene "
                f"exactamente Q1-Q8"
            )

        for consulta in consultas_esperadas:
            repeticiones = [
                fila
                for fila in datos_escenario
                if fila["consulta"] == consulta
            ]

            if len(repeticiones) != 5:
                raise RuntimeError(
                    f"{escenario} {consulta} tiene "
                    f"{len(repeticiones)} repeticiones"
                )

            numeros_rep = {
                fila["rep"]
                for fila in repeticiones
            }

            if numeros_rep != {
                1,
                2,
                3,
                4,
                5
            }:
                raise RuntimeError(
                    f"{escenario} {consulta} "
                    f"no contiene las repeticiones 1-5"
                )


def agrupar(filas):
    grupos = {}

    for fila in filas:
        clave = (
            fila["escenario"],
            fila["consulta"]
        )

        grupos.setdefault(
            clave,
            []
        ).append(
            fila["ms"]
        )

    return grupos


def generar_resumen(filas):
    grupos = agrupar(filas)

    resumen = []

    for (
        escenario,
        consulta
    ), tiempos in sorted(grupos.items()):
        promedio = statistics.mean(
            tiempos
        )

        desviacion = (
            statistics.stdev(tiempos)
            if len(tiempos) > 1
            else 0
        )

        resumen.append({
            "escenario": escenario,
            "consulta": consulta,
            "repeticiones": len(tiempos),
            "promedio_ms": round(
                promedio,
                6
            ),
            "desviacion_ms": round(
                desviacion,
                6
            ),
            "min_ms": round(
                min(tiempos),
                6
            ),
            "max_ms": round(
                max(tiempos),
                6
            ),
        })

    return resumen


def guardar_resumen(resumen):
    os.makedirs(
        RESULTADOS_DIR,
        exist_ok=True
    )

    campos = [
        "escenario",
        "consulta",
        "repeticiones",
        "promedio_ms",
        "desviacion_ms",
        "min_ms",
        "max_ms",
    ]

    with open(
        SUMMARY_FILE,
        "w",
        encoding="utf-8",
        newline=""
    ) as archivo:
        writer = csv.DictWriter(
            archivo,
            fieldnames=campos
        )

        writer.writeheader()
        writer.writerows(
            resumen
        )


def obtener_escenarios(resumen):
    return sorted({
        fila["escenario"]
        for fila in resumen
    })


def obtener_consultas(resumen):
    return [
        f"Q{i}"
        for i in range(1, 9)
        if any(
            fila["consulta"] == f"Q{i}"
            for fila in resumen
        )
    ]


def buscar_fila(
    resumen,
    escenario,
    consulta
):
    return next(
        (
            fila
            for fila in resumen
            if (
                fila["escenario"] == escenario
                and fila["consulta"] == consulta
            )
        ),
        None
    )


def generar_grafico_promedios(
    resumen,
    escenarios,
    consultas
):
    plt.figure(figsize=(12, 7))

    for escenario in escenarios:
        valores = []

        for consulta in consultas:
            fila = buscar_fila(
                resumen,
                escenario,
                consulta
            )

            valores.append(
                fila["promedio_ms"]
                if fila
                else None
            )

        plt.plot(
            consultas,
            valores,
            marker="o",
            label={
                "N_1_particion": "Completo, 1 partición",
                "N_2_particiones": "Completo, 2 particiones",
                "N_4_particiones": "Completo, 4 particiones",
                "N_2": "Mitad del volumen, 1 partición",
                "N_4": "Cuarto del volumen, 1 partición",
            }.get(escenario, escenario)
        )

    plt.xlabel("Consulta")
    plt.ylabel("Tiempo promedio (ms)")
    plt.title(
        "Tiempo promedio por consulta y escenario"
    )
    plt.legend()
    plt.grid(
        True,
        alpha=0.3
    )
    plt.tight_layout()

    plt.savefig(
        os.path.join(
            GRAFICOS_DIR,
            "promedios_por_consulta.png"
        ),
        dpi=200
    )

    plt.close()


def generar_grafico_particiones(
    resumen,
    consultas
):
    escenarios = [
        "N_1_particion",
        "N_2_particiones",
        "N_4_particiones",
    ]

    disponibles = [
        escenario
        for escenario in escenarios
        if any(
            fila["escenario"] == escenario
            for fila in resumen
        )
    ]

    if not disponibles:
        return

    plt.figure(figsize=(13, 7))

    for escenario in disponibles:
        valores = []

        for consulta in consultas:
            fila = buscar_fila(
                resumen,
                escenario,
                consulta
            )

            valores.append(
                fila["promedio_ms"]
                if fila
                else None
            )

        plt.plot(
            consultas,
            valores,
            marker="o",
            label={
                "N_1_particion": "Completo, 1 partición",
                "N_2_particiones": "Completo, 2 particiones",
                "N_4_particiones": "Completo, 4 particiones",
                "N_2": "Mitad del volumen, 1 partición",
                "N_4": "Cuarto del volumen, 1 partición",
            }.get(escenario, escenario)
        )

    plt.xlabel("Consulta")
    plt.ylabel("Tiempo promedio (ms)")
    plt.title(
        "Efecto del número de particiones"
    )
    plt.legend()
    plt.grid(
        True,
        alpha=0.3
    )
    plt.tight_layout()

    plt.savefig(
        os.path.join(
            GRAFICOS_DIR,
            "efecto_particiones.png"
        ),
        dpi=200
    )

    plt.close()


def generar_grafico_volumen(
    resumen,
    consultas
):
    escenarios = [
        "N_4",
        "N_2",
        "N_1_particion",
    ]

    disponibles = [
        escenario
        for escenario in escenarios
        if any(
            fila["escenario"] == escenario
            for fila in resumen
        )
    ]

    if not disponibles:
        return

    plt.figure(figsize=(13, 7))

    for escenario in disponibles:
        valores = []

        for consulta in consultas:
            fila = buscar_fila(
                resumen,
                escenario,
                consulta
            )

            valores.append(
                fila["promedio_ms"]
                if fila
                else None
            )

        plt.plot(
            consultas,
            valores,
            marker="o",
            label={
                "N_1_particion": "Completo, 1 partición",
                "N_2_particiones": "Completo, 2 particiones",
                "N_4_particiones": "Completo, 4 particiones",
                "N_2": "Mitad del volumen, 1 partición",
                "N_4": "Cuarto del volumen, 1 partición",
            }.get(escenario, escenario)
        )

    plt.xlabel("Consulta")
    plt.ylabel("Tiempo promedio (ms)")
    plt.title(
        "Efecto del volumen de datos"
    )
    plt.legend()
    plt.grid(
        True,
        alpha=0.3
    )
    plt.tight_layout()

    plt.savefig(
        os.path.join(
            GRAFICOS_DIR,
            "efecto_volumen.png"
        ),
        dpi=200
    )

    plt.close()


def generar_grafico_desviacion(
    resumen,
    escenarios,
    consultas
):
    plt.figure(figsize=(12, 7))

    for escenario in escenarios:
        valores = []

        for consulta in consultas:
            fila = buscar_fila(
                resumen,
                escenario,
                consulta
            )

            valores.append(
                fila["desviacion_ms"]
                if fila
                else None
            )

        plt.plot(
            consultas,
            valores,
            marker="o",
            label={
                "N_1_particion": "Completo, 1 partición",
                "N_2_particiones": "Completo, 2 particiones",
                "N_4_particiones": "Completo, 4 particiones",
                "N_2": "Mitad del volumen, 1 partición",
                "N_4": "Cuarto del volumen, 1 partición",
            }.get(escenario, escenario)
        )

    plt.xlabel("Consulta")
    plt.ylabel(
        "Desviación estándar (ms)"
    )
    plt.title(
        "Variabilidad del tiempo de ejecución"
    )
    plt.legend()
    plt.grid(
        True,
        alpha=0.3
    )
    plt.tight_layout()

    plt.savefig(
        os.path.join(
            GRAFICOS_DIR,
            "desviacion_por_consulta.png"
        ),
        dpi=200
    )

    plt.close()


def main():
    if not os.path.exists(INPUT_FILE):
        raise FileNotFoundError(
            f"No existe el archivo: {INPUT_FILE}"
        )

    os.makedirs(
        GRAFICOS_DIR,
        exist_ok=True
    )

    filas = cargar_resultados()
    filas = preparar_datos(
        filas
    )

    validar_resultados(
        filas
    )

    resumen = generar_resumen(
        filas
    )

    guardar_resumen(
        resumen
    )

    escenarios = obtener_escenarios(
        resumen
    )

    consultas = obtener_consultas(
        resumen
    )

    generar_grafico_promedios(
        resumen,
        escenarios,
        consultas
    )

    generar_grafico_particiones(
        resumen,
        consultas
    )

    generar_grafico_volumen(
        resumen,
        consultas
    )

    generar_grafico_desviacion(
        resumen,
        escenarios,
        consultas
    )

    print(
        f"Mediciones procesadas: "
        f"{len(filas)}"
    )

    print(
        f"Resumen generado: "
        f"{SUMMARY_FILE}"
    )

    print(
        f"Gráficos generados en: "
        f"{GRAFICOS_DIR}"
    )


if __name__ == "__main__":
    main()