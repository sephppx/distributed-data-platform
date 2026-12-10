from elasticsearch_export import (
    INDICES,
    construir_acciones,
    preparar_documentos,
)


def crear_resultados():
    return {
        "q1": [{
            "equipo": "Colo-Colo",
            "temporada": 2026,
            "pj": 10,
            "victorias": 6,
            "empates": 2,
            "derrotas": 2,
        }],
        "q2": [{
            "equipo": "Colo-Colo",
            "temporada": 2026,
            "gf": 20,
            "gc": 10,
            "diferencia": 10,
        }],
        "q3": [{
            "equipo": "Colo-Colo",
            "temporada": 2026,
            "puntos": 20,
            "porcentaje_victorias": 60.0,
            "puntos_por_partido": 2.0,
        }],
        "q4": {
            "ganado_local": 4,
            "ganado_visita": 3,
            "empate": 3,
        },
        "q5": {
            "goles_totales": 30,
            "partidos": 10,
            "promedio_goles": 3.0,
        },
        "q6": [{
            "temporada": 2026,
            "mes": "2026-05",
            "partidos": 4,
        }],
        "q7": [{
            "equipo": "Colo-Colo",
            "goles": 20,
        }],
        "q8": [{
            "id": "partido-001",
            "fecha": "2026-05-10",
            "temporada": 2026,
            "equipo_local": "Colo-Colo",
            "equipo_visita": "Universidad de Chile",
            "goles_local": 3,
            "goles_visita": 2,
            "goles_totales": 5,
        }],
    }


def main():
    resultados = crear_resultados()

    documentos_1 = preparar_documentos(resultados)
    documentos_2 = preparar_documentos(resultados)

    assert set(documentos_1.keys()) == set(INDICES.keys())
    assert documentos_1 == documentos_2

    assert len(documentos_1["q1"]) == 1
    assert len(documentos_1["q2"]) == 1
    assert len(documentos_1["q3"]) == 1
    assert len(documentos_1["q4"]) == 3
    assert len(documentos_1["q5"]) == 1
    assert len(documentos_1["q6"]) == 1
    assert len(documentos_1["q7"]) == 1
    assert len(documentos_1["q8"]) == 1

    assert documentos_1["q1"][0]["_id"] == "q1:2026:Colo-Colo"
    assert documentos_1["q4"][0]["_id"] == "q4:ganado_local"
    assert documentos_1["q5"][0]["_id"] == "q5:global"
    assert documentos_1["q6"][0]["_id"] == "q6:2026:2026-05"
    assert documentos_1["q8"][0]["_id"] == "q8:partido-001"

    acciones = construir_acciones(resultados)

    assert len(acciones) == 10
    assert len({accion["_id"] for accion in acciones}) == 10

    indices_usados = {
        accion["_index"]
        for accion in acciones
    }

    assert indices_usados == set(INDICES.values())

    print("Q1-Q8: OK")
    print("IDs determinísticos: OK")
    print("Sin IDs duplicados: OK")
    print("Acciones Bulk: 10")
    print("Test Elasticsearch export: OK")


if __name__ == "__main__":
    main()
