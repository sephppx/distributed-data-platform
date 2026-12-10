import json
import os
import time
from pathlib import Path


INDICES = {
    "q1": "team-records",
    "q2": "team-goals",
    "q3": "team-performance",
    "q4": "match-outcomes",
    "q5": "global-goal-stats",
    "q6": "matches-by-month",
    "q7": "top-scoring-teams",
    "q8": "highest-scoring-matches",
}


def _id_documento(consulta, *partes):
    valores = [consulta]
    valores.extend(str(parte).strip() for parte in partes)
    return ":".join(valores)


def preparar_documentos(resultados):
    documentos = {consulta: [] for consulta in INDICES}

    for fila in resultados.get("q1", []):
        fuente = {
            "equipo": fila["equipo"],
            "temporada": fila["temporada"],
            "pj": fila["pj"],
            "victorias": fila["victorias"],
            "empates": fila["empates"],
            "derrotas": fila["derrotas"],
        }
        documentos["q1"].append({
            "_id": _id_documento("q1", fila["temporada"], fila["equipo"]),
            "_source": fuente,
        })

    for fila in resultados.get("q2", []):
        fuente = {
            "equipo": fila["equipo"],
            "temporada": fila["temporada"],
            "gf": fila["gf"],
            "gc": fila["gc"],
            "diferencia": fila["diferencia"],
        }
        documentos["q2"].append({
            "_id": _id_documento("q2", fila["temporada"], fila["equipo"]),
            "_source": fuente,
        })

    for fila in resultados.get("q3", []):
        fuente = {
            "equipo": fila["equipo"],
            "temporada": fila["temporada"],
            "puntos": fila["puntos"],
            "porcentaje_victorias": fila["porcentaje_victorias"],
            "puntos_por_partido": fila["puntos_por_partido"],
        }
        documentos["q3"].append({
            "_id": _id_documento("q3", fila["temporada"], fila["equipo"]),
            "_source": fuente,
        })

    q4 = resultados.get("q4", {})
    for resultado in ("ganado_local", "ganado_visita", "empate"):
        if resultado in q4:
            documentos["q4"].append({
                "_id": _id_documento("q4", resultado),
                "_source": {
                    "resultado": resultado,
                    "partidos": q4[resultado],
                },
            })

    q5 = resultados.get("q5", {})
    if q5:
        documentos["q5"].append({
            "_id": "q5:global",
            "_source": {
                "goles_totales": q5["goles_totales"],
                "partidos": q5["partidos"],
                "promedio_goles": q5["promedio_goles"],
            },
        })

    for fila in resultados.get("q6", []):
        fuente = {
            "temporada": fila["temporada"],
            "mes": fila["mes"],
            "partidos": fila["partidos"],
        }
        documentos["q6"].append({
            "_id": _id_documento("q6", fila["temporada"], fila["mes"]),
            "_source": fuente,
        })

    for fila in resultados.get("q7", []):
        fuente = {
            "equipo": fila["equipo"],
            "goles": fila["goles"],
        }
        documentos["q7"].append({
            "_id": _id_documento("q7", fila["equipo"]),
            "_source": fuente,
        })

    for fila in resultados.get("q8", []):
        fuente = {
            "id": fila["id"],
            "fecha": fila["fecha"],
            "temporada": fila["temporada"],
            "equipo_local": fila["equipo_local"],
            "equipo_visita": fila["equipo_visita"],
            "goles_local": fila["goles_local"],
            "goles_visita": fila["goles_visita"],
            "goles_totales": fila["goles_totales"],
        }
        documentos["q8"].append({
            "_id": _id_documento("q8", fila["id"]),
            "_source": fuente,
        })

    return documentos


def _directorio_mappings(mappings_dir=None):
    if mappings_dir:
        return Path(mappings_dir)

    desde_entorno = os.getenv("ES_MAPPINGS_DIR")
    if desde_entorno:
        return Path(desde_entorno)

    root = Path(__file__).resolve().parent.parent.parent
    return root / "elasticsearch" / "mappings"


def cargar_mapping(consulta, mappings_dir=None):
    ruta = _directorio_mappings(mappings_dir) / f"{consulta}.json"

    if not ruta.exists():
        raise FileNotFoundError(f"No existe el mapping para {consulta}: {ruta}")

    with ruta.open("r", encoding="utf-8") as archivo:
        return json.load(archivo)


def crear_cliente(url=None):
    from elasticsearch import Elasticsearch

    elasticsearch_url = url or os.getenv(
        "ELASTICSEARCH_URL",
        "http://localhost:9202",
    )

    cliente = Elasticsearch(
        elasticsearch_url,
        request_timeout=30,
    )

    if not cliente.ping():
        raise ConnectionError(
            f"No fue posible conectar con Elasticsearch en {elasticsearch_url}"
        )

    return cliente


def asegurar_indices(cliente, mappings_dir=None):
    for consulta, indice in INDICES.items():
        if cliente.indices.exists(index=indice):
            continue

        mapping = cargar_mapping(consulta, mappings_dir)

        cliente.indices.create(
            index=indice,
            mappings=mapping["mappings"],
            settings=mapping.get("settings", {}),
        )


def limpiar_indices(cliente):
    for indice in INDICES.values():
        cliente.delete_by_query(
            index=indice,
            query={"match_all": {}},
            conflicts="proceed",
            refresh=True,
        )


def construir_acciones(resultados):
    documentos = preparar_documentos(resultados)
    acciones = []

    for consulta, filas in documentos.items():
        indice = INDICES[consulta]

        for fila in filas:
            acciones.append({
                "_op_type": "index",
                "_index": indice,
                "_id": fila["_id"],
                "_source": fila["_source"],
            })

    return acciones


def indexar_resultados(
    resultados,
    cliente=None,
    mappings_dir=None,
):
    from elasticsearch import helpers

    cliente = cliente or crear_cliente()

    asegurar_indices(cliente, mappings_dir)
    limpiar_indices(cliente)

    documentos = preparar_documentos(resultados)
    acciones = construir_acciones(resultados)

    inicio = time.perf_counter()

    exitosos = 0
    fallidos = 0

    if acciones:
        exitosos, fallidos = helpers.bulk(
            cliente,
            acciones,
            stats_only=True,
            raise_on_error=True,
        )

        cliente.indices.refresh(
            index=",".join(INDICES.values())
        )

    tiempo_ms = round(
        (time.perf_counter() - inicio) * 1000,
        2,
    )

    return {
        "documentos": exitosos,
        "fallidos": fallidos,
        "tiempo_ms": tiempo_ms,
        "por_indice": {
            INDICES[consulta]: len(filas)
            for consulta, filas in documentos.items()
        },
    }
