import os

from elasticsearch import Elasticsearch
from pymongo import MongoClient

from elasticsearch_export import INDICES, preparar_documentos


MONGO_URI = os.getenv("MONGO_URI", "mongodb://mongo:27017")
MONGO_DB = os.getenv("MONGO_DB", "distributed_data_platform")
MONGO_RESULTS_COLLECTION = os.getenv(
    "MONGO_RESULTS_COLLECTION",
    "resultados",
)

ELASTICSEARCH_URL = os.getenv(
    "ELASTICSEARCH_URL",
    "http://elasticsearch:9200",
)


def cargar_resultados_mongo():
    cliente = MongoClient(MONGO_URI)

    try:
        coleccion = cliente[MONGO_DB][MONGO_RESULTS_COLLECTION]
        resultados = {}

        for consulta in INDICES:
            documento = coleccion.find_one({"_id": consulta})

            assert documento is not None, (
                f"No existe {consulta} en MongoDB"
            )

            resultados[consulta] = documento["filas"]

        return resultados

    finally:
        cliente.close()


def cargar_documentos_elasticsearch(cliente, indice):
    respuesta = cliente.search(
        index=indice,
        query={"match_all": {}},
        size=10000,
    )

    return {
        hit["_id"]: hit["_source"]
        for hit in respuesta["hits"]["hits"]
    }


def main():
    resultados_mongo = cargar_resultados_mongo()

    esperados = preparar_documentos(
        resultados_mongo
    )

    cliente_es = Elasticsearch(
        ELASTICSEARCH_URL,
        request_timeout=30,
    )

    assert cliente_es.ping(), (
        "No fue posible conectar con Elasticsearch"
    )

    total_esperado = 0
    total_elasticsearch = 0

    for consulta, indice in INDICES.items():
        documentos_esperados = {
            documento["_id"]: documento["_source"]
            for documento in esperados[consulta]
        }

        documentos_es = cargar_documentos_elasticsearch(
            cliente_es,
            indice,
        )

        assert documentos_esperados == documentos_es, (
            f"Inconsistencia detectada en {consulta}"
        )

        cantidad = len(documentos_es)

        total_esperado += len(documentos_esperados)
        total_elasticsearch += cantidad

        print(
            f"{consulta}: {cantidad} documentos, "
            "MongoDB = Elasticsearch"
        )

    assert total_esperado == total_elasticsearch

    print()
    print(
        f"Total validado: {total_elasticsearch} documentos"
    )
    print("Consistencia MongoDB/Elasticsearch: OK")


if __name__ == "__main__":
    main()
