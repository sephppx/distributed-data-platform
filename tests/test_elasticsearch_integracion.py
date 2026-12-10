import elasticsearch_export
from test_elasticsearch_export import crear_resultados


def contar_documentos(cliente):
    conteos = {}

    for consulta, indice in elasticsearch_export.INDICES.items():
        conteos[consulta] = cliente.count(index=indice)["count"]

    return conteos


def main():
    cliente = elasticsearch_export.crear_cliente(
        "http://elasticsearch:9200"
    )

    indices_originales = dict(elasticsearch_export.INDICES)

    indices_test = {
        consulta: f"test-{indice}"
        for consulta, indice in indices_originales.items()
    }

    elasticsearch_export.INDICES.clear()
    elasticsearch_export.INDICES.update(indices_test)

    resultados = crear_resultados()

    try:
        for indice in indices_test.values():
            if cliente.indices.exists(index=indice):
                cliente.indices.delete(index=indice)

        primera = elasticsearch_export.indexar_resultados(
            resultados,
            cliente=cliente,
        )

        conteos_1 = contar_documentos(cliente)

        cliente.index(
            index=elasticsearch_export.INDICES["q7"],
            id="q7:fantasma",
            document={
                "equipo": "Equipo Fantasma",
                "goles": 999,
            },
            refresh=True,
        )

        assert (
            cliente.count(
                index=elasticsearch_export.INDICES["q7"]
            )["count"]
            == 2
        )

        segunda = elasticsearch_export.indexar_resultados(
            resultados,
            cliente=cliente,
        )

        conteos_2 = contar_documentos(cliente)

        esperados = {
            "q1": 1,
            "q2": 1,
            "q3": 1,
            "q4": 3,
            "q5": 1,
            "q6": 1,
            "q7": 1,
            "q8": 1,
        }

        assert conteos_1 == esperados
        assert conteos_2 == esperados
        assert primera["fallidos"] == 0
        assert segunda["fallidos"] == 0

        print("Primera carga:", primera)
        print("Conteos primera ejecución:", conteos_1)
        print("Conteos segunda ejecución:", conteos_2)
        print("Reejecución sin duplicados: OK")
        print("Índices productivos no modificados: OK")
        print("Integración Elasticsearch: OK")

    finally:
        for indice in indices_test.values():
            if cliente.indices.exists(index=indice):
                cliente.indices.delete(index=indice)

        elasticsearch_export.INDICES.clear()
        elasticsearch_export.INDICES.update(indices_originales)


if __name__ == "__main__":
    main()
