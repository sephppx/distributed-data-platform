import json
import os
import re
import unicodedata
from datetime import datetime, timezone

from pyspark import SparkConf, SparkContext, StorageLevel
from elasticsearch_export import indexar_resultados
from pymongo import MongoClient


MONGO_URI = os.getenv("MONGO_URI", "mongodb://mongo:27017")
MONGO_DB = os.getenv("MONGO_DB", "distributed_data_platform")
MONGO_COLLECTION = os.getenv("MONGO_COLLECTION", "partidos")
MONGO_RESULTS_COLLECTION = os.getenv("MONGO_RESULTS_COLLECTION", "analytics_results")

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
LOCAL_DATA = os.path.join(BASE_DIR, "data", "partidos.json")


ALIASES = {
    "universidad de chile": "u-de-chile",
    "u de chile": "u-de-chile",
    "u. de chile": "u-de-chile",
    "universidad de catolica": "u-catolica",
    "universidad catolica": "u-catolica",
    "u catolica": "u-catolica",
    "u. catolica": "u-catolica",
    "union la calera": "u-la-calera",
    "u la calera": "u-la-calera",
    "u. la calera": "u-la-calera",
    "deportes concepcion": "dep-concepcion",
    "deportes concepcion": "dep-concepcion",
    "universidad de concepcion": "u-de-concepcion",
    "universidad de concepción": "u-de-concepcion",
    "ohiggins": "o-higgins",
    "o higgins": "o-higgins",
    "o'higgins": "o-higgins",
    "audax italiano": "a-italiano",
    "audax": "a-italiano",
    "nublense": "nublense",
    "ñublense": "nublense",
    "colo colo": "colo-colo",
    "colo-colo": "colo-colo",
}


def normalizar_nombre(nombre):
    if nombre is None:
        return None

    nombre = str(nombre).strip().lower()

    nombre = unicodedata.normalize(
        "NFKD",
        nombre
    ).encode(
        "ascii",
        "ignore"
    ).decode(
        "ascii"
    )

    nombre = re.sub(r"\s+", " ", nombre)

    if nombre in ALIASES:
        return ALIASES[nombre]

    return nombre.replace(" ", "-")


def convertir_entero(valor):
    if valor is None:
        return None

    try:
        return int(valor)
    except (TypeError, ValueError):
        return None


def partido_valido(partido):
    local = partido.get("equipo_local")
    visita = partido.get("equipo_visita")
    goles_local = convertir_entero(partido.get("goles_local"))
    goles_visita = convertir_entero(partido.get("goles_visita"))
    estado = str(partido.get("estado_etapa", "")).strip()

    if not local or not visita:
        return False

    if goles_local is None or goles_visita is None:
        return False

    if goles_local < 0 or goles_visita < 0:
        return False

    if normalizar_nombre(local) == normalizar_nombre(visita):
        return False

    if estado != "3":
        return False

    return True


# En el feed de Soccerway la liguilla no aparece con ese nombre: sus partidos
# vienen con estas rondas, mientras que la fase regular usa "Jornada N".
RONDAS_LIGUILLA = {
    "cuartos de final",
    "semifinales",
    "final",
}


def es_liguilla(partido):
    valores = [
        str(partido.get("competicion", "")),
        str(partido.get("ronda", "")),
    ]

    texto = " ".join(valores).lower()

    texto = unicodedata.normalize(
        "NFKD",
        texto
    ).encode(
        "ascii",
        "ignore"
    ).decode(
        "ascii"
    )

    ronda = str(partido.get("ronda", "")).strip().lower()

    return "liguilla" in texto or ronda in RONDAS_LIGUILLA


def limpiar_partido(partido):
    partido = dict(partido)

    partido["equipo_local"] = normalizar_nombre(
        partido.get("equipo_local")
    )

    partido["equipo_visita"] = normalizar_nombre(
        partido.get("equipo_visita")
    )

    partido["goles_local"] = convertir_entero(
        partido.get("goles_local")
    )

    partido["goles_visita"] = convertir_entero(
        partido.get("goles_visita")
    )

    temporada = convertir_entero(
        partido.get("temporada")
    )

    if temporada is not None:
        partido["temporada"] = temporada

    return partido


def cargar_json(path):
    with open(path, "r", encoding="utf-8") as archivo:
        contenido = json.load(archivo)

    if isinstance(contenido, list):
        return contenido

    if isinstance(contenido, dict):
        for clave in ["partidos", "matches", "data", "results"]:
            if isinstance(contenido.get(clave), list):
                return contenido[clave]

    raise ValueError("El archivo JSON no contiene una lista de partidos")


def cargar_desde_mongo():
    cliente = MongoClient(MONGO_URI)

    db = cliente[MONGO_DB]
    coleccion = db[MONGO_COLLECTION]

    documentos = list(
        coleccion.find({})
    )

    cliente.close()

    return documentos


def usa_mongo():
    return os.getenv(
        "USE_MONGO",
        "false"
    ).lower() == "true"


def cargar_documentos():
    if usa_mongo():
        return cargar_desde_mongo()

    if not os.path.exists(LOCAL_DATA):
        raise FileNotFoundError(
            f"No existe el archivo {LOCAL_DATA}"
        )

    return cargar_json(LOCAL_DATA)


def limpiar_rdd(rdd):
    total = rdd.count()

    con_datos = rdd.filter(
        lambda partido: (
            partido.get("equipo_local") is not None
            and partido.get("equipo_visita") is not None
            and partido.get("goles_local") is not None
            and partido.get("goles_visita") is not None
        )
    )

    con_datos_count = con_datos.count()

    datos_validos = con_datos.filter(
        partido_valido
    )

    datos_validos_count = datos_validos.count()

    normalizados = datos_validos.map(
        limpiar_partido
    ).persist(
        StorageLevel.MEMORY_ONLY
    )

    normalizados_count = normalizados.count()

    sin_duplicados_id = (
        normalizados
        .map(
            lambda partido: (
                str(partido.get("_id", "")),
                partido
            )
        )
        .reduceByKey(
            lambda primero, segundo: primero
        )
        .values()
        .persist(
            StorageLevel.MEMORY_ONLY
        )
    )

    sin_duplicados_id_count = sin_duplicados_id.count()

    normalizados.unpersist(
        blocking=True
    )

    sin_duplicados_fecha_equipos = (
        sin_duplicados_id
        .map(
            lambda partido: (
                (
                    str(partido.get("fecha", "")),
                    partido.get("equipo_local"),
                    partido.get("equipo_visita")
                ),
                partido
            )
        )
        .reduceByKey(
            lambda primero, segundo: primero
        )
        .values()
        .persist(
            StorageLevel.MEMORY_ONLY
        )
    )

    sin_duplicados_fecha_equipos_count = (
        sin_duplicados_fecha_equipos.count()
    )

    sin_duplicados_id.unpersist(
        blocking=True
    )

    sin_liguilla = sin_duplicados_fecha_equipos.filter(
        lambda partido: not es_liguilla(partido)
    )

    sin_liguilla_count = sin_liguilla.count()

    # El código 54 llega en estado_detalle (resultado adjudicado, no jugado).
    sin_codigo_54 = sin_liguilla.filter(
        lambda partido: str(partido.get("estado_detalle", "")).strip() != "54"
    )

    limpios = sin_codigo_54.persist(
        StorageLevel.MEMORY_ONLY
    )

    final = limpios.count()

    sin_duplicados_fecha_equipos.unpersist(
        blocking=True
    )

    conteos = {
        "entrada": total,
        "con_datos": con_datos_count,
        "validos": datos_validos_count,
        "normalizados": normalizados_count,
        "sin_duplicados_id": sin_duplicados_id_count,
        "sin_duplicados_fecha_equipos": sin_duplicados_fecha_equipos_count,
        "sin_liguilla": sin_liguilla_count,
        "sin_codigo_54": final,
        "final": final,
    }

    return limpios, conteos


def crear_contribuciones(partido):
    local = partido["equipo_local"]
    visita = partido["equipo_visita"]
    temporada = partido["temporada"]

    goles_local = partido["goles_local"]
    goles_visita = partido["goles_visita"]

    if goles_local > goles_visita:
        local_resultado = (1, 1, 0, 0, goles_local, goles_visita, 3)
        visita_resultado = (1, 0, 0, 1, goles_visita, goles_local, 0)

    elif goles_local < goles_visita:
        local_resultado = (1, 0, 0, 1, goles_local, goles_visita, 0)
        visita_resultado = (1, 1, 0, 0, goles_visita, goles_local, 3)

    else:
        local_resultado = (1, 0, 1, 0, goles_local, goles_visita, 1)
        visita_resultado = (1, 0, 1, 0, goles_visita, goles_local, 1)

    return [
        (
            (local, temporada),
            local_resultado
        ),
        (
            (visita, temporada),
            visita_resultado
        )
    ]


def sumar_contribuciones(a, b):
    return tuple(
        x + y
        for x, y in zip(a, b)
    )


def crear_rdd_contribuciones(rdd):
    return (
        rdd
        .flatMap(crear_contribuciones)
        .reduceByKey(sumar_contribuciones)
        .persist(StorageLevel.MEMORY_ONLY)
    )


def consulta_1(contribuciones):
    return (
        contribuciones
        .map(
            lambda item: (
                item[0],
                {
                    "pj": item[1][0],
                    "victorias": item[1][1],
                    "empates": item[1][2],
                    "derrotas": item[1][3],
                }
            )
        )
    )


def consulta_2(contribuciones):
    return (
        contribuciones
        .map(
            lambda item: (
                item[0],
                {
                    "gf": item[1][4],
                    "gc": item[1][5],
                    "diferencia": item[1][4] - item[1][5],
                }
            )
        )
    )


def consulta_3(contribuciones):
    return (
        contribuciones
        .map(
            lambda item: (
                item[0],
                {
                    "puntos": item[1][6],
                    "porcentaje_victorias": (
                        item[1][1] / item[1][0] * 100
                        if item[1][0] > 0
                        else 0
                    ),
                    "puntos_por_partido": (
                        item[1][6] / item[1][0]
                        if item[1][0] > 0
                        else 0
                    ),
                }
            )
        )
    )


def consulta_4(partidos):
    return (
        partidos
        .map(
            lambda partido: (
                "ganado_local"
                if partido["goles_local"] > partido["goles_visita"]
                else "ganado_visita"
                if partido["goles_local"] < partido["goles_visita"]
                else "empate",
                1
            )
        )
        .reduceByKey(
            lambda a, b: a + b
        )
    )


def consulta_5(partidos):
    total = (
        partidos
        .map(
            lambda partido: (
                partido["goles_local"]
                + partido["goles_visita"],
                1
            )
        )
        .reduce(
            lambda a, b: (
                a[0] + b[0],
                a[1] + b[1]
            )
        )
    )

    promedio = (
        total[0] / total[1]
        if total[1] > 0
        else 0
    )

    return {
        "goles_totales": total[0],
        "partidos": total[1],
        "promedio_goles": promedio,
    }


def consulta_6(partidos):
    return (
        partidos
        .map(
            lambda partido: (
                (
                    partido["temporada"],
                    str(partido.get("fecha", ""))[:7]
                ),
                1
            )
        )
        .reduceByKey(
            lambda a, b: a + b
        )
    )


def consulta_7(contribuciones, cantidad=10):
    goles_por_equipo = (
        contribuciones
        .map(
            lambda item: (
                item[0][0],
                item[1][4]
            )
        )
        .reduceByKey(
            lambda a, b: a + b
        )
    )

    return goles_por_equipo.takeOrdered(
        cantidad,
        key=lambda item: -item[1]
    )


def consulta_8(partidos, cantidad=10):
    partidos_goles = partidos.map(
        lambda partido: (
            partido["goles_local"]
            + partido["goles_visita"],
            {
                "id": str(partido.get("_id", "")),
                "fecha": partido.get("fecha"),
                "temporada": partido.get("temporada"),
                "equipo_local": partido["equipo_local"],
                "equipo_visita": partido["equipo_visita"],
                "goles_local": partido["goles_local"],
                "goles_visita": partido["goles_visita"],
                "goles_totales": (
                    partido["goles_local"]
                    + partido["goles_visita"]
                ),
            }
        )
    )

    return partidos_goles.takeOrdered(
        cantidad,
        key=lambda item: -item[0]
    )


def convertir_resultado(item):
    clave, valor = item

    if isinstance(clave, tuple):
        equipo, temporada = clave

        resultado = {
            "equipo": equipo,
            "temporada": temporada,
        }

        if isinstance(valor, dict):
            resultado.update(valor)

        return resultado

    if isinstance(valor, dict):
        resultado = {
            "clave": clave
        }

        resultado.update(valor)

        return resultado

    return {
        "clave": clave,
        "valor": valor
    }


TITULOS = {
    "limpieza": "CARGA Y LIMPIEZA",
    "q1": "Q1 - ESTADISTICAS POR EQUIPO",
    "q2": "Q2 - GOLES POR EQUIPO",
    "q3": "Q3 - PUNTOS Y RENDIMIENTO",
    "q4": "Q4 - DISTRIBUCION DE RESULTADOS",
    "q5": "Q5 - PROMEDIO DE GOLES",
    "q6": "Q6 - PARTIDOS POR TEMPORADA Y MES",
    "q7": "Q7 - EQUIPOS MAS GOLEADORES",
    "q8": "Q8 - PARTIDOS CON MAS GOLES",
}


def formatear_resultados(conteos, q1, q2, q3, q4, q5, q6, q7, q8):
    return {
        "limpieza": conteos,
        "q1": [
            convertir_resultado(item)
            for item in q1
        ],
        "q2": [
            convertir_resultado(item)
            for item in q2
        ],
        "q3": [
            convertir_resultado(item)
            for item in q3
        ],
        "q4": dict(q4),
        "q5": q5,
        "q6": [
            {
                "temporada": item[0][0],
                "mes": item[0][1],
                "partidos": item[1]
            }
            for item in q6
        ],
        "q7": [
            {
                "equipo": item[0],
                "goles": item[1]
            }
            for item in q7
        ],
        "q8": [
            item[1]
            for item in q8
        ],
    }


def imprimir_resultados(analytics_results):
    for clave, filas in analytics_results.items():
        print()
        print("=" * 60)
        print(TITULOS[clave])
        print("=" * 60)
        print(
            json.dumps(
                filas,
                ensure_ascii=False,
                indent=2
            )
        )


def guardar_resultados_mongo(analytics_results, partidos, particiones):
    """Guarda un documento por consulta (y uno con los conteos de limpieza)
    en la colección de analytics_results. Nunca escribe en la colección de partidos.
    """
    if MONGO_RESULTS_COLLECTION == MONGO_COLLECTION:
        raise ValueError(
            "La colección de analytics_results debe ser distinta de la de partidos"
        )

    generado_en = datetime.now(timezone.utc)

    cliente = MongoClient(MONGO_URI)

    try:
        coleccion = cliente[MONGO_DB][MONGO_RESULTS_COLLECTION]

        for clave, filas in analytics_results.items():
            coleccion.replace_one(
                {"_id": clave},
                {
                    "_id": clave,
                    "consulta": TITULOS[clave],
                    "n": partidos,
                    "particiones": particiones,
                    "generado_en": generado_en,
                    "filas": filas,
                },
                upsert=True
            )

        print()
        print(
            f"Resultados guardados en "
            f"'{MONGO_DB}.{MONGO_RESULTS_COLLECTION}': "
            f"{len(analytics_results)} documentos"
        )

    finally:
        cliente.close()


def main():
    conf = (
        SparkConf()
        .setAppName("DistributedDataPlatform-Analytics")
        .setMaster(
            os.getenv(
                "SPARK_MASTER",
                "local[4]"
            )
        )
    )

    sc = SparkContext(
        conf=conf
    )

    sc.setLogLevel("WARN")

    try:
        documentos = cargar_documentos()

        rdd = sc.parallelize(
            documentos,
            int(
                os.getenv(
                    "SPARK_PARTITIONS",
                    "1"
                )
            )
        )

        partidos, conteos = limpiar_rdd(
            rdd
        )

        contribuciones = crear_rdd_contribuciones(
            partidos
        )

        contribuciones.count()

        q1 = consulta_1(
            contribuciones
        ).collect()

        q2 = consulta_2(
            contribuciones
        ).collect()

        q3 = consulta_3(
            contribuciones
        ).collect()

        q4 = consulta_4(
            partidos
        ).collect()

        q5 = consulta_5(
            partidos
        )

        q6 = consulta_6(
            partidos
        ).collect()

        q7 = consulta_7(
            contribuciones
        )

        q8 = consulta_8(
            partidos
        )

        analytics_results = formatear_resultados(
            conteos,
            q1, q2, q3, q4, q5, q6, q7, q8
        )

        imprimir_resultados(
            analytics_results
        )

        if usa_mongo():
            guardar_resultados_mongo(
                analytics_results,
                conteos["final"],
                rdd.getNumPartitions()
            )

        if os.getenv(
            "USE_ELASTICSEARCH",
            "false"
        ).strip().lower() == "true":
            resumen_es = indexar_resultados(
                analytics_results
            )

            print()
            print("Resultados indexados en Elasticsearch")
            print(
                f"Documentos: {resumen_es['documentos']}"
            )
            print(
                f"Fallidos: {resumen_es['fallidos']}"
            )
            print(
                f"Tiempo de indexación: "
                f"{resumen_es['tiempo_ms']} ms"
            )

            for indice, cantidad in resumen_es["por_indice"].items():
                print(
                    f"{indice}: {cantidad} documentos"
                )

    finally:
        sc.stop()


if __name__ == "__main__":
    main()