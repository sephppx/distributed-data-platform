"""Recolector de partidos para la plataforma distribuida.

Reutiliza el parser de feeds embebidos del servicio source-api y lo extiende
para recorrer temporadas pasadas del archivo de la Liga de Primera.

Limitación conocida: cada página de resultados embebe solo los ~105 partidos
más recientes de la temporada (el resto se carga con "Mostrar más"), así que
por temporada se obtiene aproximadamente la segunda mitad del torneo.

Uso:
    python recolectar.py                      # 2017..2026, guarda data/partidos.json
    python recolectar.py --desde 2020 --hasta 2025 --salida data/x.json
"""
import argparse
import json
import time
from datetime import date
from pathlib import Path

import httpx

BASE = "https://cl.soccerway.com/chile"
COMPETICION = "Liga de Primera"
SEP_REG, SEP_CAMPO, SEP_KV = "~", "¬", "÷"
PAUSA_S = 3          # pausa entre requests para no sobrecargar la fuente
TEMPORADA_ACTUAL = 2026


def url_temporada(anio: int) -> str:
    # La temporada en curso no lleva año en la URL; las del archivo sí.
    slug = "liga-de-primera" if anio == TEMPORADA_ACTUAL else f"liga-de-primera-{anio}"
    return f"{BASE}/{slug}/resultados/"


def extraer_feed(html: str, key: str) -> str:
    """Extrae el string dentro de initialFeeds['key'] = { data: `...` }."""
    i = html.find(f"initialFeeds['{key}']")
    if i < 0:
        return ""
    j = html.find("`", i)
    k = html.find("`", j + 1)
    return html[j + 1:k] if 0 <= j < k else ""


def _entero(v):
    return int(v) if isinstance(v, str) and v.isdigit() else None


def parsear_partidos(feed: str, temporada: int) -> list:
    """Decodifica el feed y arma un documento por partido.

    Se guardan los campos crudos de estado (AB = etapa, AC = detalle) para que
    la limpieza en Spark decida qué es "finalizado"; aquí no se filtra nada.
    """
    out = []
    for rec in feed.split(SEP_REG):
        d = dict(c.split(SEP_KV, 1) for c in rec.split(SEP_CAMPO) if SEP_KV in c)
        if "AA" not in d:
            continue
        ts = _entero(d.get("AD"))
        out.append({
            "match_id": d["AA"],
            "fecha": time.strftime("%Y-%m-%d", time.gmtime(ts)) if ts else None,
            "timestamp": ts,
            "temporada": temporada,          # sale de la URL, no de la fecha
            "competicion": COMPETICION,
            "ronda": d.get("ER"),
            "equipo_local": d.get("AE"),
            "equipo_visita": d.get("AF"),
            # AT/AU = marcador del tiempo reglamentario (local/visita);
            # AG/AH = marcador final, que en llaves puede incluir la definición.
            "goles_local": _entero(d.get("AT")),
            "goles_visita": _entero(d.get("AU")),
            "estado_etapa": d.get("AB"),     # 3 = terminado
            "estado_detalle": d.get("AC"),   # 3 = final normal; otros = casos especiales
            "fuente": "soccerway",
        })
    return out


def recolectar(desde: int, hasta: int) -> tuple[list, list]:
    partidos, resumen = [], []
    with httpx.Client(timeout=30, follow_redirects=True,
                      headers={"User-Agent": "Mozilla/5.0 (DistributedDataPlatform/1.0)"}) as c:
        for anio in range(desde, hasta + 1):
            url = url_temporada(anio)
            t0 = time.perf_counter()
            try:
                r = c.get(url)
                r.raise_for_status()
                lote = parsear_partidos(extraer_feed(r.text, "results"), anio)
                error = None
            except httpx.HTTPError as e:
                lote, error = [], str(e)
            resumen.append({"temporada": anio, "url": url, "partidos": len(lote),
                            "segundos": round(time.perf_counter() - t0, 2), "error": error})
            print(f"{anio}: {len(lote):4d} partidos" + (f"  ERROR {error}" if error else ""))
            partidos.extend(lote)
            time.sleep(PAUSA_S)
    return partidos, resumen


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--desde", type=int, default=2017)
    ap.add_argument("--hasta", type=int, default=TEMPORADA_ACTUAL)
    ap.add_argument("--salida", default="data/partidos.json")
    a = ap.parse_args()

    partidos, resumen = recolectar(a.desde, a.hasta)
    unicos = {p["match_id"] for p in partidos}
    print(f"Total recolectado: {len(partidos)} | match_id únicos: {len(unicos)}")

    salida = Path(a.salida)
    salida.parent.mkdir(parents=True, exist_ok=True)
    salida.write_text(json.dumps(partidos, ensure_ascii=False, indent=1), encoding="utf-8")
    salida.with_name("resumen_recoleccion.json").write_text(json.dumps(
        {"fecha": date.today().isoformat(), "total": len(partidos),
         "unicos": len(unicos), "temporadas": resumen}, ensure_ascii=False, indent=1),
        encoding="utf-8")


if __name__ == "__main__":
    main()
