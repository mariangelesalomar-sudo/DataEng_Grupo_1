"""Arma tpi_vuelos.lvdash.json, el dashboard de Databricks AI/BI del TPI.

Las consultas 1 a 3 salen de los mismos .sql que corre el Job (src/tpi_vuelos/gold/sql): si
cambia una consulta, se vuelve a correr este script y el dashboard queda igual que el informe.

    python dashboard/generar.py            # escribe dashboard/tpi_vuelos.lvdash.json
    python dashboard/generar.py --check    # falla si el .json no está al día

Solo usa la biblioteca estándar y no se conecta a Databricks.
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "src"))

from tpi_vuelos.gold.queries import QUERIES, render  # noqa: E402

CATALOG = "vuelos_grupo_1"
OUT = HERE / "tpi_vuelos.lvdash.json"

GOLD = f"{CATALOG}.gold"
TABLES = {
    "fact_flights": f"{GOLD}.fact_flights",
    "dim_date": f"{GOLD}.dim_date",
    "dim_airline": f"{GOLD}.dim_airline",
    "dim_airport": f"{GOLD}.dim_airport",
    "dim_weather": f"{GOLD}.dim_weather",
}


def _query(name: str) -> str:
    q = next(q for q in QUERIES if q.name == name)
    return render(q, TABLES).strip()


# --- Datasets ----------------------------------------------------------------

# Un vuelo por fila, para que los filtros recalculen todo. Los porcentajes se guardan como 100 o 0:
# el promedio da el porcentaje directo. llega_tarde_pct es nulo si el vuelo no llegó (cancelado o
# desviado), igual que el denominador de la consulta 1.
VUELOS_SQL = f"""
SELECT
  d.full_date AS fecha,
  d.is_holiday AS es_feriado,
  a.airline_name AS aerolinea,
  concat(o.iata_code, ' ', coalesce(o.city, '')) AS origen,
  CASE WHEN f.is_completed THEN IF(f.is_arrival_delayed_15, 100, 0) END AS llega_tarde_pct,
  IF(f.is_cancelled, 100, 0) AS cancelado_pct,
  f.arrival_delay AS retraso_llegada_min
FROM {TABLES['fact_flights']} f
JOIN {TABLES['dim_date']} d ON d.date_key = f.date_key
JOIN {TABLES['dim_airline']} a ON a.airline_key = f.airline_key
JOIN {TABLES['dim_airport']} o ON o.airport_key = f.origin_airport_key
"""

# Consulta 2 tal cual, con el orden de las categorías en la etiqueta para que el eje no quede
# en orden alfabético.
CLIMA_SQL = f"""
SELECT
  concat(CASE precipitation_category WHEN 'Sin lluvia' THEN '1' WHEN 'Leve' THEN '2'
         WHEN 'Moderada' THEN '3' ELSE '4' END, ') ', precipitation_category) AS lluvia,
  wind_category AS viento,
  departed_flights AS vuelos,
  avg_departure_delay_min AS retraso_salida_min
FROM (
{_query('q2_departure_delay_by_weather_top10')}
) q2
"""

RUTAS_SQL = f"""
SELECT
  concat(origin, ' ', origin_city, ' → ', destination, ' ', destination_city) AS ruta,
  arrived_flights AS vuelos,
  avg_arrival_delay_min AS retraso_llegada_min
FROM (
{_query('q3_top10_routes_arrival_delay')}
) q3
"""

PARTICION_SQL = f"""
SELECT
  CASE split WHEN 'train' THEN '1) Entrenar: ene a ago'
             WHEN 'validation' THEN '2) Validar: sep y oct'
             ELSE '3) Probar: nov y dic' END AS particion,
  count(*) AS filas,
  round(100 * avg(label_arrival_delayed_15), 1) AS llega_tarde_pct
FROM {GOLD}.ml_flight_delay_training
GROUP BY split
"""

# La última corrida de cada tabla: el lote que terminó más tarde (checked_at). El run_id del Job no
# sirve para ordenar porque no crece con el tiempo. Dentro del lote, la última fila de cada control:
# un reintento o una repair run repiten el run_id.
CALIDAD_SQL = f"""
WITH lotes AS (
  SELECT *, max(checked_at) OVER (PARTITION BY table_name, _batch_id) AS fin_lote
  FROM {CATALOG}.silver.dq_results
), ultima AS (
  SELECT *,
    dense_rank() OVER (PARTITION BY table_name ORDER BY fin_lote DESC, _batch_id DESC) AS r,
    row_number() OVER (PARTITION BY table_name, _batch_id, check_name ORDER BY checked_at DESC) AS r_control
  FROM lotes
)
SELECT
  table_name AS tabla,
  check_name AS control,
  IF(severity = 'error', 'Frena la carga', 'Aviso') AS tipo,
  failed_rows AS filas_que_fallan,
  total_rows AS filas_revisadas,
  IF(passed, 'Pasa', 'No pasa') AS resultado
FROM ultima
WHERE r = 1 AND r_control = 1
ORDER BY passed, severity, table_name, check_name
"""


def dataset(name: str, display: str, sql: str) -> dict:
    lines = sql.strip().splitlines()
    return {"name": name, "displayName": display, "queryLines": [ln + "\n" for ln in lines]}


DATASETS = [
    dataset("vuelos", "Vuelos (Gold A, un vuelo por fila)", VUELOS_SQL),
    dataset("clima", "Consulta 2: retraso de salida por clima", CLIMA_SQL),
    dataset("rutas", "Consulta 3: rutas con más retraso", RUTAS_SQL),
    dataset("particion", "Gold B: partición temporal", PARTICION_SQL),
    dataset("calidad", "Controles de calidad, última corrida", CALIDAD_SQL),
]


# --- Widgets -----------------------------------------------------------------

def at(x: int, y: int, w: int, h: int) -> dict:
    return {"x": x, "y": y, "width": w, "height": h}


def text(name: str, lines: list[str], pos: dict) -> dict:
    return {"widget": {"name": name, "multilineTextboxSpec": {"lines": lines}}, "position": pos}


def _q(dataset_name: str, fields: list[tuple[str, str]], disaggregated: bool = False) -> list[dict]:
    return [{
        "name": "main_query",
        "query": {
            "datasetName": dataset_name,
            "fields": [{"name": n, "expression": e} for n, e in fields],
            "disaggregated": disaggregated,
        },
    }]


def counter(name: str, ds: str, expr: str, title: str, places: int, pos: dict) -> dict:
    return {"widget": {
        "name": name,
        "queries": _q(ds, [("valor", expr)]),
        "spec": {
            "version": 2,
            "widgetType": "counter",
            "encodings": {"value": {
                "fieldName": "valor",
                "displayName": title,
                "format": {"type": "number-plain", "abbreviation": "compact",
                           "decimalPlaces": {"type": "max", "places": places}},
            }},
            "frame": {"showTitle": True, "title": title},
        },
    }, "position": pos}


def bar(name: str, ds: str, title: str, pos: dict, *, cat: tuple[str, str, str],
        val: tuple[str, str, str], horizontal: bool = False, color: tuple[str, str] | None = None,
        cat_temporal: bool = False, sort_by_value: bool = False, description: str = "") -> dict:
    """cat y val: (nombre del campo, expresión, título del eje)."""
    fields = [(cat[0], cat[1]), (val[0], val[1])]
    if color:
        fields.append((color[0], f"`{color[0]}`"))
    cat_scale: dict = {"type": "temporal"} if cat_temporal else {"type": "categorical"}
    if sort_by_value:
        cat_scale["sort"] = {"by": "x-reversed" if horizontal else "y-reversed"}
    cat_enc = {"fieldName": cat[0], "scale": cat_scale, "displayName": cat[2]}
    val_enc = {"fieldName": val[0], "scale": {"type": "quantitative"}, "displayName": val[2]}
    enc = {"x": val_enc, "y": cat_enc} if horizontal else {"x": cat_enc, "y": val_enc}
    enc["label"] = {"show": True}
    spec: dict = {"version": 3, "widgetType": "bar", "encodings": enc,
                  "frame": {"showTitle": True, "title": title}}
    if description:
        spec["frame"].update({"showDescription": True, "description": description})
    if color:
        enc["color"] = {"fieldName": color[0], "scale": {"type": "categorical"}, "displayName": color[1]}
        spec["mark"] = {"layout": "group"}
    return {"widget": {"name": name, "queries": _q(ds, fields), "spec": spec}, "position": pos}


def filtro(name: str, ds: str, field: str, title: str, pos: dict) -> dict:
    qname = f"filtro_{field}"
    return {"widget": {
        "name": name,
        "queries": [{"name": qname, "query": {
            "datasetName": ds,
            "fields": [{"name": field, "expression": f"`{field}`"}],
            "disaggregated": False,
        }}],
        "spec": {
            "version": 2,
            "widgetType": "filter-multi-select",
            "encodings": {"fields": [{"fieldName": field, "displayName": title, "queryName": qname}]},
            "frame": {"showTitle": True, "title": title},
        },
    }, "position": pos}


def tabla(name: str, ds: str, cols: list[tuple[str, str, str]], title: str, pos: dict) -> dict:
    """cols: (campo, título, tipo: string, integer o float)."""
    columns = []
    for i, (field, display, kind) in enumerate(cols):
        columns.append({
            "fieldName": field, "title": display, "displayName": display,
            "type": kind, "displayAs": "string" if kind == "string" else "number",
            "visible": True, "order": 100000 + i,
            "alignContent": "left" if kind == "string" else "right",
            "numberFormat": "0,0.0" if kind == "float" else "0,0", "booleanValues": ["false", "true"],
            "allowSearch": False, "allowHTML": False, "highlightLinks": False,
            "useMonospaceFont": False, "preserveWhitespace": False,
            "imageUrlTemplate": "{{ @ }}", "imageTitleTemplate": "{{ @ }}",
            "imageWidth": "", "imageHeight": "",
            "linkUrlTemplate": "{{ @ }}", "linkTextTemplate": "{{ @ }}",
            "linkTitleTemplate": "{{ @ }}", "linkOpenInNewTab": True,
        })
    return {"widget": {
        "name": name,
        "queries": _q(ds, [(c[0], f"`{c[0]}`") for c in cols], disaggregated=True),
        "spec": {
            "version": 1,
            "widgetType": "table",
            "encodings": {"columns": columns},
            "invisibleColumns": [],
            "allowHTMLByDefault": False,
            "itemsPerPage": 25,
            "paginationSize": "default",
            "condensed": True,
            "withRowNumber": False,
            "frame": {"showTitle": True, "title": title},
        },
    }, "position": pos}


# --- Páginas (grilla de 6 columnas) ------------------------------------------

DEMORAS = [
    text("titulo_demoras", [
        "## Vuelos domésticos de EE.UU., 2015\n",
        "Consulta 1: qué parte de los vuelos llega 15 minutos tarde o más. "
        "Se cuenta sobre los vuelos que llegaron (sin cancelados ni desviados). "
        "Los filtros cambian todos los gráficos de esta página.",
    ], at(0, 0, 6, 2)),
    filtro("f_aerolinea", "vuelos", "aerolinea", "Aerolínea", at(0, 2, 2, 1)),
    filtro("f_origen", "vuelos", "origen", "Aeropuerto de origen", at(2, 2, 2, 1)),
    filtro("f_feriado", "vuelos", "es_feriado", "¿Feriado nacional?", at(4, 2, 2, 1)),
    counter("c_vuelos", "vuelos", "COUNT(`*`)", "Vuelos programados", 1, at(0, 3, 2, 2)),
    counter("c_tarde", "vuelos", "AVG(`llega_tarde_pct`)", "% que llega tarde", 1, at(2, 3, 2, 2)),
    counter("c_retraso", "vuelos", "AVG(`retraso_llegada_min`)", "Retraso medio de llegada (min)", 1,
            at(4, 3, 2, 2)),
    bar("b_mes", "vuelos", "% que llega tarde, por mes", at(0, 5, 3, 7),
        cat=("mes", 'DATE_TRUNC("MONTH", `fecha`)', "Mes"),
        val=("pct_tarde", "AVG(`llega_tarde_pct`)", "% que llega tarde"),
        cat_temporal=True),
    bar("b_aerolinea", "vuelos", "% que llega tarde, por aerolínea", at(3, 5, 3, 7),
        cat=("aerolinea", "`aerolinea`", "Aerolínea"),
        val=("pct_tarde", "AVG(`llega_tarde_pct`)", "% que llega tarde"),
        horizontal=True, sort_by_value=True),
]

CLIMA = [
    text("titulo_clima", [
        "## ¿Cuánto pesa el clima?\n",
        "Consulta 2: retraso promedio de salida en los 10 aeropuertos de origen con más vuelos, "
        "según la lluvia y el viento de la hora de salida. Es asociación, no causa.",
    ], at(0, 0, 6, 2)),
    bar("b_clima", "clima", "Retraso promedio de salida (min), por lluvia y viento", at(0, 2, 4, 9),
        cat=("lluvia", "`lluvia`", "Lluvia"),
        val=("retraso", "SUM(`retraso_salida_min`)", "Retraso de salida (min)"),
        color=("viento", "Viento")),
    text("nota_clima", [
        "**Cómo leerlo**\n",
        "Cada barra es una combinación de lluvia y viento. Con lluvia moderada el retraso "
        "promedio casi cuadruplica el de un día seco.\n",
        "Las combinaciones extremas tienen pocos vuelos: la tabla de abajo dice cuántos hay "
        "en cada una.",
    ], at(4, 2, 2, 9)),
    tabla("t_clima", "clima", [
        ("lluvia", "Lluvia", "string"), ("viento", "Viento", "string"),
        ("vuelos", "Vuelos", "integer"), ("retraso_salida_min", "Retraso de salida (min)", "float"),
    ], "Los números", at(0, 11, 6, 6)),
]

RUTAS = [
    text("titulo_rutas", [
        "## Las rutas con más retraso\n",
        "Consulta 3: las 10 rutas con mayor retraso promedio de llegada, entre las que tienen "
        "1.000 vuelos o más. Ida y vuelta son rutas distintas.",
    ], at(0, 0, 6, 2)),
    bar("b_rutas", "rutas", "Retraso promedio de llegada (min)", at(0, 2, 4, 9),
        cat=("ruta", "`ruta`", "Ruta"),
        val=("retraso", "SUM(`retraso_llegada_min`)", "Retraso de llegada (min)"),
        horizontal=True, sort_by_value=True),
    text("nota_rutas", [
        "**Para comparar**\n",
        "El retraso medio de llegada de todos los vuelos del año es de unos 4,4 minutos.\n",
        "Nueva York aparece en 4 de las 10 rutas.",
    ], at(4, 2, 2, 9)),
]

MODELO = [
    text("titulo_modelo", [
        "## Gold B y la calidad de los datos\n",
        "Gold B es la tabla para entrenar un modelo que prediga si un vuelo llega tarde. "
        "Se parte por fecha: se aprende del pasado y se prueba con el futuro.",
    ], at(0, 0, 6, 2)),
    bar("b_filas", "particion", "Filas de cada parte", at(0, 2, 3, 6),
        cat=("particion", "`particion`", "Parte"),
        val=("filas", "SUM(`filas`)", "Filas")),
    bar("b_positivos", "particion", "% que llega tarde en cada parte", at(3, 2, 3, 6),
        cat=("particion", "`particion`", "Parte"),
        val=("pct", "SUM(`llega_tarde_pct`)", "% que llega tarde"),
        description="Validar tiene menos atrasos que el resto: se declara como limitación."),
    tabla("t_calidad", "calidad", [
        ("resultado", "Resultado", "string"), ("tabla", "Tabla", "string"),
        ("control", "Control", "string"), ("tipo", "Tipo", "string"),
        ("filas_que_fallan", "Filas que fallan", "integer"),
        ("filas_revisadas", "Filas revisadas", "integer"),
    ], "Controles de calidad de la última corrida de cada tabla", at(0, 8, 6, 9)),
]


def page(name: str, display: str, layout: list[dict]) -> dict:
    return {"name": name, "displayName": display, "layout": layout, "pageType": "PAGE_TYPE_CANVAS"}


def build() -> dict:
    return {
        "datasets": DATASETS,
        "pages": [
            page("demoras", "Demoras", DEMORAS),
            page("clima", "Clima", CLIMA),
            page("rutas", "Rutas", RUTAS),
            page("modelo", "Gold B y calidad", MODELO),
        ],
        "uiSettings": {"theme": {"widgetHeaderAlignment": "LEFT"}},
    }


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--check", action="store_true", help="no escribe: falla si el .json no está al día")
    args = ap.parse_args(argv)
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8")  # la consola de Windows no es UTF-8
    text_out = json.dumps(build(), ensure_ascii=False, indent=2) + "\n"
    if args.check:
        # Git en Windows puede guardar el archivo con CRLF: se compara sin el fin de línea.
        if not OUT.exists() or OUT.read_text(encoding="utf-8").replace("\r\n", "\n") != text_out:
            print(f"{OUT.name} no está al día: correr python dashboard/generar.py")
            return 1
        print(f"{OUT.name} al día")
        return 0
    OUT.write_text(text_out, encoding="utf-8", newline="\n")
    print(f"escrito {OUT}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
