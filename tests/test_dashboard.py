"""El dashboard (dashboard/tpi_vuelos.lvdash.json) tiene que estar al día con generar.py y con las
consultas de src/tpi_vuelos/gold/sql. No se conecta a Databricks."""

from __future__ import annotations

import importlib.util
import json
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
DASHBOARD = REPO_ROOT / "dashboard"


def _generar():
    spec = importlib.util.spec_from_file_location("generar_dashboard", DASHBOARD / "generar.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_json_al_dia_con_el_generador():
    esperado = json.dumps(_generar().build(), ensure_ascii=False, indent=2) + "\n"
    actual = (DASHBOARD / "tpi_vuelos.lvdash.json").read_text(encoding="utf-8").replace("\r\n", "\n")
    assert actual == esperado, "correr: python dashboard/generar.py"


def test_widgets_apuntan_a_datasets_que_existen():
    d = _generar().build()
    datasets = {ds["name"] for ds in d["datasets"]}
    nombres = []
    for page in d["pages"]:
        for item in page["layout"]:
            w = item["widget"]
            nombres.append(w["name"])
            for q in w.get("queries", []):
                assert q["query"]["datasetName"] in datasets
            pos = item["position"]
            assert pos["x"] >= 0 and pos["x"] + pos["width"] <= 6, f"{w['name']} se sale de la grilla"
    assert len(nombres) == len(set(nombres)), "nombres de widget repetidos"


def test_usa_las_consultas_de_la_consigna():
    sql = {ds["name"]: "".join(ds["queryLines"]) for ds in _generar().build()["datasets"]}
    assert "LIMIT 10" in sql["clima"] and "dim_weather" in sql["clima"]
    assert "HAVING count(f.arrival_delay) >= 1000" in sql["rutas"]
