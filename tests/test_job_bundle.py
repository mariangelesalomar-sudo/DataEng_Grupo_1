"""El Job (databricks.yml) tiene que coincidir con el código: archivos, parámetros y dependencias.

No se conecta a Databricks: lee el YAML y le pasa a cada tarea los parámetros que le daría el Job,
con valores de ejemplo en lugar de las referencias {{...}}.
"""

from __future__ import annotations

import importlib
import re
from pathlib import Path

import pytest

yaml = pytest.importorskip("yaml")

REPO_ROOT = Path(__file__).resolve().parents[1]
SAMPLE_VALUES = {
    "job.parameters.catalog": "vuelos_grupo_1",
    "job.parameters.start_date": "2015-01-01",
    "job.parameters.end_date": "2015-12-31",
    "job.run_id": "123456",
}


def _job() -> dict:
    bundle = yaml.safe_load((REPO_ROOT / "databricks.yml").read_text(encoding="utf-8"))
    return bundle["resources"]["jobs"]["tpi_vuelos_pipeline"]


def _tasks() -> dict[str, dict]:
    return {t["task_key"]: t for t in _job()["tasks"]}


def _resolve(arg: str) -> str:
    def repl(m: re.Match[str]) -> str:
        key = m.group(1).strip()
        assert key in SAMPLE_VALUES, f"Referencia desconocida en el Job: {{{{{key}}}}}"
        return SAMPLE_VALUES[key]

    return re.sub(r"\{\{([^}]+)\}\}", repl, arg)


def test_job_corre_todos_los_puntos_de_entrada():
    archivos = {t["spark_python_task"]["python_file"] for t in _tasks().values()}
    en_repo = {f"jobs/{p.name}" for p in (REPO_ROOT / "jobs").glob("*.py")}
    assert archivos == en_repo


@pytest.mark.parametrize("task_key", sorted(_tasks()))
def test_tarea_acepta_los_parametros_del_job(task_key):
    task = _tasks()[task_key]["spark_python_task"]
    assert task["source"] == "GIT"
    assert task["python_file"] == f"jobs/{task_key}.py"
    module = importlib.import_module(f"tpi_vuelos.tasks.{task_key}")
    args = module.parse_args([_resolve(a) for a in task["parameters"]])
    assert args.catalog == "vuelos_grupo_1"
    if hasattr(args, "start_date"):
        assert (args.start_date, args.end_date) == ("2015-01-01", "2015-12-31")
    if hasattr(args, "batch_id"):
        assert args.batch_id == "123456"
    assert not getattr(args, "dry_run", False), "el Job no corre en modo de prueba"


def test_parametros_del_job_coinciden_con_la_config():
    import tomllib

    cfg = tomllib.loads((REPO_ROOT / "config" / "base.toml").read_text(encoding="utf-8"))
    defaults = {p["name"]: p["default"] for p in _job()["parameters"]}
    assert defaults == {
        "catalog": cfg["environment"]["catalog"],
        "start_date": cfg["run"]["start_date"],
        "end_date": cfg["run"]["end_date"],
    }


def test_dependencias_existen_y_no_hay_ciclos():
    tasks = _tasks()
    deps = {k: [d["task_key"] for d in t.get("depends_on", [])] for k, t in tasks.items()}
    for k, ds in deps.items():
        assert set(ds) <= set(tasks), f"{k} depende de una tarea que no existe: {ds}"

    hechas: set[str] = set()
    while len(hechas) < len(deps):
        listas = {k for k, ds in deps.items() if k not in hechas and set(ds) <= hechas}
        assert listas, f"Hay un ciclo entre: {sorted(set(deps) - hechas)}"
        hechas |= listas


def test_orden_de_las_capas():
    deps = {k: {d["task_key"] for d in t.get("depends_on", [])} for k, t in _tasks().items()}
    assert deps["bronze_flights"] == set()
    assert deps["weather_airports"] == {"bronze_flights"}
    assert deps["gold_star"] == {"silver_flights", "silver_weather", "silver_reference", "silver_holidays"}
    assert deps["gold_queries"] == {"gold_star"}
    assert deps["gold_ml_training"] == {"silver_flights", "silver_weather", "silver_holidays"}
    assert "gold_star" not in deps["gold_ml_training"], "Gold B lee solo silver: va en paralelo"
    assert deps["bronze_holidays"] == set() and deps["silver_holidays"] == {"bronze_holidays"}


def test_weather_airports_mantiene_los_322():
    params = _tasks()["weather_airports"]["spark_python_task"]["parameters"]
    assert params[params.index("--top-n") + 1] == "all"


def test_trigger_manual_y_etiquetas_de_costo():
    job = _job()
    assert "schedule" not in job and "trigger" not in job and "continuous" not in job
    assert {"proyecto", "equipo", "materia"} <= set(job["tags"])
    assert job["max_concurrent_runs"] == 1
