"""Los puntos de entrada de jobs/ arrancan igual en la compu y en el Job de Databricks.

Databricks serverless corre un spark_python_task con exec(compile(...)) en un espacio sin __file__
(la primera corrida del Job falló por eso: NameError). Cada archivo se corre con --help, que solo
carga el paquete y muestra la ayuda: no toca Spark ni Databricks. Cada caso corre en un proceso
aparte y desde otra carpeta, así el paquete solo se encuentra por la ruta que arma el archivo.
"""

import subprocess
import sys
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[1]
JOBS = sorted((REPO / "jobs").glob("*.py"))

# Lo mismo que hace Databricks serverless con el archivo de la tarea (sin __file__)
DATABRICKS_LIKE = """
import sys
filename = sys.argv[1]
sys.argv = [filename, "--help"]
with open(filename, "rb") as f:
    exec(compile(f.read(), filename, "exec"), {"__name__": "__main__"})
"""


def run(args, tmp_path):
    return subprocess.run([sys.executable, "-I", *args], cwd=tmp_path, capture_output=True, text=True, timeout=60)


def test_estan_los_once_puntos_de_entrada():
    assert len(JOBS) == 11  # 9 del pipeline + 2 de feriados (F3)


@pytest.mark.parametrize("job", JOBS, ids=[j.stem for j in JOBS])
def test_arranca_como_en_databricks_sin_file(job, tmp_path):
    result = run(["-c", DATABRICKS_LIKE, str(job)], tmp_path)
    assert result.returncode == 0, result.stderr[-2000:]
    assert "usage:" in result.stdout


@pytest.mark.parametrize("job", JOBS, ids=[j.stem for j in JOBS])
def test_arranca_desde_la_compu(job, tmp_path):
    result = run([str(job), "--help"], tmp_path)
    assert result.returncode == 0, result.stderr[-2000:]
    assert "usage:" in result.stdout
