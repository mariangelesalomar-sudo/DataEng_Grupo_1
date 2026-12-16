"""Punto de entrada delgado para la tarea del Job (spark_python_task desde el Git folder).

Toda la lógica vive en src/tpi_vuelos; acá solo se agrega src al path y se delega.
"""

import inspect
import sys
from pathlib import Path

try:
    _this_file = __file__
except NameError:  # Databricks serverless corre el archivo con exec(): no define __file__
    _this_file = inspect.currentframe().f_code.co_filename
sys.path.insert(0, str(Path(_this_file).resolve().parents[1] / "src"))

from tpi_vuelos.tasks.gold_ml_training import main  # noqa: E402

main(sys.argv[1:])
