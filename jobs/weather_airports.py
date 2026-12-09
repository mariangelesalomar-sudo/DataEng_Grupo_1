"""Punto de entrada delgado para la tarea del Job (spark_python_task desde el Git folder).

Toda la lógica vive en src/tpi_vuelos; acá solo se agrega src al path y se delega.
"""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from tpi_vuelos.tasks.weather_airports import main  # noqa: E402

main(sys.argv[1:])
