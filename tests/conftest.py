"""Fixtures compartidas de los tests.

`spark` levanta un Spark local para los tests marcados con `spark`. Si no se puede (no hay Java,
o el pyspark instalado es el de Databricks Connect, que solo admite sesiones remotas), esos
tests se saltean con el motivo en vez de fallar: no son errores del código sino del entorno.
Nunca se conecta a Databricks, para no gastar crédito.
"""

import pytest


@pytest.fixture(scope="module")
def spark(request):
    pytest.importorskip("pyspark")
    from pyspark.sql import SparkSession

    try:
        s = (
            SparkSession.builder.master("local[1]").appName(f"tests-{request.module.__name__}")
            .config("spark.sql.ansi.enabled", "true")  # como serverless
            .config("spark.sql.shuffle.partitions", "1")
            .config("spark.ui.enabled", "false")
            .getOrCreate()
        )
    except Exception as exc:  # noqa: BLE001 (cualquier falla de entorno -> saltear)
        first_line = str(exc).strip().splitlines()[0] if str(exc).strip() else type(exc).__name__
        pytest.skip(f"No se pudo levantar un Spark local: {first_line}")
    yield s
    s.stop()
