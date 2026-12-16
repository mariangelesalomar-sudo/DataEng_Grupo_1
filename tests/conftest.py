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


@pytest.fixture(scope="module")
def us_holidays(spark):
    """silver.holidays de ejemplo (vista us_holidays): feriados nacionales de EE.UU. de 2014 a 2016 en su
    fecha observada, más uno estatal y uno de otro país, que Gold no usa."""
    from datetime import date

    rows = [
        ("US", date(2014, 12, 25), "Christmas Day", True),
        ("US", date(2015, 1, 1), "New Year's Day", True),
        ("US", date(2015, 1, 19), "Martin Luther King, Jr. Day", True),
        ("US", date(2015, 2, 12), "Lincoln's Birthday", False),  # estatal
        ("US", date(2015, 2, 16), "Washington's Birthday", True),
        ("US", date(2015, 7, 3), "Independence Day", True),  # el 4 cayó sábado: se observa el viernes 3
        ("US", date(2015, 11, 11), "Veterans Day", True),
        ("US", date(2015, 12, 25), "Christmas Day", True),
        ("US", date(2016, 1, 1), "New Year's Day", True),
        ("CA", date(2015, 7, 1), "Canada Day", True),  # otro país
    ]
    spark.createDataFrame(
        rows, "country_code string, holiday_date date, name string, is_national boolean"
    ).createOrReplaceTempView("us_holidays")
    return "us_holidays"
