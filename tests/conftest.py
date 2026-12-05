import pytest


@pytest.fixture(scope="session")
def spark():
    pyspark = pytest.importorskip("pyspark")
    from pyspark.sql import SparkSession

    session = (
        SparkSession.builder.master("local[1]")
        .appName("flights-pipeline-tests")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.sql.ansi.enabled", "true")  # como serverless
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    yield session
    session.stop()


@pytest.fixture(scope="session")
def settings():
    from flights_pipeline.config import load_settings

    return load_settings()


@pytest.fixture
def cfg(settings):
    from flights_pipeline.config import PipelineConfig

    return PipelineConfig.from_params({"catalog": "test_cat", "run_id": "test-run"}, settings)
