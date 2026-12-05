from datetime import date

import pytest

from flights_pipeline.config import InjectedFailure, PipelineConfig


def test_defaults_come_from_toml(settings):
    cfg = PipelineConfig.from_params({}, settings)
    assert cfg.catalog == settings["pipeline"]["catalog"]
    assert cfg.start_date == date(2015, 1, 1)
    assert cfg.end_date == date(2015, 12, 31)
    assert cfg.top_n_airports == 50
    assert cfg.run_id.startswith("manual-")


def test_job_parameters_override_defaults(settings):
    cfg = PipelineConfig.from_params(
        {"catalog": "grupo1_prod", "start_date": "2015-03-01", "end_date": "2015-03-31",
         "top_n_airports": "10", "force_reload": "true", "run_id": "123"},
        settings,
    )
    assert cfg.catalog == "grupo1_prod"
    assert (cfg.start_date, cfg.end_date) == (date(2015, 3, 1), date(2015, 3, 31))
    assert cfg.top_n_airports == 10
    assert cfg.force_reload is True
    assert cfg.run_id == "123"


def test_empty_widgets_fall_back_to_defaults(settings):
    cfg = PipelineConfig.from_params({"catalog": "  ", "start_date": ""}, settings)
    assert cfg.catalog == settings["pipeline"]["catalog"]


@pytest.mark.parametrize("bad", ["drop table x", "cat-1", "1cat", ""])
def test_rejects_unsafe_catalog_names(settings, bad):
    if not bad:
        pytest.skip("vacío usa el default")
    with pytest.raises(ValueError):
        PipelineConfig.from_params({"catalog": bad}, settings)


def test_rejects_inverted_range(settings):
    with pytest.raises(ValueError):
        PipelineConfig.from_params({"start_date": "2015-12-01", "end_date": "2015-01-01"}, settings)


def test_names_and_paths(cfg):
    assert cfg.table("silver", "flights") == "test_cat.silver.flights"
    assert cfg.landing_path("kaggle_dir", "flights") == "/Volumes/test_cat/bronze/landing/kaggle/flights"


def test_fail_if_requested(settings):
    cfg = PipelineConfig.from_params({"fail_at_task": "silver_weather"}, settings)
    cfg.fail_if_requested("silver_flights")  # otra tarea: no falla
    with pytest.raises(InjectedFailure):
        cfg.fail_if_requested("silver_weather")
