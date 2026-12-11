import pytest

from tpi_vuelos.config import load_config


def test_config_por_defecto_tiene_las_claves_del_pipeline():
    cfg = load_config()
    assert cfg["environment"]["catalog"] == "vuelos_grupo_1"
    assert cfg["weather"]["top_n_origin_airports"] == 50
    assert cfg["run"]["start_date"] == "2015-01-01"


def test_override_reemplaza_clave_existente():
    cfg = load_config(overrides={"environment.catalog": "otro_catalogo", "run.end_date": "2015-03-31"})
    assert cfg["environment"]["catalog"] == "otro_catalogo"
    assert cfg["run"]["end_date"] == "2015-03-31"


def test_override_de_clave_inexistente_falla():
    with pytest.raises(KeyError):
        load_config(overrides={"environment.catalogo": "typo"})


def test_override_de_seccion_inexistente_falla():
    with pytest.raises(KeyError):
        load_config(overrides={"seccion_que_no_existe.clave": 1})
