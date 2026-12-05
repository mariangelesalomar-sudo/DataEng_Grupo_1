from tpi_vuelos.bronze.kaggle import (
    bronze_table,
    replace_predicate,
    resolve_volume_path,
    sql_string,
)
from tpi_vuelos.config import load_config
from tpi_vuelos.tasks.bronze_f1 import parse_args


def test_nombre_de_tabla_bronze_sale_del_archivo():
    assert bronze_table("vuelos_grupo_1", "bronze", "flights.csv") == "vuelos_grupo_1.bronze.flights"
    assert bronze_table("vuelos_grupo_1", "bronze", "airports.csv") == "vuelos_grupo_1.bronze.airports"


def test_volumen_sigue_al_catalogo_de_la_corrida():
    template = load_config()["source"]["flights"]["volume_path"]
    assert resolve_volume_path(template, "vuelos_grupo_1") == "/Volumes/vuelos_grupo_1/bronze/flights_raw"
    assert resolve_volume_path(template, "vuelos_qa") == "/Volumes/vuelos_qa/bronze/flights_raw"


def test_predicado_de_reemplazo_apunta_al_archivo():
    assert (
        replace_predicate("/Volumes/c/bronze/flights_raw/flights.csv")
        == "_source_file = '/Volumes/c/bronze/flights_raw/flights.csv'"
    )


def test_string_sql_escapa_comillas_y_barras():
    assert sql_string("O'Hare") == "'O\\'Hare'"
    assert sql_string("a\\b") == "'a\\\\b'"


def test_argumentos_vacios_usan_la_configuracion():
    args = parse_args([])
    assert args.catalog == "" and args.batch_id == "" and args.files == ""
    args = parse_args(["--catalog", "vuelos_qa", "--batch-id", "123", "--files", "airlines.csv"])
    assert (args.catalog, args.batch_id, args.files) == ("vuelos_qa", "123", "airlines.csv")
