from tpi_vuelos.config import load_config
from tpi_vuelos.flights import reference as fr
from tpi_vuelos.tasks.silver_reference import parse_args
from tpi_vuelos.weather.airports import parse_overrides


def test_correcciones_de_coordenadas_salen_de_config():
    rows = fr.override_rows(parse_overrides(load_config()["airport_coordinate_overrides"]))
    assert [r[0] for r in rows] == ["ECP", "PBG", "UST"]
    assert all(r[3].startswith("https://") for r in rows)


def test_sql_de_aeropuertos_no_pisa_coordenadas_validas():
    sql = fr.airports_sql("src", "ov")
    assert "LEFT JOIN ov o ON o.iata_code = t.iata_code" in sql
    assert "THEN t.lat_src ELSE o.latitude" in sql
    assert "BETWEEN -90 AND 90" in sql and "BETWEEN -180 AND 180" in sql


def test_controles_con_nombres_unicos():
    for checks in (fr.AIRLINE_CHECKS, fr.AIRPORT_CHECKS):
        names = [c.name for c in checks]
        assert len(names) == len(set(names))
        assert {c.severity for c in checks} <= {"error", "warn"}


def test_comentarios_cubren_las_columnas():
    assert set(fr.AIRLINES_COLUMNS) >= {"airline_code", "airline_name"}
    assert set(fr.AIRPORTS_COLUMNS) >= {"iata_code", "latitude", "longitude", "coordinates_source"}


def test_configuracion_y_argumentos():
    f = load_config()["flights"]
    assert (f["silver_airlines_table"], f["silver_airports_table"]) == ("airlines", "airports")
    a = parse_args(["--dry-run"])
    assert (a.catalog, a.batch_id, a.dry_run) == ("", "", True)
