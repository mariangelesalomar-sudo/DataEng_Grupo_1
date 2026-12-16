"""Escritura de tablas: el SQL que suma columnas nuevas antes de reemplazar por rango."""

from tpi_vuelos import tables


def test_suma_las_columnas_nuevas_en_su_lugar():
    df = [("a", "int"), ("b", "boolean"), ("c", "string"), ("d", "int")]
    assert tables.add_columns_sql("g.t", df, ["a", "c"]) == [
        "ALTER TABLE g.t ADD COLUMNS (`b` boolean AFTER `a`)",
        "ALTER TABLE g.t ADD COLUMNS (`d` int AFTER `c`)",
    ]


def test_columnas_nuevas_seguidas_y_al_principio():
    df = [("x", "date"), ("a", "int"), ("b", "int"), ("c", "int")]
    assert tables.add_columns_sql("g.t", df, ["a"]) == [
        "ALTER TABLE g.t ADD COLUMNS (`x` date FIRST)",
        "ALTER TABLE g.t ADD COLUMNS (`b` int AFTER `a`)",
        "ALTER TABLE g.t ADD COLUMNS (`c` int AFTER `b`)",
    ]


def test_sin_columnas_nuevas_no_cambia_nada():
    assert tables.add_columns_sql("g.t", [("a", "int"), ("b", "int")], ["a", "b", "viejas"]) == []
