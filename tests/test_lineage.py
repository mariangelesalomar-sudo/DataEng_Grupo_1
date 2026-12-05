from datetime import datetime, timezone

import pytest

from tpi_vuelos.bronze.lineage import LINEAGE_COLUMNS, lineage_values, new_batch_id


def test_lineage_tiene_todas_las_columnas_y_timestamp_utc():
    v = lineage_values(
        "F1", "/Volumes/x/flights.csv", "lote1", datetime(2026, 1, 1, tzinfo=timezone.utc)
    )
    assert set(v) == set(LINEAGE_COLUMNS)
    assert v["_batch_id"] == "lote1"
    assert v["_ingested_at"] == "2026-01-01T00:00:00+00:00"


def test_batch_id_nuevo_es_distinto_cada_vez():
    assert new_batch_id() != new_batch_id()


def test_batch_id_vacio_falla():
    with pytest.raises(ValueError):
        lineage_values("F1", "/Volumes/x/flights.csv", "")
