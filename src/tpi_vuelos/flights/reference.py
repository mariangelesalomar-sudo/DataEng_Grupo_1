"""Silver F1 de referencia: aerolíneas y aeropuertos validados (D20 en docs/decisiones.md).

De bronze.airlines y bronze.airports (airlines.csv y airports.csv tal cual, todo texto) a:
- silver.airlines: una fila por aerolínea (airline_code).
- silver.airports: una fila por aeropuerto (iata_code), con coordenadas numéricas.

Son la base de dim_airline y dim_airport en Gold A: Gold lee solo de silver.

- Coordenadas: las de airports.csv si son válidas. Si no, la corrección de config
  ([airport_coordinate_overrides], con su fuente), la misma que usa el ranking del clima. Nunca se
  reemplaza un dato válido de la fuente; coordinates_source dice de dónde salió cada una.
- Se reemplazan completas en cada corrida: son 14 y 322 filas.
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from .. import tables
from ..quality import Check, CheckResult, count_failures, raise_if_blocking, record_results
from ..weather.airports import SOURCE_AIRPORTS_CSV, CoordinateOverride

AIRLINE_KEY = ("airline_code",)
AIRPORT_KEY = ("iata_code",)

AIRLINES_COMMENT = (
    "Silver F1: aerolíneas (airlines.csv de Kaggle, USDOT, CC0) validadas. Una fila por airline_code. "
    "Base de gold.dim_airline."
)
AIRLINES_COLUMNS = {
    "airline_code": "Código IATA de la aerolínea (clave)",
    "airline_name": "Nombre de la aerolínea",
    "_batch_id": "Lote de bronze del que salió la fila",
    "_source_ingested_at": "Momento de carga en bronze",
    "_processed_at": "Momento en que se armó esta fila de silver",
}
AIRPORTS_COMMENT = (
    "Silver F1: aeropuertos (airports.csv de Kaggle, USDOT, CC0) validados. Una fila por iata_code, "
    "con coordenadas numéricas (corregidas desde config si faltan). Base de gold.dim_airport."
)
AIRPORTS_COLUMNS = {
    "iata_code": "Código IATA del aeropuerto (clave)",
    "airport_name": "Nombre del aeropuerto",
    "city": "Ciudad",
    "state": "Estado de EE.UU. (sigla)",
    "country": "País",
    "latitude": "Latitud (grados)",
    "longitude": "Longitud (grados)",
    "coordinates_source": "De dónde salió la coordenada: airports.csv o la URL de la corrección",
    "_batch_id": "Lote de bronze del que salió la fila",
    "_source_ingested_at": "Momento de carga en bronze",
    "_processed_at": "Momento en que se armó esta fila de silver",
}

AIRLINE_CHECKS: tuple[Check, ...] = (
    Check("codigo_aerolinea_valido", "airline_code IS NULL OR NOT airline_code RLIKE '^[A-Z0-9]{2}$'"),
    Check("nombre_aerolinea_presente", "airline_name IS NULL", "warn"),
)
AIRPORT_CHECKS: tuple[Check, ...] = (
    Check("codigo_aeropuerto_valido", "iata_code IS NULL OR NOT iata_code RLIKE '^[A-Z]{3}$'"),
    Check("nombre_aeropuerto_presente", "airport_name IS NULL", "warn"),
    Check("coordenadas_presentes", "latitude IS NULL OR longitude IS NULL", "warn"),
)


# --- lógica pura --------------------------------------------------------------

def override_rows(overrides: Mapping[str, CoordinateOverride]) -> list[tuple[str, float, float, str]]:
    """Filas de la vista de correcciones: (iata_code, latitude, longitude, source)."""
    return [(code, o.latitude, o.longitude, o.source) for code, o in sorted(overrides.items())]


def airlines_sql(source: str) -> str:
    return f"""
SELECT
  nullif(upper(trim(IATA_CODE)), '') AS airline_code,
  nullif(trim(AIRLINE), '') AS airline_name,
  _batch_id,
  _ingested_at AS _source_ingested_at,
  current_timestamp() AS _processed_at
FROM {source}
"""


def airports_sql(source: str, overrides_view: str) -> str:
    return f"""
WITH typed AS (
  SELECT
    nullif(upper(trim(IATA_CODE)), '') AS iata_code,
    nullif(trim(AIRPORT), '') AS airport_name,
    nullif(trim(CITY), '') AS city,
    nullif(upper(trim(STATE)), '') AS state,
    nullif(upper(trim(COUNTRY)), '') AS country,
    CASE WHEN try_cast(LATITUDE AS DOUBLE) BETWEEN -90 AND 90 THEN try_cast(LATITUDE AS DOUBLE) END AS lat_src,
    CASE WHEN try_cast(LONGITUDE AS DOUBLE) BETWEEN -180 AND 180 THEN try_cast(LONGITUDE AS DOUBLE) END AS lon_src,
    _batch_id,
    _ingested_at AS _source_ingested_at
  FROM {source}
)
SELECT
  t.iata_code, t.airport_name, t.city, t.state, t.country,
  CASE WHEN t.lat_src IS NOT NULL AND t.lon_src IS NOT NULL THEN t.lat_src ELSE o.latitude END AS latitude,
  CASE WHEN t.lat_src IS NOT NULL AND t.lon_src IS NOT NULL THEN t.lon_src ELSE o.longitude END AS longitude,
  CASE WHEN t.lat_src IS NOT NULL AND t.lon_src IS NOT NULL THEN '{SOURCE_AIRPORTS_CSV}' ELSE o.source END
    AS coordinates_source,
  t._batch_id, t._source_ingested_at, current_timestamp() AS _processed_at
FROM typed t
LEFT JOIN {overrides_view} o ON o.iata_code = t.iata_code
"""


# --- Spark -------------------------------------------------------------------

def build_silver_reference(
    spark: Any,
    *,
    bronze_airlines_table: str,
    bronze_airports_table: str,
    airlines_table: str,
    airports_table: str,
    dq_table: str,
    batch_id: str,
    overrides: Mapping[str, CoordinateOverride],
    dry_run: bool = False,
) -> list[CheckResult]:
    """Arma las dos tablas, controla las dos y recién entonces escribe (todo o nada)."""
    spark.table(bronze_airlines_table).createOrReplaceTempView("_airlines_bronze")
    spark.table(bronze_airports_table).createOrReplaceTempView("_airports_bronze")
    spark.createDataFrame(
        override_rows(overrides), "iata_code string, latitude double, longitude double, source string"
    ).createOrReplaceTempView("_coordinate_overrides")

    airlines = spark.sql(airlines_sql("_airlines_bronze"))
    airports = spark.sql(airports_sql("_airports_bronze", "_coordinate_overrides"))
    airline_results = count_failures(airlines, AIRLINE_CHECKS, unique_key=AIRLINE_KEY)
    airport_results = count_failures(airports, AIRPORT_CHECKS, unique_key=AIRPORT_KEY)

    if dry_run:
        for name, results in ((airlines_table, airline_results), (airports_table, airport_results)):
            for r in results:
                print(f"  [calidad] {name} {r.check_name}: {r.failed_rows:,}/{r.total_rows:,} fallan ({r.severity})")
        print("  dry-run: no se escribió nada.")
        return airline_results + airport_results

    record_results(spark, airline_results, airlines_table, dq_table, batch_id)
    record_results(spark, airport_results, airports_table, dq_table, batch_id)
    raise_if_blocking(airline_results, airlines_table, dq_table)
    raise_if_blocking(airport_results, airports_table, dq_table)

    tables.overwrite(spark, airlines, airlines_table, AIRLINES_COMMENT, AIRLINES_COLUMNS)
    tables.overwrite(spark, airports, airports_table, AIRPORTS_COMMENT, AIRPORTS_COLUMNS)
    return airline_results + airport_results
