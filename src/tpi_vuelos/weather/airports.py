"""Universo de aeropuertos con clima: los N aeropuertos de origen con más vuelos, o todos.

Decisiones:
- El ranking se calcula sobre todo flights (no sobre el rango de la corrida), para que la lista
  no cambie entre corridas y no haya que pedir clima de aeropuertos nuevos.
- Solo cuentan los códigos IATA (3 letras). En octubre de 2015 ORIGIN_AIRPORT viene como número
  de 5 dígitos (ID de aeropuerto de BTS): esas filas no entran al ranking y se informan aparte.
- Empates: a igual cantidad de vuelos, desempata el código IATA (orden alfabético), así el
  resultado es determinístico.
- Coordenadas: las de airports.csv. Si faltan o son inválidas, se usan las correcciones de
  config ([airport_coordinate_overrides], con su fuente); nunca se reemplaza un dato válido de
  la fuente. Cada aeropuerto guarda de dónde salió su coordenada (coordinates_source).
- Con N fijo, si alguno de los elegidos queda sin coordenadas se corta con error. Con "all"
  (todos), los que no tengan coordenadas se dejan afuera y se informan.

select_top_airports es lógica pura (se testea sin Spark). build_weather_airports corre en
Databricks: Spark solo agrega (quedan ~600 filas) y el resto se resuelve en Python.
"""

from __future__ import annotations

import re
from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import Any

from .open_meteo import Airport

WEATHER_AIRPORTS_TABLE = "weather_airports"
SOURCE_AIRPORTS_CSV = "airports.csv"
_IATA = re.compile(r"^[A-Z]{3}$")


@dataclass(frozen=True)
class AirportRef:
    """Fila de airports.csv tal como viene de bronze (todo texto)."""

    name: str | None
    latitude: str | None
    longitude: str | None


@dataclass(frozen=True)
class CoordinateOverride:
    """Coordenada cargada a mano para un aeropuerto que no la trae en airports.csv."""

    latitude: float
    longitude: float
    source: str


@dataclass(frozen=True)
class RankedAirport:
    rank: int
    iata_code: str
    name: str | None
    latitude: float
    longitude: float
    flights: int
    coordinates_source: str = SOURCE_AIRPORTS_CSV

    def to_airport(self) -> Airport:
        return Airport(self.iata_code, self.latitude, self.longitude)


@dataclass(frozen=True)
class ExcludedOrigins:
    """Lo que no entra al ranking por no ser código IATA (p. ej. los numéricos de octubre)."""

    codes: int
    flights: int


@dataclass(frozen=True)
class Selection:
    airports: list[RankedAirport]
    # Solo con "all": aeropuertos que quedaron afuera y por qué
    skipped: list[str] = field(default_factory=list)


def is_iata(code: str | None) -> bool:
    return bool(code) and bool(_IATA.match(code))


def parse_top_n(value: int | str) -> int | None:
    """50 / "50" -> 50; "all" -> None (todos)."""
    if isinstance(value, str) and value.strip().lower() in ("all", "todos"):
        return None
    n = int(value)
    if n < 1:
        raise ValueError("top_n debe ser >= 1 o 'all'")
    return n


def parse_overrides(section: Mapping[str, Mapping[str, Any]] | None) -> dict[str, CoordinateOverride]:
    """Lee [airport_coordinate_overrides] de la configuración, validando cada entrada."""
    overrides = {}
    for code, entry in (section or {}).items():
        if not is_iata(code):
            raise ValueError(f"Corrección de coordenadas con código inválido: {code!r}")
        lat, lon, src = entry.get("latitude"), entry.get("longitude"), entry.get("source")
        if _parse_coordinate(lat, -90.0, 90.0) is None or _parse_coordinate(lon, -180.0, 180.0) is None:
            raise ValueError(f"{code}: coordenadas de corrección inválidas ({lat!r}, {lon!r})")
        if not src:
            raise ValueError(f"{code}: la corrección de coordenadas tiene que citar su fuente")
        overrides[code] = CoordinateOverride(float(lat), float(lon), str(src))
    return overrides


def split_origins(origin_counts: Mapping[str | None, int]) -> tuple[dict[str, int], ExcludedOrigins]:
    """Separa los códigos IATA de los que no lo son (numéricos, vacíos, nulos)."""
    iata = {c: n for c, n in origin_counts.items() if is_iata(c)}
    others = {c: n for c, n in origin_counts.items() if not is_iata(c)}
    return iata, ExcludedOrigins(codes=len(others), flights=sum(others.values()))


def _parse_coordinate(value: Any, low: float, high: float) -> float | None:
    try:
        x = float(value) if value is not None else None
    except (TypeError, ValueError):
        return None
    return x if x is not None and low <= x <= high else None


def resolve_coordinates(
    code: str,
    ref: AirportRef | None,
    overrides: Mapping[str, CoordinateOverride],
) -> tuple[float, float, str] | str:
    """(lat, lon, fuente) si hay coordenadas utilizables; si no, el motivo (texto)."""
    if ref is not None:
        lat = _parse_coordinate(ref.latitude, -90.0, 90.0)
        lon = _parse_coordinate(ref.longitude, -180.0, 180.0)
        if lat is not None and lon is not None:
            return lat, lon, SOURCE_AIRPORTS_CSV
    if code in overrides:
        o = overrides[code]
        return o.latitude, o.longitude, o.source
    if ref is None:
        return f"{code}: no está en airports.csv"
    return f"{code}: coordenadas inválidas ({ref.latitude!r}, {ref.longitude!r})"


def select_top_airports(
    origin_counts: Mapping[str | None, int],
    airports: Mapping[str, AirportRef],
    n: int | None,
    overrides: Mapping[str, CoordinateOverride] | None = None,
) -> Selection:
    """Los n orígenes IATA con más vuelos (n=None: todos), con coordenadas validadas."""
    if n is not None and n < 1:
        raise ValueError("n debe ser >= 1, o None para todos")
    iata_counts, _ = split_origins(origin_counts)
    if n is not None and len(iata_counts) < n:
        raise ValueError(f"Se pidieron {n} aeropuertos y solo hay {len(iata_counts)} orígenes IATA")

    ordered = sorted(iata_counts.items(), key=lambda kv: (-kv[1], kv[0]))
    candidates = ordered if n is None else ordered[:n]

    chosen: list[tuple[str, int, AirportRef | None, float, float, str]] = []
    problems: list[str] = []
    for code, flights in candidates:
        ref = airports.get(code)
        resolved = resolve_coordinates(code, ref, overrides or {})
        if isinstance(resolved, str):
            problems.append(resolved)
            continue
        lat, lon, source = resolved
        chosen.append((code, flights, ref, lat, lon, source))

    if problems and n is not None:
        raise ValueError("Aeropuertos elegidos sin coordenadas utilizables: " + "; ".join(problems))

    ranked = [
        RankedAirport(rank, code, ref.name if ref else None, lat, lon, flights, source)
        for rank, (code, flights, ref, lat, lon, source) in enumerate(chosen, start=1)
    ]
    return Selection(ranked, problems)


# --- Spark -------------------------------------------------------------------

def build_weather_airports(
    spark: Any,
    *,
    catalog: str,
    bronze_schema: str,
    silver_schema: str,
    n: int | None,
    overrides: Mapping[str, CoordinateOverride] | None = None,
    table: str = WEATHER_AIRPORTS_TABLE,
    write: bool = True,
) -> tuple[Selection, ExcludedOrigins]:
    """Calcula el ranking desde bronze y, si write, lo guarda (reemplazo total) en silver."""
    from pyspark.sql import functions as F

    counts_rows = (
        spark.table(f"{catalog}.{bronze_schema}.flights")
        .groupBy("ORIGIN_AIRPORT")
        .count()
        .collect()
    )
    origin_counts = {r["ORIGIN_AIRPORT"]: int(r["count"]) for r in counts_rows}

    airport_rows = (
        spark.table(f"{catalog}.{bronze_schema}.airports")
        .select("IATA_CODE", "AIRPORT", "LATITUDE", "LONGITUDE")
        .collect()
    )
    airports = {
        r["IATA_CODE"]: AirportRef(r["AIRPORT"], r["LATITUDE"], r["LONGITUDE"]) for r in airport_rows
    }

    selection = select_top_airports(origin_counts, airports, n, overrides)
    _, excluded = split_origins(origin_counts)
    if not write:
        return selection, excluded

    (
        spark.createDataFrame(
            [
                (a.rank, a.iata_code, a.name, a.latitude, a.longitude, a.flights, a.coordinates_source)
                for a in selection.airports
            ],
            "rank int, iata_code string, airport string, latitude double, longitude double, "
            "flights long, coordinates_source string",
        )
        .withColumn("calculated_at", F.current_timestamp())
        .write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(f"{catalog}.{silver_schema}.{table}")
    )
    return selection, excluded
