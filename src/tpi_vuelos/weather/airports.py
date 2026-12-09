"""Universo de aeropuertos con clima: los N aeropuertos de origen con más vuelos.

Decisiones:
- El ranking se calcula sobre todo flights (no sobre el rango de la corrida), para que la lista
  no cambie entre corridas y no haya que pedir clima de aeropuertos nuevos.
- Solo cuentan los códigos IATA (3 letras). En octubre de 2015 ORIGIN_AIRPORT viene como número
  de 5 dígitos (ID de aeropuerto de BTS): esas filas no entran al ranking y se informan aparte.
- Empates: a igual cantidad de vuelos, desempata el código IATA (orden alfabético), así el
  resultado es determinístico.
- Si alguno de los elegidos no está en airports.csv o no tiene coordenadas válidas, se corta con
  error: no se le pide clima a la API sin coordenadas.

select_top_airports es lógica pura (se testea sin Spark). build_weather_airports corre en
Databricks: Spark solo agrega (quedan ~600 filas) y el resto se resuelve en Python.
"""

from __future__ import annotations

import re
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

from .open_meteo import Airport

WEATHER_AIRPORTS_TABLE = "weather_airports"
_IATA = re.compile(r"^[A-Z]{3}$")


@dataclass(frozen=True)
class AirportRef:
    """Fila de airports.csv tal como viene de bronze (todo texto)."""

    name: str | None
    latitude: str | None
    longitude: str | None


@dataclass(frozen=True)
class RankedAirport:
    rank: int
    iata_code: str
    name: str | None
    latitude: float
    longitude: float
    flights: int

    def to_airport(self) -> Airport:
        return Airport(self.iata_code, self.latitude, self.longitude)


@dataclass(frozen=True)
class ExcludedOrigins:
    """Lo que no entra al ranking por no ser código IATA (p. ej. los numéricos de octubre)."""

    codes: int
    flights: int


def is_iata(code: str | None) -> bool:
    return bool(code) and bool(_IATA.match(code))


def split_origins(origin_counts: Mapping[str | None, int]) -> tuple[dict[str, int], ExcludedOrigins]:
    """Separa los códigos IATA de los que no lo son (numéricos, vacíos, nulos)."""
    iata = {c: n for c, n in origin_counts.items() if is_iata(c)}
    others = {c: n for c, n in origin_counts.items() if not is_iata(c)}
    return iata, ExcludedOrigins(codes=len(others), flights=sum(others.values()))


def _parse_coordinate(value: str | None, low: float, high: float) -> float | None:
    try:
        x = float(value) if value is not None else None
    except ValueError:
        return None
    return x if x is not None and low <= x <= high else None


def select_top_airports(
    origin_counts: Mapping[str | None, int],
    airports: Mapping[str, AirportRef],
    n: int,
) -> list[RankedAirport]:
    """Los n orígenes IATA con más vuelos, con coordenadas validadas."""
    if n < 1:
        raise ValueError("n debe ser >= 1")
    iata_counts, _ = split_origins(origin_counts)
    if len(iata_counts) < n:
        raise ValueError(f"Se pidieron {n} aeropuertos y solo hay {len(iata_counts)} orígenes IATA")

    top = sorted(iata_counts.items(), key=lambda kv: (-kv[1], kv[0]))[:n]

    ranked: list[RankedAirport] = []
    problems: list[str] = []
    for rank, (code, flights) in enumerate(top, start=1):
        ref = airports.get(code)
        if ref is None:
            problems.append(f"{code}: no está en airports.csv")
            continue
        lat = _parse_coordinate(ref.latitude, -90.0, 90.0)
        lon = _parse_coordinate(ref.longitude, -180.0, 180.0)
        if lat is None or lon is None:
            problems.append(f"{code}: coordenadas inválidas ({ref.latitude!r}, {ref.longitude!r})")
            continue
        ranked.append(RankedAirport(rank, code, ref.name, lat, lon, flights))

    if problems:
        raise ValueError("Aeropuertos elegidos sin coordenadas utilizables: " + "; ".join(problems))
    return ranked


# --- Spark -------------------------------------------------------------------

def build_weather_airports(
    spark: Any,
    *,
    catalog: str,
    bronze_schema: str,
    silver_schema: str,
    n: int,
    table: str = WEATHER_AIRPORTS_TABLE,
    write: bool = True,
) -> tuple[list[RankedAirport], ExcludedOrigins]:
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

    ranked = select_top_airports(origin_counts, airports, n)
    _, excluded = split_origins(origin_counts)
    if not write:
        return ranked, excluded

    (
        spark.createDataFrame(
            [(a.rank, a.iata_code, a.name, a.latitude, a.longitude, a.flights) for a in ranked],
            "rank int, iata_code string, airport string, latitude double, longitude double, flights long",
        )
        .withColumn("calculated_at", F.current_timestamp())
        .write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(f"{catalog}.{silver_schema}.{table}")
    )
    return ranked, excluded
