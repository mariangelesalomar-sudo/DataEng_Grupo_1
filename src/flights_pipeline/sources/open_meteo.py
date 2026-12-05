"""Cliente de Open-Meteo Historical Weather API (sin Spark, testeable localmente).

Fuente: Zippenfenig, P. (2023). Open-Meteo.com Weather API.
Datos ERA5: Copernicus Climate Change Service (C3S).
"""

from __future__ import annotations

import calendar
import json
import math
import time
from dataclasses import dataclass
from datetime import date
from typing import Any, Callable, Iterator, Sequence


@dataclass(frozen=True)
class Airport:
    code: str
    latitude: float
    longitude: float


@dataclass(frozen=True)
class WeatherRequest:
    """Una llamada: varios aeropuertos, un período (un mes)."""

    airports: tuple[Airport, ...]
    start_date: date
    end_date: date
    variables: tuple[str, ...]

    @property
    def n_days(self) -> int:
        return (self.end_date - self.start_date).days + 1

    @property
    def weight(self) -> float:
        return request_weight(len(self.airports), self.n_days, len(self.variables))

    def params(self) -> dict[str, str]:
        return {
            "latitude": ",".join(f"{a.latitude:.4f}" for a in self.airports),
            "longitude": ",".join(f"{a.longitude:.4f}" for a in self.airports),
            "start_date": self.start_date.isoformat(),
            "end_date": self.end_date.isoformat(),
            "hourly": ",".join(self.variables),
            "timezone": "auto",
        }


def request_weight(n_locations: int, n_days: int, n_variables: int) -> float:
    """Peso de una llamada según el blog de Open-Meteo (2023), como cota superior.

    peso = n_ubicaciones * max(1, n_días/14) * max(1, n_variables/10)

    La consigna aplica la fórmula literal (6 variables -> factor 0,6; ≈15,6 por
    aeropuerto-año). Acá usamos max(1, ·) porque una ubicación nunca pesa menos
    de 1 llamada: da ≈26,1 por aeropuerto-año, una estimación más conservadora.
    """
    return n_locations * max(1.0, n_days / 14) * max(1.0, n_variables / 10)


def month_periods(start: date, end: date) -> list[tuple[date, date]]:
    """Corta [start, end] en meses calendario (el último y el primero pueden ser parciales)."""
    periods = []
    current = start
    while current <= end:
        last_day = date(current.year, current.month, calendar.monthrange(current.year, current.month)[1])
        period_end = min(last_day, end)
        periods.append((current, period_end))
        current = date.fromordinal(period_end.toordinal() + 1)
    return periods


def chunked(items: Sequence[Any], size: int) -> Iterator[tuple[Any, ...]]:
    for i in range(0, len(items), size):
        yield tuple(items[i : i + size])


def plan_requests(
    airports: Sequence[Airport],
    start: date,
    end: date,
    variables: Sequence[str],
    locations_per_request: int,
    already_loaded: set[tuple[str, date, date]] | None = None,
) -> list[WeatherRequest]:
    """Arma las llamadas por mes y por grupo de aeropuertos.

    Omite los pares (aeropuerto, mes) ya cargados para no gastar cuota al re-ejecutar.
    """
    already_loaded = already_loaded or set()
    requests_: list[WeatherRequest] = []
    for p_start, p_end in month_periods(start, end):
        pending = [a for a in airports if (a.code, p_start, p_end) not in already_loaded]
        for group in chunked(pending, locations_per_request):
            requests_.append(WeatherRequest(group, p_start, p_end, tuple(variables)))
    return requests_


def total_weight(requests_: Sequence[WeatherRequest]) -> float:
    return sum(r.weight for r in requests_)


def split_response(payload: Any, airports: Sequence[Airport]) -> list[tuple[Airport, dict]]:
    """La API devuelve un objeto para una ubicación y una lista para varias, en el mismo orden."""
    items = payload if isinstance(payload, list) else [payload]
    if len(items) != len(airports):
        raise ValueError(f"Se esperaban {len(airports)} ubicaciones y llegaron {len(items)}")
    for item in items:
        if not isinstance(item, dict) or "hourly" not in item:
            raise ValueError(f"Respuesta sin bloque 'hourly': {json.dumps(item)[:300]}")
    return list(zip(airports, items))


class WeightRateLimiter:
    """Mantiene el peso consumido por debajo de un máximo por ventana de 60 s."""

    def __init__(
        self,
        max_weight_per_minute: float,
        clock: Callable[[], float] = time.monotonic,
        sleep: Callable[[float], None] = time.sleep,
    ):
        self.max_weight = max_weight_per_minute
        self.clock = clock
        self.sleep = sleep
        self._events: list[tuple[float, float]] = []

    def _used(self, now: float) -> float:
        self._events = [(t, w) for t, w in self._events if now - t < 60]
        return sum(w for _, w in self._events)

    def acquire(self, weight: float) -> None:
        weight = min(weight, self.max_weight)
        now = self.clock()
        while self._used(now) + weight > self.max_weight:
            oldest = self._events[0][0]
            self.sleep(max(0.0, 60 - (now - oldest)) + 0.5)
            now = self.clock()
        self._events.append((now, weight))


def estimate_daily_quota_share(weight: float, daily_limit: int = 10_000) -> float:
    return weight / daily_limit


def describe_plan(requests_: Sequence[WeatherRequest]) -> str:
    w = total_weight(requests_)
    n_loc = len({a.code for r in requests_ for a in r.airports})
    return (
        f"{len(requests_)} llamadas HTTP, {n_loc} aeropuertos, peso estimado {w:.1f} "
        f"({estimate_daily_quota_share(w):.1%} del límite diario), "
        f"mínimo {math.ceil(w / 600)} min por el límite de 600/min"
    )
