"""Cliente de Open-Meteo (archivo histórico ERA5) y lógica pura alrededor.

Solo fetch_json hace I/O; el resto es cálculo puro y se testea sin red.

Costo: la fórmula de peso del blog de Open-Meteo (2023) es una cota superior y pudo cambiar,
por eso el pipeline calcula el costo antes de pedir y corta si no entra en el presupuesto.

Zona horaria: con timezone=auto, "time" viene en hora LOCAL del aeropuerto. Por eso cada fila
conserva utc_offset_seconds para poder unirla con la hora de salida en UTC.
Precipitación y nieve son la suma de la hora anterior: al unir con la salida, tenerlo en cuenta.
"""

from __future__ import annotations

import json
import time
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from typing import Any

RETRYABLE_STATUS = frozenset({429, 500, 502, 503, 504})


@dataclass(frozen=True)
class Airport:
    iata_code: str
    latitude: float
    longitude: float


def estimate_weight(n_locations: int, n_days: int, n_variables: int) -> float:
    """peso = n_ubicaciones × (n_días / 14) × (n_variables / 10). Es una cota superior."""
    if n_locations < 0 or n_days < 0 or n_variables < 0:
        raise ValueError("Las cantidades no pueden ser negativas")
    return n_locations * (n_days / 14) * (n_variables / 10)


def check_daily_budget(planned_weight: float, daily_budget: float) -> None:
    if planned_weight > daily_budget:
        raise RuntimeError(
            f"La corrida necesita ~{planned_weight:.0f} de peso y el presupuesto diario es {daily_budget:.0f}"
        )


def build_query_params(
    airports: Sequence[Airport],
    start_date: str,
    end_date: str,
    variables: Sequence[str],
    timezone: str = "auto",
) -> dict[str, str]:
    """Parámetros de una sola llamada con varias coordenadas; el orden de la respuesta sigue este orden."""
    if not airports:
        raise ValueError("No hay aeropuertos para pedir clima")
    return {
        "latitude": ",".join(f"{a.latitude:.4f}" for a in airports),
        "longitude": ",".join(f"{a.longitude:.4f}" for a in airports),
        "start_date": start_date,
        "end_date": end_date,
        "hourly": ",".join(variables),
        "timezone": timezone,
    }


def build_url(base_url: str, params: Mapping[str, str]) -> str:
    return f"{base_url}?{urllib.parse.urlencode(params)}"


def pair_with_airports(
    payload: dict[str, Any] | list[dict[str, Any]],
    airports: Sequence[Airport],
) -> list[tuple[Airport, dict[str, Any]]]:
    """Open-Meteo devuelve un objeto si se pide 1 ubicación y una lista si se piden varias, en el mismo orden."""
    items = payload if isinstance(payload, list) else [payload]
    if len(items) != len(airports):
        raise ValueError(
            f"La API devolvió {len(items)} ubicaciones para {len(airports)} aeropuertos pedidos"
        )
    return list(zip(airports, items, strict=True))


def hourly_rows(airport: Airport, item: Mapping[str, Any]) -> list[dict[str, Any]]:
    """Aplana el bloque horario de un aeropuerto: una fila por hora."""
    hourly = item["hourly"]
    times = hourly["time"]
    variables = [k for k in hourly if k != "time"]
    for var in variables:
        if len(hourly[var]) != len(times):
            raise ValueError(
                f"{airport.iata_code}: '{var}' tiene {len(hourly[var])} valores "
                f"y 'time' tiene {len(times)}"
            )
    offset = item.get("utc_offset_seconds")
    return [
        {
            "iata_code": airport.iata_code,
            "time_local": t,
            "utc_offset_seconds": offset,
            **{var: hourly[var][i] for var in variables},
        }
        for i, t in enumerate(times)
    ]


def fetch_json(
    url: str,
    *,
    max_retries: int = 5,
    backoff_seconds: float = 2.0,
    timeout: float = 60.0,
    opener: Callable[[str], bytes | str] | None = None,
) -> dict[str, Any] | list[dict[str, Any]]:
    """GET con reintentos ante 429 y 5xx. Respeta Retry-After si viene numérico."""
    get = opener or (lambda u: urllib.request.urlopen(u, timeout=timeout).read())
    for attempt in range(max_retries + 1):
        try:
            return json.loads(get(url))
        except urllib.error.HTTPError as err:
            if err.code not in RETRYABLE_STATUS or attempt == max_retries:
                raise
            time.sleep(_retry_delay(err, attempt, backoff_seconds))
    raise RuntimeError("inalcanzable: el bucle de reintentos siempre retorna o lanza")


def _retry_delay(err: urllib.error.HTTPError, attempt: int, backoff_seconds: float) -> float:
    retry_after = err.headers.get("Retry-After") if err.headers is not None else None
    if retry_after and retry_after.isdigit():
        return float(retry_after)
    return backoff_seconds * 2**attempt
