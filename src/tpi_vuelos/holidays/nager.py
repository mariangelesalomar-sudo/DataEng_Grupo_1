"""Cliente de la API de Nager.Date: feriados públicos por país y año (F3, opcional).

GET {base_url}/{año}/{país} devuelve una lista JSON con un objeto por feriado:
    {"date": "2015-07-03", "localName": "Independence Day", "name": "Independence Day",
     "countryCode": "US", "fixed": false, "global": true, "counties": null,
     "launchYear": null, "types": ["Public"]}
- "global": true si rige en todo el país; si es false, "counties" lista los estados (p. ej. "US-CA").
- Es gratis y sin API key. Una llamada trae un año completo (unos 10 a 15 feriados en EE.UU.).

Para las llamadas se reusa fetch_json del clima (reintentos ante 429, 5xx y cortes de red).
Fuente: https://date.nager.at (API v3).
"""

from __future__ import annotations

from collections.abc import Iterable
from datetime import date
from typing import Any

F3_SOURCE = "F3-nager-date-public-holidays"

# Campos mínimos que tiene que traer cada feriado para que la respuesta se considere válida
REQUIRED_FIELDS = ("date", "name")


def build_url(base_url: str, year: int, country_code: str) -> str:
    return f"{base_url.rstrip('/')}/{int(year)}/{country_code.upper()}"


def years_for_range(start: date, end: date, extra_before: int = 0, extra_after: int = 0) -> list[int]:
    """Años a pedir para cubrir [start, end], más los años extra de cada lado.

    Los extra sirven para que el feriado más cercano a un vuelo de principios de enero o de fines
    de diciembre exista en la tabla (puede ser del año anterior o del siguiente).
    """
    if start > end:
        raise ValueError(f"start_date {start} es posterior a end_date {end}")
    if extra_before < 0 or extra_after < 0:
        raise ValueError("Los años extra no pueden ser negativos")
    return list(range(start.year - extra_before, end.year + extra_after + 1))


def plan_years(years: Iterable[int], loaded: Iterable[int], force_reload: bool = False) -> list[int]:
    """Los años que hay que pedir: todos si force_reload, si no solo los que no están en bronze."""
    already = set() if force_reload else set(loaded)
    return [y for y in years if y not in already]


def validate_payload(payload: Any, year: int, country_code: str) -> list[dict[str, Any]]:
    """Comprueba que la respuesta sea una lista de feriados con fecha y nombre. Si no, ValueError.

    No transforma nada: bronze guarda la respuesta tal cual. Solo evita guardar como válida una
    respuesta que no es lo que esperamos (por ejemplo, un objeto de error de la API).
    """
    where = f"{country_code} {year}"
    if not isinstance(payload, list):
        raise ValueError(f"{where}: se esperaba una lista de feriados y llegó {type(payload).__name__}")
    if not payload:
        raise ValueError(f"{where}: la API devolvió una lista vacía")
    for i, item in enumerate(payload):
        if not isinstance(item, dict):
            raise ValueError(f"{where}: el elemento {i} no es un objeto")
        missing = [f for f in REQUIRED_FIELDS if not item.get(f)]
        if missing:
            raise ValueError(f"{where}: el elemento {i} no trae {', '.join(missing)}")
    return payload
