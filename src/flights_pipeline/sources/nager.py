"""Cliente de Nager.Date (feriados públicos). Fuente opcional F3."""

from __future__ import annotations

from typing import Any


def holidays_url(template: str, year: int) -> str:
    return template.format(year=year)


def validate_holidays(payload: Any) -> list[dict]:
    if not isinstance(payload, list):
        raise ValueError("Nager.Date debería devolver una lista de feriados")
    for item in payload:
        if not isinstance(item, dict) or "date" not in item:
            raise ValueError(f"Feriado sin fecha: {item!r}"[:300])
    return payload
