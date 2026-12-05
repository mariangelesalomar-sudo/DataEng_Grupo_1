"""Trazabilidad de cada carga bronze: de dónde, cuándo y en qué lote.

El batch_id idealmente es el run_id del Job ({{job.run_id}}), así una corrida reparada
queda asociada a la misma corrida lógica.
"""

from __future__ import annotations

import uuid
from datetime import datetime, timezone

LINEAGE_COLUMNS = ("_source", "_source_file", "_batch_id", "_ingested_at")


def new_batch_id() -> str:
    return uuid.uuid4().hex


def lineage_values(
    source: str,
    source_file: str,
    batch_id: str,
    ingested_at: datetime | None = None,
) -> dict[str, str]:
    if not batch_id:
        raise ValueError("batch_id no puede ser vacío")
    ts = ingested_at or datetime.now(timezone.utc)
    return {
        "_source": source,
        "_source_file": source_file,
        "_batch_id": batch_id,
        "_ingested_at": ts.isoformat(),
    }
