"""Configuración del pipeline: defaults de conf/pipeline.toml + parámetros del Job."""

from __future__ import annotations

import re
import tomllib
import uuid
from dataclasses import dataclass, field
from datetime import date
from pathlib import Path
from typing import Any, Mapping

REPO_ROOT = Path(__file__).resolve().parents[2]
DEFAULT_SETTINGS_PATH = REPO_ROOT / "conf" / "pipeline.toml"

# Parámetros que el Job pasa a cada tarea (widgets en los notebooks).
JOB_PARAMETERS = (
    "catalog",
    "start_date",
    "end_date",
    "top_n_airports",
    "force_reload",
    "fail_at_task",
    "run_id",
)

_IDENTIFIER = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


class InjectedFailure(RuntimeError):
    """Fallo provocado a propósito para demostrar el repair run del Job."""


def load_settings(path: Path | str | None = None) -> dict[str, Any]:
    with open(path or DEFAULT_SETTINGS_PATH, "rb") as fh:
        return tomllib.load(fh)


@dataclass(frozen=True)
class PipelineConfig:
    catalog: str
    start_date: date
    end_date: date
    top_n_airports: int
    run_id: str
    force_reload: bool = False
    fail_at_task: str = ""
    settings: dict[str, Any] = field(default_factory=dict, repr=False)

    def __post_init__(self) -> None:
        if not _IDENTIFIER.match(self.catalog):
            raise ValueError(f"Nombre de catálogo inválido: {self.catalog!r}")
        if self.start_date > self.end_date:
            raise ValueError(f"start_date {self.start_date} es posterior a end_date {self.end_date}")
        if self.top_n_airports < 1:
            raise ValueError("top_n_airports debe ser >= 1")

    # ------------------------------------------------------------------ build
    @classmethod
    def from_params(
        cls,
        params: Mapping[str, str | None],
        settings: dict[str, Any] | None = None,
    ) -> "PipelineConfig":
        """Combina los parámetros del Job (pueden venir vacíos) con los defaults."""
        settings = settings if settings is not None else load_settings()
        defaults = settings["pipeline"]

        def pick(name: str) -> str | None:
            value = params.get(name)
            return value.strip() if isinstance(value, str) and value.strip() else None

        return cls(
            catalog=pick("catalog") or defaults["catalog"],
            start_date=date.fromisoformat(pick("start_date") or defaults["start_date"]),
            end_date=date.fromisoformat(pick("end_date") or defaults["end_date"]),
            top_n_airports=int(pick("top_n_airports") or defaults["top_n_airports"]),
            run_id=pick("run_id") or f"manual-{uuid.uuid4().hex[:12]}",
            force_reload=(pick("force_reload") or "false").lower() in ("true", "1", "yes"),
            fail_at_task=pick("fail_at_task") or "",
            settings=settings,
        )

    @classmethod
    def from_widgets(cls, dbutils: Any) -> "PipelineConfig":
        """Lee los parámetros del Job desde los widgets del notebook."""
        params: dict[str, str] = {}
        for name in JOB_PARAMETERS:
            dbutils.widgets.text(name, "")
            params[name] = dbutils.widgets.get(name)
        return cls.from_params(params)

    # ---------------------------------------------------------------- helpers
    def table(self, schema: str, name: str) -> str:
        return f"{self.catalog}.{schema}.{name}"

    @property
    def landing_root(self) -> str:
        return f"/Volumes/{self.catalog}/bronze/landing"

    def landing_path(self, key: str, *parts: str) -> str:
        """Ruta dentro del volumen de landing, p. ej. landing_path('kaggle_dir', 'flights')."""
        return "/".join([self.landing_root, self.settings["landing"][key], *parts])

    @property
    def start_iso(self) -> str:
        return self.start_date.isoformat()

    @property
    def end_iso(self) -> str:
        return self.end_date.isoformat()

    def section(self, name: str) -> dict[str, Any]:
        return self.settings[name]

    def fail_if_requested(self, task_name: str) -> None:
        """Si el parámetro fail_at_task nombra esta tarea, falla (demo de repair run)."""
        if self.fail_at_task and self.fail_at_task == task_name:
            raise InjectedFailure(
                f"Fallo provocado en '{task_name}' (fail_at_task). "
                "Reparar la corrida con fail_at_task vacío."
            )
