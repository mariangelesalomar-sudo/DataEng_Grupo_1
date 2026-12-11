"""Configuración del pipeline: un TOML versionado y overrides por parámetro del Job.

Los overrides usan claves con punto ("environment.catalog") y solo pueden tocar claves que ya
existen, así un typo falla en vez de pasar en silencio. Los parámetros de un Job llegan como
string: quien los usa los convierte al tipo que necesita.
"""

from __future__ import annotations

import tomllib
from collections.abc import Mapping
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parents[2]
DEFAULT_CONFIG_PATH = REPO_ROOT / "config" / "base.toml"


def load_config(
    path: str | Path = DEFAULT_CONFIG_PATH,
    overrides: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    with open(path, "rb") as f:
        cfg: dict[str, Any] = tomllib.load(f)
    for dotted_key, value in (overrides or {}).items():
        set_existing(cfg, dotted_key, value)
    return cfg


def set_existing(cfg: dict[str, Any], dotted_key: str, value: Any) -> None:
    """Reemplaza el valor de una clave existente. Falla si la sección o la clave no existen."""
    *parents, leaf = dotted_key.split(".")
    node = cfg
    for key in parents:
        child = node.get(key)
        if not isinstance(child, dict):
            raise KeyError(f"No existe la sección '{key}' al buscar {dotted_key!r}")
        node = child
    if leaf not in node:
        raise KeyError(f"No existe la clave {dotted_key!r} en la configuración")
    node[leaf] = value
