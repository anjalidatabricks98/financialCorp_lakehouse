"""Names, paths and YAML configuration shared by all layers.

Naming conventions live here so that no notebook or module builds a table name by hand.
"""
import os
from pathlib import Path

import yaml

# <repo>/src/lakehouse/config.py -> parents[2] is the repo root (works from the deployed bundle files too)
ROOT = Path(__file__).resolve().parents[2]
CONFIG_DIR = Path(os.environ.get("LAKEHOUSE_CONFIG_DIR", ROOT / "configs"))

MODE_TAG = "batch"   # keeps checkpoint and schema folders of batch runs apart from any streaming demo


def load_yaml(name: str) -> dict:
    with open(CONFIG_DIR / name) as f:
        return yaml.safe_load(f)


# ---------- table and path names ----------
def volume_path(catalog: str) -> str:
    return f"/Volumes/{catalog}/bronze/raw"


def bronze_table(catalog: str, source: str) -> str:
    return f"{catalog}.bronze.bronze_{source}"


def quarantine_table(catalog: str, source: str) -> str:
    return f"{catalog}.bronze.{source}_quarantine"


def silver_table(catalog: str, entity: str) -> str:
    return f"{catalog}.silver.streaming_silver_{entity}"


def gold_table(catalog: str, name: str) -> str:
    return f"{catalog}.gold.{name}"


def silver_checkpoint(catalog: str, entity: str) -> str:
    return f"/Volumes/{catalog}/silver/checkpoints/streaming_silver_{entity}_{MODE_TAG}"


# ---------- YAML-backed settings ----------
def bronze_settings() -> dict:
    return load_yaml("sources.yml")["bronze"]


def bronze_source(source: str) -> dict:
    sources = bronze_settings()["sources"]
    if source not in sources:
        raise ValueError(f"Unknown source '{source}'. Known sources: {sorted(sources)}")
    return sources[source]


def silver_entity(entity: str) -> dict:
    entities = load_yaml("sources.yml")["silver"]
    if entity not in entities:
        raise ValueError(f"Unknown entity '{entity}'. Known entities: {sorted(entities)}")
    return entities[entity]
