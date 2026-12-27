"""Settings: one TOML file for the pipeline, environment variables for secrets.

The [cube], [source] and [storage_options] tables have the same meaning as in fcicube.
${NAME} inside the file is replaced by the environment variable NAME (fcicube does this for us).
"""

from __future__ import annotations

import hashlib
import json
import os
from dataclasses import dataclass, field
from pathlib import Path

import fcicube.config

DEFAULT_REGIONS = Path(__file__).parent / "data" / "greece_regions.geojson"


@dataclass(frozen=True)
class Thresholds:
    """Pixel thresholds. Changing one changes `version`, so old slots are computed again."""

    cold_bt_k: float = 240.0  # cold cloud top
    deep_bt_k: float = 225.0  # very cold cloud top (deep cloud)

    @property
    def version(self) -> str:
        text = json.dumps([1, self.cold_bt_k, self.deep_bt_k])  # 1 = version of the algorithm in stats.py
        return hashlib.sha256(text.encode()).hexdigest()[:10]


@dataclass
class Settings:
    cube: dict
    lake: str
    source: dict = field(default_factory=dict)
    storage_options: dict = field(default_factory=dict)
    regions: str = str(DEFAULT_REGIONS)
    thresholds: Thresholds = field(default_factory=Thresholds)
    # ingest
    latency_minutes: float = 20
    lookback_hours: float = 6
    max_per_run: int = 12
    download_workers: int = 8
    # operations
    retention_days: int = 0  # 0 = keep all slots of the cube
    max_lag_minutes: float = 90
    min_completeness: float = 0.9

    @classmethod
    def load(cls, path: str | Path | None = None) -> Settings:
        path = path or os.environ.get("MTGFLOW_CONFIG")
        if not path:
            raise SystemExit("no config file: use -c FILE or set MTGFLOW_CONFIG")
        raw = fcicube.config.load(path)
        options = {k: v for k, v in raw.get("storage_options", {}).items() if v != ""}
        return cls(
            cube=raw["cube"],
            lake=raw["lake"]["url"].rstrip("/"),
            source=raw.get("source", {}),
            storage_options=options,
            thresholds=Thresholds(**raw.get("thresholds", {})),
            **raw.get("ingest", {}),
            **raw.get("operations", {}),
            **({"regions": raw["regions"]["file"]} if raw.get("regions", {}).get("file") else {}),
        )


def warehouse_params() -> dict:
    """Connection to Postgres. dbt reads the same variables (dbt/profiles.yml)."""
    return {
        "host": os.environ.get("WAREHOUSE_HOST", "localhost"),
        "port": int(os.environ.get("WAREHOUSE_PORT", "5432")),
        "user": os.environ.get("WAREHOUSE_USER", "mtg"),
        "password": os.environ.get("WAREHOUSE_PASSWORD", "mtg"),
        "dbname": os.environ.get("WAREHOUSE_DB", "mtg"),
    }
