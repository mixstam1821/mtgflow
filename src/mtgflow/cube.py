"""Everything that touches the fcicube datacube: create, ingest, delete old slots."""

from __future__ import annotations

import logging
import tempfile
from datetime import UTC, datetime, timedelta
from pathlib import Path

import numpy as np
from fcicube import testing
from fcicube.cube import FILL, Cube, CubeConfig
from fcicube.pipeline import ingest as ingest_range
from fcicube.sources import LocalSource, make_source
from fcicube.watch import WatchConfig, run_once

from .settings import Settings

log = logging.getLogger("mtgflow")

# One fixed name. Inside Airflow, the pool "fcicube_writer" (1 slot) lets one task write at a time.
# This lease protects the cube from writers outside Airflow, e.g. a running `fcicube watch`.
# The name is fixed so that a retry after a crash can continue at once.
WRITER = "mtgflow"
LEASE_SECONDS = 3600


class LockedError(RuntimeError):
    pass


class DemoProduct:
    """A synthetic repeat cycle, written to a temporary folder only when it is needed."""

    def __init__(self, start: datetime, channels: list[str], factor: int, seed: int):
        self.id = f"DEMO-{start:%Y%m%dT%H%M%S}"
        self.start, self.end = start, start + timedelta(minutes=10)
        self._channels, self._factor, self._seed = channels, factor, seed
        self._tmp = self._product = None

    def _make(self):
        if self._product is None:
            self._tmp = tempfile.TemporaryDirectory(prefix="mtgflow-demo-")
            folder = testing.make_product(
                self._tmp.name,
                self.start,
                factor=self._factor,
                channels=self._channels,
                seed=self._seed,
                as_zip=False,
            )
            self._product = LocalSource([folder]).products[0]
        return self._product

    def entries(self) -> list[str]:
        return self._make().entries()

    def fetch(self, entry: str, dest_dir: Path) -> Path:
        return self._make().fetch(entry, dest_dir)


class DemoSource:
    """Synthetic products for any time range: the whole pipeline runs without a EUMETSAT account."""

    def __init__(self, channels: list[str], factor: int = 8, seed: int = 194):
        # seed 194 is a scene with storms over Greece during more than half of the day
        self.channels, self.factor, self.seed = channels, factor, seed

    def search(self, start: datetime, end: datetime) -> list[DemoProduct]:
        t = start.replace(minute=start.minute // 10 * 10, second=0, microsecond=0)
        if t < start:
            t += timedelta(minutes=10)
        out = []
        while t <= end:
            out.append(DemoProduct(t, self.channels, self.factor, self.seed))
            t += timedelta(minutes=10)
        return out


def get_source(s: Settings, config: CubeConfig):
    if s.source.get("type") == "demo":
        return DemoSource(config.channels, int(s.source.get("factor", 8)))
    return make_source(s.source)


def create(s: Settings) -> Cube:
    """Creates the cube if it does not exist. `start` can be a time, "today" or "yesterday" (00:00 UTC)."""
    c = dict(s.cube)
    url = c.pop("store")
    days_ago = {"today": 0, "yesterday": 1}.get(c.get("start"))
    if days_ago is not None:
        c["start"] = (datetime.now(UTC) - timedelta(days=days_ago)).strftime("%Y-%m-%dT00:00:00Z")
    config = CubeConfig(**c)
    missing = {"wv_63", "ir_105"} - set(config.channels)
    if missing:
        raise SystemExit(f"[cube] channels must include {sorted(missing)}: the statistics need them")
    return Cube.create(url, config, s.storage_options, exist_ok=True)


def open_cube(s: Settings, mode: str = "r") -> Cube:
    return Cube.open(s.cube["store"], s.storage_options, mode=mode)


class writer:
    """`with writer(settings) as cube:` opens the cube for writing and holds the lease."""

    def __init__(self, s: Settings):
        self.s = s

    def __enter__(self) -> Cube:
        self.cube = open_cube(self.s, mode="r+")
        if not self.cube.lock(WRITER, ttl_s=LEASE_SECONDS):
            raise LockedError(f"another program is writing to {self.cube.url} (is `fcicube watch` running?)")
        return self.cube

    def __exit__(self, *exc):
        self.cube.unlock(WRITER)


def ingest_latest(s: Settings, now: datetime | None = None) -> dict:
    """Ingests what is new and fills gaps of the last hours. Safe to run at any time, any number of times."""
    wc = WatchConfig(
        latency_minutes=s.latency_minutes,
        backfill_hours=s.lookback_hours,
        max_per_run=s.max_per_run,
        workers=s.download_workers,
    )
    with writer(s) as cube:
        status = run_once(cube, get_source(s, cube.config), wc, now=now)
    return {
        "ingested": len(status["ingested"]),
        "failed": [f"{f['product']}: {f['message']}" for f in status["failed"]],
    }


def ingest_between(s: Settings, start: datetime, end: datetime, overwrite: bool = False) -> dict:
    """Ingests a fixed time range [start, end). Used by the backfill DAG."""
    with writer(s) as cube:
        if start < cube.config.t0:
            raise SystemExit(f"{start:%Y-%m-%dT%H:%MZ} is before the start of the cube ({cube.config.start})")
        end = end - timedelta(seconds=1)  # fcicube includes the end time, we do not
        results = ingest_range(
            cube, get_source(s, cube.config), start, end, workers=s.download_workers, overwrite=overwrite
        )
    return {
        "ingested": sum(r.status == "ingested" for r in results),
        "failed": [f"{r.product}: {r.message}" for r in results if r.status == "failed"],
    }


def delete_slots(s: Settings, slots: list[int]) -> int:
    """Frees the storage of slots. The flag goes first, so readers never see a half-deleted slot."""
    if not slots:
        return 0
    with writer(s) as cube:
        available = cube.available()
        slots = [k for k in slots if k < len(available) and available[k]]
        for group in cube.config.groups():
            for k in slots:
                cube.root[group]["available"][k] = 0
        for group in cube.config.groups():
            for channel in cube.config.channels_of(group):
                array = cube.root[group][channel]
                empty = np.full(array.shape[1:], FILL, dtype=array.dtype)
                for k in slots:
                    array[k] = empty  # zarr removes the object when every value is the fill value
        for k in slots:
            record = f"{cube.path}/{cube.MANIFEST}/{k:08d}.json"
            if cube.fs.exists(record):
                cube.fs.rm_file(record)
    return len(slots)
