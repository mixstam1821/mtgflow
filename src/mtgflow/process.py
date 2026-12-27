"""Cube -> statistics -> lake and warehouse, for every slot that is not done yet."""

from __future__ import annotations

import logging
from datetime import UTC, datetime, timedelta

import numpy as np
import pandas as pd
import psycopg
from fcicube.cube import utc

from . import cube as cubes
from . import regions as reg
from . import warehouse
from .lake import Lake
from .settings import Settings
from .stats import region_rows

log = logging.getLogger("mtgflow")


def process(
    s: Settings,
    conn: psycopg.Connection,
    start: datetime | None = None,
    end: datetime | None = None,
    force: bool = False,
) -> dict:
    """Compares the cube with the warehouse and computes what is missing.

    There is no "last processed time" to keep, so late slots and backfills need no special case.
    `force` computes slots again even if they are done (e.g. after a re-ingest).
    """
    cube = cubes.open_cube(s)
    if not cube.initialized(reg.GROUP):
        return {"processed": 0}
    times = [(int(k), cube.config.time_of(int(k))) for k in np.flatnonzero(cube.available())]
    done = set() if force else warehouse.processed_slots(conn, s.thresholds.version)
    todo = [(k, t) for k, t in times if t not in done and (not start or t >= start) and (not end or t < end)]
    if not todo:
        return {"processed": 0}

    regions = reg.load(s.regions)
    pixels = reg.pixel_index(cube, regions)
    empty = [r.name for r in regions if pixels[r.id].size == 0]
    if len(empty) == len(regions):
        raise SystemExit("no region has a pixel in the cube: check [cube] bbox and the regions file")
    if empty:
        log.warning("regions without any pixel in the cube, skipped: %s", ", ".join(empty))

    ds = cube.dataset(reg.GROUP)
    lake = Lake(s.lake, s.storage_options)
    for k, t in todo:
        record = cube.get_json(f"{cube.MANIFEST}/{k:08d}.json")
        slot = {
            "slot_time": t,
            "cube_slot": k,
            "product_id": record["product"],
            "ingested_at": utc(record["ingested"]),
            "scan_end": utc(record["scan_end"]),
            "bytes_downloaded": record["bytes_downloaded"],
            "ingest_seconds": record["seconds"],
            "chunks_downloaded": record["chunks_downloaded"],
            "chunks_total": record["chunks_total"],
            "stats_version": s.thresholds.version,
            "computed_at": datetime.now(UTC),
        }
        rows = region_rows(ds, k, pixels, s.thresholds)
        # Lake first, warehouse second: the warehouse row means "done". After a crash in between,
        # the next run writes the same lake file again.
        lake.write_slot(slot, rows)
        warehouse.save_slot(conn, slot, rows)
        log.info("processed %s (%d regions)", f"{t:%Y-%m-%dT%H:%MZ}", len(rows))
    return {"processed": len(todo), "first": todo[0][1].isoformat(), "last": todo[-1][1].isoformat()}


def restore(s: Settings, conn: psycopg.Connection) -> dict:
    """Fills an empty (or damaged) warehouse from the Parquet files, without touching the cube."""
    warehouse.save_regions(conn, reg.load(s.regions))
    lake = Lake(s.lake, s.storage_options)
    n = 0
    for day in lake.days():
        df = lake.read_day(day)
        df = df.astype(object).where(pd.notna(df), None)
        for _, group in df.groupby("slot_time"):
            rows = group.to_dict("records")
            warehouse.save_slot(conn, rows[0], rows)
            n += 1
    return {"restored": n}


def delete_old(s: Settings, conn: psycopg.Connection, now: datetime | None = None) -> dict:
    """Deletes cube slots older than retention_days, but only if their statistics are stored."""
    if s.retention_days <= 0:
        return {"deleted": 0, "note": "retention_days = 0: keep everything"}
    limit = (now or datetime.now(UTC)) - timedelta(days=s.retention_days)
    cube = cubes.open_cube(s)
    done = warehouse.processed_slots(conn, s.thresholds.version)
    old = [int(k) for k in np.flatnonzero(cube.available()) if cube.config.time_of(int(k)) < limit]
    ready = [k for k in old if cube.config.time_of(k) in done]
    return {"deleted": cubes.delete_slots(s, ready), "kept_not_processed": len(old) - len(ready)}
