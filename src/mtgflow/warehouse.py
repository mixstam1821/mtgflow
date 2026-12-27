"""Postgres: migrations, upserts, and the log of runs."""

from __future__ import annotations

from contextlib import contextmanager
from datetime import datetime
from importlib.resources import files

import psycopg
from psycopg.types.json import Jsonb

from .regions import Region
from .settings import warehouse_params

SLOT_COLUMNS = [
    "slot_time", "cube_slot", "product_id", "ingested_at", "scan_end", "bytes_downloaded",
    "ingest_seconds", "chunks_downloaded", "chunks_total", "stats_version", "computed_at",
]  # fmt: skip
STAT_COLUMNS = [
    "slot_time", "region_id", "pixels", "valid_fraction", "bt_min_k", "bt_mean_k",
    "cold_fraction", "deep_fraction", "overshoot_fraction", "computed_at",
]  # fmt: skip


def connect() -> psycopg.Connection:
    return psycopg.connect(**warehouse_params(), autocommit=True, options="-c timezone=UTC")


def migrate(conn: psycopg.Connection) -> list[str]:
    """Runs the files in sql/ that did not run yet, each in its own transaction."""
    with conn.transaction():
        conn.execute("select pg_advisory_xact_lock(727201)")  # two migrations at once would clash
        conn.execute(
            "create table if not exists public.schema_migrations "
            "(name text primary key, applied_at timestamptz not null default now())"
        )
        done = {r[0] for r in conn.execute("select name from public.schema_migrations")}
        new = []
        for f in sorted(files("mtgflow").joinpath("sql").iterdir(), key=lambda p: p.name):
            if f.name.endswith(".sql") and f.name not in done:
                conn.execute(f.read_text())
                conn.execute("insert into public.schema_migrations (name) values (%s)", [f.name])
                new.append(f.name)
    return new


def _upsert(table: str, columns: list[str], key: list[str]) -> str:
    updates = ", ".join(f"{c} = excluded.{c}" for c in columns if c not in key)
    return (
        f"insert into {table} ({', '.join(columns)}) values ({', '.join(f'%({c})s' for c in columns)}) "
        f"on conflict ({', '.join(key)}) do update set {updates}"
    )


def save_regions(conn: psycopg.Connection, regions: list[Region]) -> None:
    with conn.cursor() as cur:
        cur.executemany(
            "insert into raw.regions (region_id, name) values (%s, %s) "
            "on conflict (region_id) do update set name = excluded.name, updated_at = now()",
            [(r.id, r.name) for r in regions],
        )


def claim(conn: psycopg.Connection, cube_url: str) -> None:
    """One database holds the data of one cube. The first `init` decides which."""
    conn.execute("insert into raw.pipeline (cube_url) values (%s) on conflict do nothing", [cube_url])
    owner = conn.execute("select cube_url from raw.pipeline").fetchone()[0]
    if owner != cube_url:
        raise SystemExit(
            f"this database holds the data of {owner}, not of {cube_url}. "
            "Use another WAREHOUSE_DB, or start clean (docker compose down -v deletes everything)."
        )


def save_slot(conn: psycopg.Connection, slot: dict, rows: list[dict]) -> None:
    """Writes a slot and its statistics in one transaction. Running it twice changes nothing."""
    with conn.transaction(), conn.cursor() as cur:
        cur.execute(_upsert("raw.slots", SLOT_COLUMNS, ["slot_time"]), slot)
        cur.execute("delete from raw.region_stats where slot_time = %(slot_time)s", slot)
        cur.executemany(
            _upsert("raw.region_stats", STAT_COLUMNS, ["region_id", "slot_time"]),
            [{**r, "slot_time": slot["slot_time"], "computed_at": slot["computed_at"]} for r in rows],
        )


def processed_slots(conn: psycopg.Connection, stats_version: str) -> set[datetime]:
    return {r[0] for r in conn.execute("select slot_time from raw.slots where stats_version = %s", [stats_version])}


@contextmanager
def log_run(conn: psycopg.Connection, command: str):
    """Records a command in raw.runs. The block fills `details`; an exception marks the run as failed."""
    run_id = conn.execute("insert into raw.runs (command) values (%s) returning run_id", [command]).fetchone()[0]
    done = "update raw.runs set finished_at = now(), status = %s, details = %s where run_id = %s"
    details: dict = {}
    try:
        yield details
    except BaseException as e:
        conn.execute(done, ["failed", Jsonb({**details, "error": f"{type(e).__name__}: {e}"}), run_id])
        raise
    conn.execute(done, ["ok", Jsonb(details), run_id])
