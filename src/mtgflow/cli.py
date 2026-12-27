"""Command line. Airflow runs exactly these commands, so every step can also be run by hand."""

from __future__ import annotations

import argparse
import json
import logging
import sys
from contextlib import nullcontext
from datetime import UTC, date, datetime, timedelta

import fsspec
from fcicube.cube import utc

from . import cube as cubes
from . import process as proc
from . import quality, regions, warehouse
from .lake import Lake
from .settings import Settings

NOTHING_TO_DO = 99  # Airflow shows a task with this exit code as "skipped"


def _init(s, conn, a, out):
    warehouse.claim(conn, s.cube["store"])
    if "://" in s.cube["store"]:
        fs, path = fsspec.core.url_to_fs(s.cube["store"], **s.storage_options)
        bucket = path.split("/")[0]
        if not fs.exists(bucket):
            fs.mkdir(bucket)
    warehouse.save_regions(conn, regions.load(s.regions))
    cube = cubes.create(s)
    out.update(cube=cube.url, start=cube.config.start, channels=cube.config.channels)


def _ingest(s, conn, a, out):
    if bool(a.start) != bool(a.end):
        raise SystemExit("give both --start and --end, or none")
    out.update(cubes.ingest_between(s, a.start, a.end, a.overwrite) if a.start else cubes.ingest_latest(s))
    # One bad product of many is not a disaster: the next run tries it again.
    # If nothing worked, or a fixed range is incomplete, fail so that Airflow retries and alerts.
    if out["failed"] and (a.start or not out["ingested"]):
        raise RuntimeError(f"{len(out['failed'])} products failed, first: {out['failed'][0]}")


def _process(s, conn, a, out):
    out.update(proc.process(s, conn, a.start, a.end, a.force))
    return 0 if out["processed"] else NOTHING_TO_DO


def _check(s, conn, a, out):
    results = quality.run_checks(s, conn)
    for r in results:
        print(f"{'ok  ' if r['passed'] else 'FAIL'}  {r['check']:<18} {r['message']}")
    out["failed_checks"] = [r["check"] for r in results if not r["passed"]]
    return 1 if out["failed_checks"] else 0


def _compact(s, conn, a, out):
    lake, today = Lake(s.lake, s.storage_options), datetime.now(UTC).date()
    days = [a.date] if a.date else [d for d in lake.days() if d < today]
    out["merged_files"] = sum(lake.compact(d) for d in days)


def _delete_old(s, conn, a, out):
    out.update(proc.delete_old(s, conn))


def _restore(s, conn, a, out):
    out.update(proc.restore(s, conn))


def _status(s, conn, a, out):
    n, first, last = conn.execute("select count(*), min(slot_time), max(slot_time) from raw.slots").fetchone()
    out.update(processed_slots=n, first=first and first.isoformat(), last=last and last.isoformat())
    out["runs_last_24h"] = dict(
        conn.execute(
            "select command || ' ' || status, count(*) from raw.runs where started_at > %s group by 1 order by 1",
            [datetime.now(UTC) - timedelta(hours=24)],
        ).fetchall()
    )


COMMANDS = {
    "init": (_init, "create the bucket, the cube, the tables and the regions (safe to repeat)"),
    "ingest": (_ingest, "download new slots into the cube, or a fixed range with --start/--end"),
    "process": (_process, "compute region statistics for slots that are not done"),
    "check": (_check, "health checks; exit code 1 if one fails"),
    "compact": (_compact, "merge the small Parquet files of finished days"),
    "delete-old": (_delete_old, "free cube slots older than retention_days"),
    "restore": (_restore, "rebuild the raw tables from the Parquet files"),
    "status": (_status, "what is in the warehouse"),
}


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(prog="mtgflow", description=__doc__)
    p.add_argument("-c", "--config", help="TOML file (default: $MTGFLOW_CONFIG)")
    sub = p.add_subparsers(dest="command", required=True)
    parsers = {name: sub.add_parser(name, help=text) for name, (_, text) in COMMANDS.items()}
    for name in ("ingest", "process"):
        parsers[name].add_argument("--start", type=utc, help="UTC, e.g. 2026-12-01T00:00Z")
        parsers[name].add_argument("--end", type=utc, help="UTC, not included")
    parsers["ingest"].add_argument("--overwrite", action="store_true", help="ingest again slots that exist")
    parsers["process"].add_argument("--force", action="store_true", help="compute again slots that are done")
    parsers["compact"].add_argument("--date", type=date.fromisoformat, help="default: all days before today")
    a = p.parse_args(argv)

    logging.basicConfig(level=logging.WARNING, format="%(asctime)s %(levelname)s %(message)s", stream=sys.stderr)
    for name in ("mtgflow", "fcicube"):
        logging.getLogger(name).setLevel(logging.INFO)

    settings = Settings.load(a.config)
    with warehouse.connect() as conn:
        if a.command == "init":
            warehouse.migrate(conn)
        log = nullcontext({}) if a.command == "status" else warehouse.log_run(conn, a.command)
        with log as out:
            code = COMMANDS[a.command][0](settings, conn, a, out) or 0
    print(json.dumps(out, default=str))
    return code


if __name__ == "__main__":
    sys.exit(main())
