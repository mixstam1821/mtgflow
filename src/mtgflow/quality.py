"""Is the pipeline healthy? These checks look at the data itself, not at whether a task was green."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import psycopg

from .settings import Settings


def _no_data(conn, s, now):
    """An empty warehouse is normal just after the installation, and a problem later."""
    installed = conn.execute("select min(started_at) from raw.runs").fetchone()[0]
    new = installed is not None and now - installed < timedelta(minutes=s.max_lag_minutes)
    return new, "no slot was processed yet" + (" (just installed)" if new else "")


def _lag(conn, s, now):
    last = conn.execute("select max(slot_time) from raw.slots").fetchone()[0]
    if last is None:
        return _no_data(conn, s, now)
    lag = (now - last).total_seconds() / 60
    return lag <= s.max_lag_minutes, f"latest slot is {lag:.0f} min old (limit {s.max_lag_minutes:.0f})"


def _completeness(conn, s, now):
    # Count from the installation on. Backfilled slots are older, and gaps between them are not an error.
    first = conn.execute(
        "select coalesce((select min(started_at) from raw.runs), min(slot_time)) from raw.slots having count(*) > 0"
    ).fetchone()
    if first is None:
        return _no_data(conn, s, now)
    lo = max(first[0], now - timedelta(hours=24))
    hi = now - timedelta(minutes=s.latency_minutes)
    expected, got = conn.execute(
        """
        select count(*), count(s.slot_time)
        from generate_series(date_bin('10 min', %(lo)s::timestamptz + interval '599 s', 'epoch'), %(hi)s, '10 min') g
        left join raw.slots s on s.slot_time = g
        """,
        {"lo": lo, "hi": hi},
    ).fetchone()
    part = got / expected if expected else 1.0
    return part >= s.min_completeness, f"{got} of {expected} slots in the last 24 h ({part:.0%})"


def _range(conn, s, now):
    bad = conn.execute(
        """
        select count(*) from raw.region_stats
        where slot_time > %s
          and (bt_min_k not between 160 and 340 or bt_mean_k not between 160 and 340 or bt_min_k > bt_mean_k)
        """,
        [now - timedelta(hours=24)],
    ).fetchone()[0]
    return bad == 0, f"{bad} rows with impossible temperatures in the last 24 h"


def _valid_pixels(conn, s, now):
    bad = conn.execute(
        "select count(*) from raw.region_stats where slot_time > %s and valid_fraction < 0.5",
        [now - timedelta(hours=24)],
    ).fetchone()[0]
    return bad == 0, f"{bad} rows with less than half of the pixels valid in the last 24 h"


def _frozen(conn, s, now):
    """The atmosphere always changes. Two slots with identical numbers mean the same image came twice."""
    bad = conn.execute(
        """
        select count(*) from (
            select a.slot_time
            from raw.region_stats a
            join raw.region_stats b on b.region_id = a.region_id and b.slot_time = a.slot_time - interval '10 min'
            where a.slot_time > %s
            group by a.slot_time
            having bool_and(a.bt_mean_k = b.bt_mean_k and a.bt_min_k = b.bt_min_k)
        ) t
        """,
        [now - timedelta(hours=24)],
    ).fetchone()[0]
    return bad == 0, f"{bad} slots identical to the previous one in the last 24 h"


CHECKS = {
    "lag": _lag,
    "completeness": _completeness,
    "temperature_range": _range,
    "valid_pixels": _valid_pixels,
    "frozen_image": _frozen,
}


def run_checks(s: Settings, conn: psycopg.Connection, now: datetime | None = None) -> list[dict]:
    now = now or datetime.now(UTC)
    results = []
    for name, check in CHECKS.items():
        passed, message = check(conn, s, now)
        results.append({"check": name, "passed": bool(passed), "message": message})
        conn.execute(
            "insert into raw.quality_checks values (%s, %s, %s, %s) on conflict do nothing",
            [now, name, passed, message],
        )
    return results
