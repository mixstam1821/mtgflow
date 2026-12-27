"""The whole way: synthetic FCI products -> cube on S3 -> statistics -> lake, warehouse, dbt."""

import json
from datetime import timedelta

import numpy as np
import pandas as pd
import pytest
from conftest import ROOT, T0, dbt
from fcicube.cube import FILL
from shapely.geometry import Point

from mtgflow import cube, process, quality, regions, stats, warehouse
from mtgflow.lake import Lake

MIN = timedelta(minutes=1)
RAW = "select * from raw.region_stats order by region_id, slot_time"


def rows(conn, sql):
    cur = conn.execute(sql)
    return pd.DataFrame(cur.fetchall(), columns=[c.name for c in cur.description])


def test_ingest_and_process_can_be_repeated(ready):
    s, conn = ready
    assert cube.ingest_between(s, T0, T0 + 30 * MIN) == {"ingested": 3, "failed": []}
    assert cube.ingest_between(s, T0, T0 + 30 * MIN) == {"ingested": 0, "failed": []}
    assert process.process(s, conn)["processed"] == 3
    before = rows(conn, RAW)
    assert len(before) > 30 and before.bt_min_k.between(180, 320).all()
    assert process.process(s, conn)["processed"] == 0
    assert process.process(s, conn, force=True)["processed"] == 3
    after = rows(conn, RAW)
    pd.testing.assert_frame_equal(before.drop(columns="computed_at"), after.drop(columns="computed_at"))


def test_new_thresholds_recompute_everything(ready):
    s, conn = ready
    cube.ingest_between(s, T0, T0 + 20 * MIN)
    process.process(s, conn)
    s.thresholds = type(s.thresholds)(cold_bt_k=400.0)
    assert process.process(s, conn)["processed"] == 2
    assert (rows(conn, RAW).cold_fraction == 1).all()


def test_statistics_match_a_slow_and_simple_calculation(ready):
    s, conn = ready
    cube.ingest_between(s, T0, T0 + 10 * MIN)
    c = cube.open_cube(s)
    regs = regions.load(s.regions)
    ds = c.dataset("2km")
    got = {r["region_id"]: r for r in stats.region_rows(ds, 0, regions.pixel_index(c, regs), s.thresholds)}
    k = {ch: ds[ch].attrs["fci_coefficients"] for ch in ("ir_105", "wv_63")}

    def bt(ch, y, x):
        p, rad = k[ch], float(ds[ch][0, y, x])
        t = p["c2"] * p["wavenumber"] / np.log(1 + p["c1"] * p["wavenumber"] ** 3 / rad)
        return (t - p["b"]) / p["a"]

    crete = next(r for r in regs if r.name == "Crete")
    lon, lat = c.geos().scan_to_lonlat(*np.meshgrid(ds.x.values, ds.y.values))
    inside = [
        (y, x) for y in range(ds.sizes["y"]) for x in range(ds.sizes["x"])
        if crete.geometry.contains(Point(lon[y, x], lat[y, x]))
    ]  # fmt: skip
    ir = [bt("ir_105", *p) for p in inside]
    wv = [bt("wv_63", *p) for p in inside]
    r = got[crete.id]
    assert r["pixels"] == len(inside) > 0
    assert r["bt_min_k"] == pytest.approx(min(ir), abs=0.01)
    assert r["bt_mean_k"] == pytest.approx(np.mean(ir), abs=0.01)
    assert r["cold_fraction"] == pytest.approx(np.mean([v < 240 for v in ir]), abs=1e-3)
    assert r["overshoot_fraction"] == pytest.approx(np.mean((np.array(ir) < 225) & (np.array(wv) > ir)), abs=1e-3)


def test_missing_pixels(ready):
    s, conn = ready
    cube.ingest_between(s, T0, T0 + 10 * MIN)
    c = cube.open_cube(s, mode="r+")
    c.root["2km"]["ir_105"][0] = np.full(c.root["2km"]["ir_105"].shape[1:], FILL, "uint16")
    process.process(s, conn)
    df = rows(conn, RAW)
    assert (df.valid_fraction == 0).all() and df.bt_min_k.isna().all()
    assert not next(r for r in quality.run_checks(s, conn, now=T0 + 30 * MIN) if r["check"] == "valid_pixels")["passed"]


def test_lake_compaction_and_restore(ready):
    s, conn = ready
    cube.ingest_between(s, T0, T0 + 30 * MIN)
    process.process(s, conn)
    before, slots = rows(conn, RAW), rows(conn, "select * from raw.slots order by 1")
    lake = Lake(s.lake, s.storage_options)
    day = T0.date()
    loose = lake.read_day(day)
    assert lake.compact(day) == 3 and lake.compact(day) == 0
    pd.testing.assert_frame_equal(loose, lake.read_day(day))
    process.process(s, conn, T0, T0 + 10 * MIN, force=True)  # a newer row next to day.parquet wins
    assert len(lake.read_day(day)) == len(loose) and lake.read_day(day).computed_at.max() > loose.computed_at.max()

    conn.execute("truncate raw.slots cascade")
    assert process.restore(s, conn) == {"restored": 3}
    pd.testing.assert_frame_equal(before.drop(columns="computed_at"), rows(conn, RAW).drop(columns="computed_at"))
    pd.testing.assert_frame_equal(
        slots.drop(columns="computed_at"), rows(conn, "select * from raw.slots order by 1").drop(columns="computed_at")
    )
    assert process.process(s, conn)["processed"] == 0


def test_retention_deletes_only_processed_slots(ready):
    s, conn = ready
    cube.ingest_between(s, T0, T0 + 30 * MIN)
    process.process(s, conn, T0, T0 + 20 * MIN)  # the third slot is not processed
    s.retention_days = 1
    c = cube.open_cube(s)

    def objects():
        c.fs.invalidate_cache()
        return len(c.fs.find(f"{c.path}/2km/ir_105/c"))

    assert objects() == 3
    assert process.delete_old(s, conn, now=T0 + timedelta(hours=1)) == {"deleted": 0, "kept_not_processed": 0}
    assert process.delete_old(s, conn, now=T0 + timedelta(days=2)) == {"deleted": 2, "kept_not_processed": 1}
    assert objects() == 1
    assert list(cube.open_cube(s).available()) == [False, False, True]
    assert process.delete_old(s, conn, now=T0 + timedelta(days=2))["deleted"] == 0
    assert len(rows(conn, "select * from raw.slots")) == 2  # the statistics stay


def test_latest_fills_gaps_and_respects_other_writers(ready):
    s, conn = ready
    s.latency_minutes, s.lookback_hours, s.max_per_run = 0, 1, 2
    now = T0 + 25 * MIN
    assert cube.ingest_latest(s, now)["ingested"] == 2  # the newest first: 00:20 and 00:10
    assert list(cube.open_cube(s).available()) == [False, True, True]
    assert cube.ingest_latest(s, now)["ingested"] == 1  # then the gap
    assert cube.open_cube(s, "r+").lock("somebody else")
    with pytest.raises(cube.LockedError):
        cube.ingest_latest(s, now)


def test_quality_checks_see_problems(ready):
    s, conn = ready
    checks = lambda now: {r["check"]: r["passed"] for r in quality.run_checks(s, conn, now)}  # noqa: E731
    assert not checks(T0)["lag"]  # empty warehouse
    conn.execute("insert into raw.runs (command, started_at) values ('init', %s)", [T0])
    assert checks(T0 + 20 * MIN)["lag"]  # empty, but just installed
    assert not checks(T0 + 100 * MIN)["lag"]
    cube.ingest_between(s, T0, T0 + 60 * MIN)
    process.process(s, conn)
    assert all(checks(T0 + 70 * MIN).values())
    cube.ingest_between(s, T0 + 180 * MIN, T0 + 190 * MIN)
    process.process(s, conn)
    late = checks(T0 + 300 * MIN)
    assert not late["lag"] and not late["completeness"]
    conn.execute(
        "update raw.region_stats a set bt_min_k = b.bt_min_k, bt_mean_k = b.bt_mean_k from raw.region_stats b "
        "where b.region_id = a.region_id and a.slot_time = %s and b.slot_time = %s",
        [T0 + 20 * MIN, T0 + 10 * MIN],
    )
    assert not checks(T0 + 71 * MIN)["frozen_image"]
    conn.execute("update raw.region_stats set bt_min_k = 20 where slot_time = %s", [T0])
    assert not checks(T0 + 72 * MIN)["temperature_range"]


def test_failed_run_is_logged(ready):
    _, conn = ready
    with pytest.raises(ValueError), warehouse.log_run(conn, "x"):
        raise ValueError("broken")
    assert conn.execute("select status, details->>'error' from raw.runs").fetchone() == ("failed", "ValueError: broken")


def test_one_database_per_cube(ready):
    _, conn = ready
    warehouse.claim(conn, "s3://a")
    warehouse.claim(conn, "s3://a")
    with pytest.raises(SystemExit):
        warehouse.claim(conn, "s3://b")


def fake_slots(conn, times, bt):
    """Statistics without a cube, to test dbt with many slots. bt(region number, slot number) -> K."""
    ids = [r[0] for r in conn.execute("select region_id from raw.regions order by 1")][:4]
    for t in times:
        n = int((t - T0) / (10 * MIN))
        slot = {
            "slot_time": t, "cube_slot": n, "product_id": f"P{n}", "ingested_at": t + 25 * MIN,
            "scan_end": t + 10 * MIN,
            "bytes_downloaded": 10**8, "ingest_seconds": 5.0, "chunks_downloaded": 5, "chunks_total": 40,
            "stats_version": "v", "computed_at": conn.execute("select clock_timestamp()").fetchone()[0],
        }  # fmt: skip
        out = []
        for i, region in enumerate(ids):
            v = bt(i, n)
            deep = 0.2 if v < 225 else 0.0
            out.append({
                "region_id": region, "pixels": 100, "valid_fraction": 1.0, "bt_min_k": v, "bt_mean_k": v + 5,
                "cold_fraction": deep, "deep_fraction": deep, "overshoot_fraction": 0.0,
            })  # fmt: skip
        warehouse.save_slot(conn, slot, out)


def test_dbt_incremental_equals_full_rebuild(ready):
    """Slots come in random order, some twice with new values. After each step the incremental table
    must be the same as one built from zero, and the events the same as in a pandas calculation."""
    _, conn = ready
    rng = np.random.default_rng(1)
    values = 205 + 60 * rng.random((4, 72))
    times = [T0 + 10 * n * MIN for n in rng.permutation(72) if n % 11]
    for part in (times[:25], times[25:50], times[50:]):
        fake_slots(conn, part, lambda i, n: round(float(values[i, n]), 2))
        dbt("build")
    values += 3
    fake_slots(conn, times[:5], lambda i, n: round(float(values[i, n]), 2))
    dbt("build")
    sql = "select * from marts.region_slots order by region_id, slot_time"
    incremental = rows(conn, sql)
    events = rows(conn, "select * from marts.cold_cloud_events order by region_id, started_at")
    dbt("build", "--full-refresh")
    pd.testing.assert_frame_equal(incremental, rows(conn, sql))

    expected = []
    for region, g in incremental[incremental.has_cold_clouds].groupby("region_id"):
        start = last = None
        for t in g.slot_time:
            if last is None or t - last > 40 * MIN:  # 40 = 10 (one slot) + max_gap_minutes
                if last is not None:
                    expected.append((region, start, last + 10 * MIN))
                start = t
            last = t
        expected.append((region, start, last + 10 * MIN))
    assert list(events[["region_id", "started_at", "ended_at"]].itertuples(index=False, name=None)) == expected

    # every query of the Grafana dashboard runs
    panels = json.loads((ROOT / "grafana/dashboards/mtgflow.json").read_text())["panels"]
    for p in panels:
        q = p["targets"][0]["rawSql"]
        for column in ("slot_time", "ended_at"):
            q = q.replace(f"$__timeFilter({column})", f"{column} between '2026-06-19' and '2026-06-22'")
        assert "$__" not in q
        assert conn.execute(q).description
