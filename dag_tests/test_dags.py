"""Runs in the Airflow environment (without mtgflow installed): see .github/workflows/ci.yml."""

import re
import sys
from pathlib import Path

import pytest
from airflow.models import DagBag

DAGS = Path(__file__).parents[1] / "dags"
sys.path.insert(0, str(DAGS))


@pytest.fixture(scope="module")
def bag():
    return DagBag(str(DAGS))


def test_dags_load(bag):
    assert not bag.import_errors
    assert set(bag.dags) == {"mtg_realtime", "mtg_backfill", "mtg_daily", "mtg_monitor"}


def test_order_of_tasks(bag):
    dag = bag.dags["mtg_realtime"]
    assert dag.get_task("ingest").downstream_task_ids == {"process"}
    assert dag.get_task("process").downstream_task_ids == {"dbt_build"}


def test_every_pool_is_created_by_compose(bag):
    compose = (DAGS.parent / "docker-compose.yml").read_text()
    created = set(re.findall(r"airflow pools set (\w+)", compose))
    used = {t.pool for d in bag.dags.values() for t in d.tasks} - {"default_pool"}
    assert used == created


def test_alert_on_every_task(bag):
    for dag in bag.dags.values():
        for t in dag.tasks:
            assert t.has_on_failure_callback if hasattr(t, "has_on_failure_callback") else t.on_failure_callback


def test_backfill_pieces():
    from mtg_backfill import pieces

    p = pieces("2026-12-01T00:00:00Z", "2026-12-01T02:30:00+00:00")
    assert [(x["START"][11:16], x["END"][11:16]) for x in p] == [
        ("00:00", "01:00"),
        ("01:00", "02:00"),
        ("02:00", "02:30"),
    ]
    with pytest.raises(ValueError):
        pieces("2026-12-02T00:00:00Z", "2026-12-01T00:00:00Z")
    with pytest.raises(ValueError):
        pieces("2026-01-01T00:00:00Z", "2026-12-01T00:00:00Z")
