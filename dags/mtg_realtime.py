"""Every 10 minutes: new MTG slots -> cube -> region statistics -> SQL tables.

Every task asks "what is missing?" and does only that. So a missed run, a late product or a
broken download needs no manual work: the next run repairs it.
"""

from datetime import UTC, datetime

from airflow.sdk import DAG
from mtgflow_common import CUBE_POOL, DEFAULT_ARGS, LAKE_POOL, command, dbt_build

with DAG(
    dag_id="mtg_realtime",
    description="New MTG FCI slots into the cube, the lake and the warehouse",
    doc_md=__doc__,
    schedule="*/10 * * * *",
    start_date=datetime(2026, 1, 1, tzinfo=UTC),
    catchup=False,  # one run repairs all gaps of the last hours, old runs are not needed
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    tags=["mtg"],
) as dag:
    # higher priority than the backfill, which uses the same pools
    first = {"priority_weight": 10, "weight_rule": "absolute"}
    (
        command("ingest", "ingest", pool=CUBE_POOL, **first)
        >> command("process", "process", pool=LAKE_POOL, **first)
        >> dbt_build(**first)
    )
