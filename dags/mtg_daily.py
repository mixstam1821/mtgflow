"""Every night: merge small files, free old cube slots, rebuild all dbt tables from zero.

The full rebuild makes sure that the incremental table never drifts away from the raw data.
"""

from datetime import UTC, datetime

from airflow.sdk import DAG
from mtgflow_common import CUBE_POOL, DEFAULT_ARGS, LAKE_POOL, command, dbt_build

with DAG(
    dag_id="mtg_daily",
    description="Compaction, retention and full dbt rebuild",
    doc_md=__doc__,
    schedule="25 1 * * *",
    start_date=datetime(2026, 1, 1, tzinfo=UTC),
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    tags=["mtg"],
) as dag:
    command("compact_lake", "compact", pool=LAKE_POOL)
    command("delete_old_slots", "delete-old", pool=CUBE_POOL)
    dbt_build("dbt_full_refresh", "--full-refresh")
