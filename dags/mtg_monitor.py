"""Every hour: is the data fresh, complete and physically possible?

This is a separate DAG on purpose. If the realtime DAG hangs, it does not fail and sends no alert,
but this one sees that the newest slot is too old.
"""

from datetime import UTC, datetime

from airflow.sdk import DAG
from mtgflow_common import DEFAULT_ARGS, command

with DAG(
    dag_id="mtg_monitor",
    description="Data quality checks",
    doc_md=__doc__,
    schedule="5 * * * *",
    start_date=datetime(2026, 1, 1, tzinfo=UTC),
    catchup=False,
    max_active_runs=1,
    default_args={**DEFAULT_ARGS, "retries": 0},
    tags=["mtg"],
) as dag:
    command("check", "check")
