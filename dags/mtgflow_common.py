"""Shared by the DAGs: how a pipeline command is started, and what happens when a task fails.

The DAGs do not import mtgflow, fcicube or dbt. These live in their own Python environment inside
the image and are started as commands. So their versions can never conflict with Airflow's, and
every task can be repeated by hand with exactly the same command.
"""

from __future__ import annotations

import json
import logging
import os
import urllib.request
from datetime import timedelta

from airflow.providers.standard.operators.bash import BashOperator

BIN = os.environ.get("MTGFLOW_BIN", "/opt/mtgflow/venv/bin")
DBT_DIR = os.environ.get("MTGFLOW_DBT_DIR", "/opt/mtgflow/dbt")

# Pools (created by the airflow-init service). Each has 1 slot: one task at a time.
CUBE_POOL = "fcicube_writer"  # fcicube allows one writer per cube
LAKE_POOL = "lake_writer"
DBT_POOL = "dbt"


def alert(context) -> None:
    """Sends a message to a Slack-compatible webhook, if ALERT_WEBHOOK_URL is set."""
    url = os.environ.get("ALERT_WEBHOOK_URL")
    if not url:
        return
    ti = context["ti"]
    text = f"mtgflow: {ti.dag_id}.{ti.task_id} failed ({ti.run_id})\n{context.get('exception')}"
    request = urllib.request.Request(
        url, json.dumps({"text": text}).encode(), headers={"Content-Type": "application/json"}
    )
    try:
        urllib.request.urlopen(request, timeout=10).close()
    except OSError:
        logging.getLogger(__name__).exception("could not send the alert")


DEFAULT_ARGS = {
    "owner": "mtgflow",
    "retries": 2,
    "retry_delay": timedelta(minutes=1),
    "on_failure_callback": alert,
}


def command(task_id: str, args: str, **kwargs) -> BashOperator:
    """A task that runs `mtgflow <args>`. Exit code 99 means "nothing to do" and shows as skipped."""
    return BashOperator(
        task_id=task_id,
        bash_command=f"{BIN}/mtgflow {args}",
        append_env=True,
        skip_on_exit_code=99,
        **{"env": {"PYTHONPATH": ""}, "execution_timeout": timedelta(minutes=30), **kwargs},
    )


def dbt_build(task_id: str = "dbt_build", args: str = "", **kwargs) -> BashOperator:
    return BashOperator(
        task_id=task_id,
        bash_command=f"{BIN}/dbt build --project-dir {DBT_DIR} --profiles-dir {DBT_DIR} --no-use-colors {args}",
        append_env=True,
        env={"PYTHONPATH": "", "DBT_TARGET_PATH": "/tmp/dbt-target", "DBT_LOG_PATH": "/tmp/dbt-logs"},
        pool=DBT_POOL,
        execution_timeout=timedelta(minutes=15),
        **kwargs,
    )
