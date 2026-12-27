"""Fill an older period. Start it by hand and give `start` and `end` (UTC, end not included).

The period is cut into pieces of one hour. Between two pieces the realtime DAG can use the cube,
so a long backfill does not stop the new data.
"""

from datetime import UTC, datetime, timedelta

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG, Param, get_current_context, task
from mtgflow_common import BIN, CUBE_POOL, DEFAULT_ARGS, LAKE_POOL, command, dbt_build

PIECE = timedelta(hours=1)
MAX_PIECES = 31 * 24


def pieces(start: str, end: str) -> list[dict[str, str]]:
    """Environment variables for each piece: [{"START": ..., "END": ...}, ...]."""

    def utc(text):
        t = datetime.fromisoformat(text.replace("Z", "+00:00"))
        return t if t.tzinfo else t.replace(tzinfo=UTC)

    a, b = utc(start), utc(end)
    if a >= b:
        raise ValueError("start must be before end")
    if (b - a) / PIECE > MAX_PIECES:
        raise ValueError("at most 31 days per run")
    out = []
    while a < b:
        c = min(a + PIECE, b)
        out.append({"START": a.isoformat(), "END": c.isoformat(), "PYTHONPATH": ""})
        a = c
    return out


with DAG(
    dag_id="mtg_backfill",
    description="Fill an older period, hour by hour",
    doc_md=__doc__,
    schedule=None,
    start_date=datetime(2026, 1, 1, tzinfo=UTC),
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    params={
        "start": Param("2026-12-01T00:00:00+00:00", type="string", format="date-time"),
        "end": Param("2026-12-01T06:00:00+00:00", type="string", format="date-time"),
    },
    tags=["mtg"],
) as dag:

    @task
    def split() -> list[dict[str, str]]:
        params = get_current_context()["params"]
        return pieces(params["start"], params["end"])

    # The times go in as environment variables, never as text inside the command.
    ingest = BashOperator.partial(
        task_id="ingest_hour",
        bash_command=f'{BIN}/mtgflow ingest --start "$START" --end "$END"',
        append_env=True,
        pool=CUBE_POOL,
        execution_timeout=timedelta(minutes=30),
    ).expand(env=split())

    # If one hour fails, this stops here. The hours that worked are not lost:
    # the realtime DAG processes every slot it finds in the cube.
    ingest >> command("process", "process", pool=LAKE_POOL) >> dbt_build()
