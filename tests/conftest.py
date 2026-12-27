"""The tests use a real Postgres and an S3 server (moto), no mocks.

Postgres: the WAREHOUSE_* variables. The database must have "test" in its name, because the tests
delete everything in it. For example:

    docker run -d --name mtgflow-test -p 5433:5432 -e POSTGRES_USER=mtg -e POSTGRES_PASSWORD=mtg \
        -e POSTGRES_DB=mtg_test postgres:17
    WAREHOUSE_PORT=5433 WAREHOUSE_DB=mtg_test pytest
"""

import os
import subprocess
import sys
import uuid
from datetime import UTC, datetime
from pathlib import Path

import boto3
import psycopg
import pytest
from moto.server import ThreadedMotoServer

from mtgflow import cube, regions, warehouse
from mtgflow.settings import Settings

T0 = datetime(2026, 6, 20, 0, 0, tzinfo=UTC)
ROOT = Path(__file__).parents[1]


@pytest.fixture(scope="session")
def s3():
    server = ThreadedMotoServer(port=0)
    server.start()
    host, port = server.get_host_and_port()
    options = {"endpoint_url": f"http://{host}:{port}", "key": "x", "secret": "x"}
    boto3.client(
        "s3",
        endpoint_url=options["endpoint_url"],
        aws_access_key_id="x",
        aws_secret_access_key="x",
        region_name="us-east-1",
    ).create_bucket(Bucket="test")
    yield options
    server.stop()


@pytest.fixture
def conn():
    if "test" not in os.environ.get("WAREHOUSE_DB", ""):
        pytest.skip("set WAREHOUSE_DB to a test database (see tests/conftest.py)")
    with warehouse.connect() as c:
        c.execute("drop schema if exists raw, staging, marts cascade")
        c.execute("drop table if exists public.schema_migrations")
        warehouse.migrate(c)
        yield c


@pytest.fixture
def settings(s3) -> Settings:
    name = uuid.uuid4().hex[:8]
    return Settings(
        cube={
            "store": f"s3://test/{name}.zarr",
            "bbox": [19.0, 34.0, 30.0, 42.0],
            "channels": ["wv_63", "ir_105"],
            "start": T0.isoformat(),
            "chunk": 32,
            "shard": 128,
        },
        lake=f"s3://test/{name}_stats",
        source={"type": "demo", "factor": 16},
        storage_options=s3,
    )


@pytest.fixture
def ready(settings, conn) -> tuple[Settings, psycopg.Connection]:
    """An empty cube and an empty warehouse with the regions."""
    cube.create(settings)
    warehouse.save_regions(conn, regions.load(settings.regions))
    return settings, conn


def dbt(*args):
    d = ROOT / "dbt"
    exe = Path(sys.executable).with_name("dbt")
    run = subprocess.run(
        [exe, *args, "--project-dir", d, "--profiles-dir", d, "--no-use-colors"], capture_output=True, text=True
    )
    assert run.returncode == 0, run.stdout[-4000:]
