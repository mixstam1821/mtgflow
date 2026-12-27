# mtgflow

**A scheduled data pipeline for Meteosat Third Generation (MTG) satellite data.**
Every 10 minutes it turns new FCI images into SQL tables that answer questions like:

> *Which regions of Greece had very cold storm clouds last night, for how long, and how cold?*

![CI](https://github.com/mixstam1821/mtgflow/actions/workflows/ci.yml/badge.svg)

[fcicube](https://github.com/mixstam1821/fcicube) downloads the images and keeps them in a Zarr datacube.
mtgflow does the work around it: scheduling, statistics, storage, SQL models, tests, monitoring and backfills.

```mermaid
flowchart LR
  EUM[EUMETSAT Data Store] -->|fcicube| CUBE[(Zarr cube<br/>S3)]
  CUBE -->|statistics per region| LAKE[(Parquet<br/>S3)]
  CUBE -->|statistics per region| RAW[(Postgres<br/>raw)]
  LAKE -.->|restore| RAW
  RAW -->|dbt| MARTS[(Postgres<br/>marts)]
  MARTS --> GRAFANA[Grafana]
  AIRFLOW{{Airflow}} -.runs.-> CUBE & RAW & MARTS
```

The DAGs in Airflow and the dashboard in Grafana, running the demo (synthetic data):

![DAGs in Airflow](assets/mtgflow1.png)
![Dashboard in Grafana](assets/mtgflow2.png)

## Start it (no account needed)

You need Docker with about 6 GB of memory.

```bash
cp .env.example .env
docker compose up -d --build
```

This runs the **demo**: synthetic satellite data with invented clouds, but the same steps as with real data.
The first tables are ready a few minutes after the start.

| | | |
|---|---|---|
| Airflow | <http://localhost:8080> | the runs |
| Grafana | <http://localhost:3000> | the dashboard (user `admin`, password in `.env`) |
| SeaweedFS | <http://localhost:8888/buckets/mtg/> | the files (S3 server) |
| Postgres | `localhost:5434` | the tables (database and user `mtg`, password in `.env`) |

**"Address already in use"?** Another program has that port. Change it in `.env` (for example `AIRFLOW_PORT=8081`),
then run `docker compose down` and `docker compose up -d`.

### Real data

1. Make a free [EUMETSAT account](https://eoportal.eumetsat.int) and copy your [API key](https://api.eumetsat.int/api-key/).
2. In `.env`, set `PIPELINE_CONFIG=greece` and the two `EUMETSAT_...` values.
3. `docker compose down -v` (deletes the demo data), then `docker compose up -d`.

For another area, change `bbox` in `config/greece.toml` and give your own polygons with
`[regions] file = "..."`: a GeoJSON file where each feature has an `id` and a `name`.

## The tables

| table | one row per | example of use |
|---|---|---|
| `marts.region_slots` | region and 10 minutes | cloud-top temperature over time, how fast it falls |
| `marts.cold_cloud_events` | event | start, end, coldest moment, largest area |
| `marts.region_daily` | region and day | hours with cold clouds |
| `marts.pipeline_daily` | day | completeness, latency, GB downloaded |

```sql
select region_name, started_at, duration_minutes, coldest_bt_k, has_overshooting_tops
from marts.cold_cloud_events
where started_at > now() - interval '1 day'
order by coldest_bt_k;
```

(`docker compose exec postgres psql -U postgres mtg`)

## The DAGs

| DAG | when | what |
|---|---|---|
| `mtg_realtime` | every 10 min | `ingest` → `process` → `dbt_build` |
| `mtg_backfill` | by hand, with `start` and `end` | the same for an older period, one hour at a time |
| `mtg_daily` | 01:25 UTC | merge small files, delete old cube slots, rebuild all dbt tables |
| `mtg_monitor` | every hour | is the data fresh, complete and possible? |

A backfill cannot go before the `start` of the cube (`[cube]` in the config).

## What happens when something goes wrong

| problem | what the pipeline does |
|---|---|
| A run is missed, or a product comes late | The next run compares what exists with what should exist (last 6 hours) and fills the gap |
| A task runs twice | Nothing changes: every write replaces the same slot |
| It crashes between two writes | The slot counts as done only after the last write, so it is done again |
| The Postgres data is lost | `restore` fills the raw tables from the Parquet files |
| The realtime DAG hangs and never "fails" | `mtg_monitor` is a separate DAG and sees that the newest slot is too old |
| The same image arrives twice | The `frozen_image` check finds identical slots |
| You change a threshold | The version of the statistics changes, and all slots still in the cube are computed again |
| A task fails after its retries | A message goes to `ALERT_WEBHOOK_URL` |

## Design decisions

| decision | why | the price |
|---|---|---|
| **Compare states, no "last processed" time** | Late data, gaps and backfills need no special code | Reads the list of done slots at each run |
| **Pipeline and Airflow in separate Python environments** | Their versions cannot conflict, and each task is a command you can run by hand | A larger image |
| **Parquet on S3 as the permanent copy** | The database can be rebuilt, and other tools can read the files | Small files, so a daily job merges them |
| **Incremental dbt table that compares `computed_at` per row** | Backfilled rows are older than the newest row, so "newer than the maximum" would miss them | Compares all rows at each run |
| **Pools with one slot** | One writer per cube; realtime goes before backfill | No parallel ingest |
| **Postgres, no Spark** | 14 regions × 144 slots is about 2000 rows per day. Spark would only make this slower | For many countries at pixel level, this choice must change |

## The numbers behind the statistics

- **Cold**: colder than 240 K at 10.5 µm. **Deep**: colder than 225 K. Both can be changed in the config.
- **Overshooting**: deep, and warmer at 6.3 µm than at 10.5 µm. This is typical of cloud tops that reach the tropopause.
- **Event**: at least 5 % of the region is deep. Breaks up to 30 minutes do not end an event (`dbt/dbt_project.yml`).

**Limits.** These are simple thresholds, not a storm detection algorithm and **not a weather warning**. High cirrus
clouds without a storm are also cold. The satellite looks at Greece from the side, so high clouds appear some
kilometres north of their real place, and this is not corrected.

## Commands

Airflow runs these commands. You can run them too: `docker compose run --rm cli status`.

`init` · `ingest [--start --end]` · `process [--force]` · `check` · `compact` · `delete-old` · `restore` · `status`

## Tests

```bash
pip install -e ".[dbt,test]"
docker run -d --name mtgflow-test -p 5433:5432 -e POSTGRES_USER=mtg -e POSTGRES_PASSWORD=mtg -e POSTGRES_DB=mtg_test postgres:17
WAREHOUSE_PORT=5433 WAREHOUSE_DB=mtg_test pytest
```

They use a real Postgres and an S3 server, not mocks. Two examples: the statistics are compared with a slow pixel-by-pixel
calculation, and the incremental dbt table must be equal to a full rebuild after slots arrive in random order.
On GitHub, CI also starts the whole Docker stack and waits until data is in the final tables.

## Before you put it on a server

Change every password in `.env`. Airflow has **no login** in this setup, so all ports are open only on the machine
itself. Put a login in front before you open it to a network. To use AWS S3 instead of SeaweedFS, change `S3_ENDPOINT`,
`S3_KEY` and `S3_SECRET` in `docker-compose.yml`, and the bucket name in the config file.

## Credits

FCI data © EUMETSAT, see the [data policy](https://www.eumetsat.int/eumetsat-data-licensing). Region borders:
[Natural Earth](https://www.naturalearthdata.com) (public domain), simplified, so small islands may be missing.

MIT © Michael Stamatis
