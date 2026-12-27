-- Raw tables, written by the Python code. dbt builds everything else from them.
create schema if not exists raw;

create table raw.regions (
    region_id  text primary key,
    name       text not null,
    updated_at timestamptz not null default now()
);

-- Which cube this database belongs to. Stops us from mixing demo and real data.
create table raw.pipeline (
    only_row boolean primary key default true check (only_row),
    cube_url text not null
);

-- One row per 10-minute slot whose statistics are complete.
create table raw.slots (
    slot_time         timestamptz primary key,
    cube_slot         integer not null,
    product_id        text not null,
    ingested_at       timestamptz not null,
    scan_end          timestamptz not null,
    bytes_downloaded  bigint not null,
    ingest_seconds    double precision not null,
    chunks_downloaded integer not null,
    chunks_total      integer not null,
    stats_version     text not null,
    computed_at       timestamptz not null
);

create table raw.region_stats (
    slot_time          timestamptz not null references raw.slots on delete cascade,
    region_id          text not null references raw.regions,
    pixels             integer not null,
    valid_fraction     double precision not null,
    bt_min_k           double precision,
    bt_mean_k          double precision,
    cold_fraction      double precision,
    deep_fraction      double precision,
    overshoot_fraction double precision,
    computed_at        timestamptz not null,
    primary key (region_id, slot_time)
);
create index region_stats_slot_time on raw.region_stats (slot_time);

-- Every command that ran: what it did, how long it took, why it failed.
create table raw.runs (
    run_id      bigint generated always as identity primary key,
    command     text not null,
    started_at  timestamptz not null default now(),
    finished_at timestamptz,
    status      text not null default 'running' check (status in ('running', 'ok', 'failed')),
    details     jsonb not null default '{}'
);

create table raw.quality_checks (
    checked_at timestamptz not null,
    check_name text not null,
    passed     boolean not null,
    message    text not null,
    primary key (checked_at, check_name)
);
