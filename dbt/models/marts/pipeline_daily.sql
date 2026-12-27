-- One row per UTC day: how well did the pipeline work?
-- Expected slots: 144 per day, fewer on the first and the last day.
with span as (
    select min(slot_time) as first_slot, max(slot_time) as last_slot from {{ ref('stg_slots') }}
),

expected as (
    select g.slot_time
    from span, generate_series(first_slot, last_slot, interval '10 minutes') as g (slot_time)
)

select
    (e.slot_time at time zone 'UTC')::date as day,
    count(*) as expected_slots,
    count(s.slot_time) as processed_slots,
    count(s.slot_time)::double precision / count(*) as completeness,
    percentile_cont(0.5) within group (order by s.latency_minutes) as median_latency_minutes,
    sum(s.megabytes_downloaded) / 1000 as gigabytes_downloaded,
    avg(s.ingest_seconds) as mean_ingest_seconds,
    1 - sum(s.chunks_downloaded)::double precision / sum(s.chunks_total) as part_not_downloaded
from expected e
left join {{ ref('stg_slots') }} s using (slot_time)
group by 1
