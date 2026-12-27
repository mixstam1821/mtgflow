-- One row per event: a period in which a region has very cold clouds.
-- "Gaps and islands": a new event starts when the break since the last cold slot is too long.

with cold as (
    select
        *,
        lag(slot_time) over (partition by region_id order by slot_time) as previous_cold
    from {{ ref('region_slots') }}
    where has_cold_clouds
),

numbered as (
    select
        *,
        count(*) filter (
            where previous_cold is null
            or slot_time - previous_cold - interval '10 minutes' > interval '{{ var("max_gap_minutes") }} minutes'
        ) over (partition by region_id order by slot_time) as event_number
    from cold
),

latest as (
    select max(slot_time) as slot_time from {{ ref('region_slots') }}
)

select
    region_id || '-' || to_char(min(n.slot_time) at time zone 'UTC', 'YYYYMMDD"T"HH24MI') as event_id,
    region_id,
    min(region_name) as region_name,
    min(n.slot_time) as started_at,
    max(n.slot_time) + interval '10 minutes' as ended_at,
    (extract(epoch from max(n.slot_time) - min(n.slot_time)) / 60)::integer + 10 as duration_minutes,
    count(*)::integer as cold_slots,
    min(bt_min_k) as coldest_bt_k,
    (array_agg(n.slot_time order by bt_min_k, n.slot_time))[1] as coldest_at,
    max(deep_fraction) as max_deep_fraction,
    max(overshoot_fraction) as max_overshoot_fraction,
    min(bt_min_change_10min) as fastest_cooling_10min,
    -- cloud tops that reach the tropopause: a sign of strong storms, not a proof
    max(overshoot_fraction) > 0 as has_overshooting_tops,
    max(n.slot_time) >= (select slot_time from latest) - interval '{{ var("max_gap_minutes") }} minutes' as is_ongoing
from numbered n
group by region_id, event_number
