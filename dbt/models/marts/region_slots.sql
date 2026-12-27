{{ config(
    materialized='incremental',
    unique_key=['region_id', 'slot_time'],
    incremental_strategy='merge',
    indexes=[{'columns': ['region_id', 'slot_time'], 'unique': true}, {'columns': ['slot_time']}]
) }}

-- One row per region and slot, with the change since the slot before.
--
-- Incremental: only rows that are new or were computed again. We compare computed_at row by row
-- instead of "newer than the latest slot", because backfilled slots are older than the latest one.
-- The slot AFTER a changed slot is also updated: its bt_min_change_10min depends on it.

with stats as (
    select * from {{ ref('stg_region_stats') }}
),

changed as (
    select s.region_id, s.slot_time
    from stats s
    {% if is_incremental() %}
    left join {{ this }} t using (region_id, slot_time)
    where t.computed_at is distinct from s.computed_at
    {% endif %}
),

to_update as (
    select region_id, slot_time from changed
    union
    select region_id, slot_time + interval '10 minutes' from changed
)

select
    s.region_id,
    s.slot_time,
    s.region_name,
    s.bt_min_k,
    s.bt_mean_k,
    s.cold_fraction,
    s.deep_fraction,
    s.overshoot_fraction,
    round((s.bt_min_k - p.bt_min_k)::numeric, 2)::double precision as bt_min_change_10min,
    s.deep_fraction >= {{ var('min_deep_fraction') }} as has_cold_clouds,
    s.computed_at
from stats s
join to_update using (region_id, slot_time)
left join stats p
    on p.region_id = s.region_id
    and p.slot_time = s.slot_time - interval '10 minutes'
