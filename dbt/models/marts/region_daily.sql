-- One row per region and UTC day.
select
    (slot_time at time zone 'UTC')::date as day,
    region_id,
    min(region_name) as region_name,
    count(*) as slots,
    min(bt_min_k) as coldest_bt_k,
    avg(cold_fraction) as mean_cold_fraction,
    max(deep_fraction) as max_deep_fraction,
    count(*) filter (where has_cold_clouds) / 6.0 as cold_cloud_hours
from {{ ref('region_slots') }}
group by 1, 2
