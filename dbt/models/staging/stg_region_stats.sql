select
    s.slot_time,
    s.region_id,
    r.name as region_name,
    s.pixels,
    s.valid_fraction,
    s.bt_min_k,
    s.bt_mean_k,
    s.cold_fraction,
    s.deep_fraction,
    s.overshoot_fraction,
    s.computed_at
from {{ source('raw', 'region_stats') }} s
join {{ source('raw', 'regions') }} r using (region_id)
where s.valid_fraction >= {{ var('min_valid_fraction') }}
