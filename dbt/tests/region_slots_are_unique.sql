select region_id, slot_time from {{ ref('region_slots') }} group by 1, 2 having count(*) > 1
