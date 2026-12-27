select a.event_id
from {{ ref('cold_cloud_events') }} a
join {{ ref('cold_cloud_events') }} b
    on a.region_id = b.region_id
    and a.event_id <> b.event_id
    and a.started_at < b.ended_at
    and b.started_at < a.ended_at
