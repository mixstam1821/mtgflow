select
    slot_time,
    product_id,
    ingested_at,
    scan_end,
    extract(epoch from ingested_at - scan_end) / 60.0 as latency_minutes,
    bytes_downloaded / 1e6 as megabytes_downloaded,
    ingest_seconds,
    chunks_downloaded,
    chunks_total
from {{ source('raw', 'slots') }}
