"""The statistics as Parquet files on S3: the permanent copy. Postgres can be rebuilt from it.

    <lake>/date=2026-06-20/slot-1010.parquet     written right after a slot is processed
    <lake>/date=2026-06-20/day.parquet           the same rows in one file (daily compaction)

144 tiny files per day are slow to read, so `compact` merges them. Reading always removes
duplicates (the newest row wins), so a crash in the middle of a compaction does no harm.
"""

from __future__ import annotations

import io
from datetime import date

import fsspec
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

SCHEMA = pa.schema(
    [
        ("slot_time", pa.timestamp("us", tz="UTC")),
        ("cube_slot", pa.int32()),
        ("product_id", pa.string()),
        ("ingested_at", pa.timestamp("us", tz="UTC")),
        ("scan_end", pa.timestamp("us", tz="UTC")),
        ("bytes_downloaded", pa.int64()),
        ("ingest_seconds", pa.float64()),
        ("chunks_downloaded", pa.int32()),
        ("chunks_total", pa.int32()),
        ("stats_version", pa.string()),
        ("computed_at", pa.timestamp("us", tz="UTC")),
        ("region_id", pa.string()),
        ("pixels", pa.int32()),
        ("valid_fraction", pa.float64()),
        ("bt_min_k", pa.float64()),
        ("bt_mean_k", pa.float64()),
        ("cold_fraction", pa.float64()),
        ("deep_fraction", pa.float64()),
        ("overshoot_fraction", pa.float64()),
    ]
)
KEY = ["slot_time", "region_id"]


class Lake:
    def __init__(self, url: str, storage_options: dict | None = None):
        self.fs, self.path = fsspec.core.url_to_fs(url, **(storage_options or {}))

    def _dir(self, day: date) -> str:
        return f"{self.path}/date={day:%Y-%m-%d}"

    def _write(self, path: str, table: pa.Table) -> None:
        buffer = io.BytesIO()
        pq.write_table(table, buffer, compression="zstd")
        self.fs.makedirs(path.rsplit("/", 1)[0], exist_ok=True)
        self.fs.pipe_file(path, buffer.getvalue())  # one upload: the file is there completely or not at all

    def _read(self, paths: list[str]) -> pd.DataFrame:
        tables = [pq.read_table(io.BytesIO(self.fs.cat_file(p)), schema=SCHEMA) for p in paths]
        df = pa.concat_tables(tables or [SCHEMA.empty_table()]).to_pandas()
        return df.sort_values("computed_at").drop_duplicates(KEY, keep="last").sort_values(KEY, ignore_index=True)

    def _files(self, day: date) -> list[str]:
        self.fs.invalidate_cache()
        return sorted(self.fs.glob(f"{self._dir(day)}/*.parquet"))

    def write_slot(self, slot: dict, rows: list[dict]) -> None:
        table = pa.Table.from_pylist([{**slot, **r} for r in rows], schema=SCHEMA)
        t = slot["slot_time"]
        self._write(f"{self._dir(t.date())}/slot-{t:%H%M}.parquet", table)

    def days(self) -> list[date]:
        self.fs.invalidate_cache()
        found = self.fs.glob(f"{self.path}/date=*/*.parquet")
        return sorted({date.fromisoformat(p.split("/date=")[1][:10]) for p in found})

    def read_day(self, day: date) -> pd.DataFrame:
        return self._read(self._files(day))

    def compact(self, day: date) -> int:
        """Merges the slot files of a day into day.parquet. Returns how many were merged."""
        files = self._files(day)
        slots = [p for p in files if "/slot-" in p]
        if not slots:
            return 0
        table = pa.Table.from_pandas(self._read(files), schema=SCHEMA, preserve_index=False)
        self._write(f"{self._dir(day)}/day.parquet", table)
        for p in slots:  # one by one: some S3 servers reject bulk deletes without a checksum
            self.fs.rm_file(p)
        return len(slots)
