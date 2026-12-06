"""Bronze writer: raw records + ingestion metadata -> Parquet.

Layout::

    data/bronze/<source_system>/<dataset>/ingestion_date=YYYY-MM-DD/<part_name>.parquet

Each row carries lineage metadata:

=====================  ==========================================================
``_batch_id``          id of the ingestion run that produced the row
``_ingested_at``       UTC timestamp of ingestion
``_source_system``     logical source (fuel_card_provider, cmms, telematics, ...)
``_source_name``       file path / table / endpoint the row came from
``_source_format``     csv | json | jsonl | postgres | rest
``_record_hash``       SHA-256 of the raw record content (dedup / change detection)
``_is_duplicate_in_batch``  True for 2nd+ occurrences of an identical record
=====================  ==========================================================
"""

from __future__ import annotations

import hashlib
import os
import uuid
from datetime import UTC, datetime
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

META_COLUMNS = (
    "_batch_id",
    "_ingested_at",
    "_source_system",
    "_source_name",
    "_source_format",
    "_record_hash",
    "_is_duplicate_in_batch",
)


def new_batch_id(dataset: str) -> str:
    return f"{dataset}-{datetime.now(UTC):%Y%m%dT%H%M%S}-{uuid.uuid4().hex[:6]}"


def record_hashes(df: pd.DataFrame) -> pd.Series:
    """SHA-256 over the raw values of each row (column order is fixed by the source)."""
    cols = [df[c].astype(str) for c in df.columns]
    joined = cols[0].str.cat(cols[1:], sep="\x1f") if len(cols) > 1 else cols[0]
    return joined.map(lambda s: hashlib.sha256(s.encode("utf-8")).hexdigest())


class BronzeWriter:
    """Append raw batches to the Bronze zone of the lake."""

    def __init__(self, bronze_root: Path, source_system: str, dataset: str) -> None:
        self.source_system = source_system
        self.dataset = dataset
        self.root = bronze_root / source_system / dataset

    def write(
        self,
        df: pd.DataFrame,
        *,
        batch_id: str,
        source_name: str,
        source_format: str,
        part_name: str,
        ingested_at: datetime | None = None,
        hash_columns: list[str] | None = None,
    ) -> tuple[Path, int]:
        """Write one part file; returns (path, number of in-batch duplicates).

        ``part_name`` should be deterministic for a given source content (e.g.
        derived from the source checksum): re-ingesting the same content then
        overwrites the same file instead of duplicating data (idempotency).
        """
        ingested_at = ingested_at or datetime.now(UTC)
        out = df.copy()
        hashes = record_hashes(df[hash_columns] if hash_columns else df)
        out["_batch_id"] = batch_id
        out["_ingested_at"] = pd.Timestamp(ingested_at)
        out["_source_system"] = self.source_system
        out["_source_name"] = source_name
        out["_source_format"] = source_format
        out["_record_hash"] = hashes
        out["_is_duplicate_in_batch"] = hashes.duplicated(keep="first")

        folder = self.root / f"ingestion_date={ingested_at:%Y-%m-%d}"
        folder.mkdir(parents=True, exist_ok=True)
        target = folder / f"{part_name}.parquet"
        tmp = folder / f".{part_name}.{uuid.uuid4().hex[:6]}.tmp"
        table = pa.Table.from_pandas(out, preserve_index=False)
        try:
            pq.write_table(table, tmp, compression="snappy")
            # Remove copies of the same part written on previous days (re-delivery) to stay idempotent.
            for old in self.root.glob(f"ingestion_date=*/{part_name}.parquet"):
                if old != target:
                    old.unlink()
            os.replace(tmp, target)
        except BaseException:
            tmp.unlink(missing_ok=True)
            raise
        return target, int(out["_is_duplicate_in_batch"].sum())
