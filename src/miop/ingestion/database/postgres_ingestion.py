"""Incremental extraction from the operational PostgreSQL schema into Bronze.

* High-water mark on ``updated_at`` (captures inserts **and** updates).
* A look-back window re-reads a small overlap to tolerate late-committing
  transactions (rows whose ``updated_at`` is older than the time they became
  visible). The overlap is deduplicated by the Silver MERGE on the primary key.
* Rows are serialised with ``row_to_json`` so Bronze keeps the exact source
  values, like every other source (schema is applied in Silver).
* A named (server-side) cursor streams rows in chunks: memory stays bounded
  whatever the table size.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

import pandas as pd

from miop.common.config import Settings
from miop.common.db import pg_connection
from miop.common.logging import get_logger
from miop.ingestion.utils.bronze import BronzeWriter
from miop.ingestion.utils.models import FileOutcome, IngestionResult
from miop.ingestion.utils.state import IngestionState

log = get_logger(__name__)


@dataclass(frozen=True)
class TableDataset:
    name: str
    table: str
    primary_key: str
    watermark_column: str = "updated_at"
    lookback: timedelta = timedelta(hours=1)
    chunk_rows: int = 50_000


DB_DATASETS: tuple[TableDataset, ...] = (
    TableDataset("driver_assignments", "source_ops.driver_assignments", "assignment_id"),
    TableDataset("operations", "source_ops.operations", "operation_id"),
)
DB_DATASETS_BY_NAME = {d.name: d for d in DB_DATASETS}
SOURCE_SYSTEM = "tms_postgres"


def ingest_table(ds: TableDataset, settings: Settings, batch_id: str) -> IngestionResult:
    state = IngestionState(settings.lake.state, ds.name)
    writer = BronzeWriter(settings.lake.bronze, SOURCE_SYSTEM, ds.name)
    watermark = state.get_watermark(ds.watermark_column)
    result = IngestionResult(
        dataset=ds.name, source_system=SOURCE_SYSTEM, batch_id=batch_id, watermark_before=watermark
    )
    lower = datetime.fromisoformat(watermark) - ds.lookback if watermark else datetime(1900, 1, 1)
    sql = (
        f"SELECT row_to_json(t)::text AS raw_payload, t.{ds.primary_key}::text AS _record_key, "
        f"t.{ds.watermark_column} AS _wm FROM {ds.table} t "
        f"WHERE t.{ds.watermark_column} >= %(lower)s ORDER BY t.{ds.watermark_column}, t.{ds.primary_key}"
    )
    max_wm: datetime | None = None
    try:
        with pg_connection(settings.warehouse) as conn, conn.cursor(name=f"extract_{ds.name}") as cur:
            cur.itersize = ds.chunk_rows
            cur.execute(sql, {"lower": lower})
            part = 0
            while rows := cur.fetchmany(ds.chunk_rows):
                df = pd.DataFrame(rows, columns=["raw_payload", "_record_key", "_wm"])
                max_wm = max(max_wm or df["_wm"].max(), df["_wm"].max())
                df = df.drop(columns="_wm")
                name = f"{batch_id}-part{part:04d}"
                target, dups = writer.write(
                    df,
                    batch_id=batch_id,
                    source_name=ds.table,
                    source_format="postgres",
                    part_name=name,
                    hash_columns=["raw_payload"],
                )
                result.add(
                    FileOutcome(
                        source=f"{ds.table}#{part}",
                        status="ingested",
                        rows=len(df),
                        duplicates_in_batch=dups,
                        bronze_path=str(target),
                    )
                )
                part += 1
        if max_wm is not None:
            new_wm = max_wm.isoformat()
            state.set_watermark(ds.watermark_column, new_wm)
            state.save()  # advance the watermark only after every chunk is durably in Bronze
            result.watermark_after = new_wm
        else:
            result.watermark_after = watermark
            result.add(FileOutcome(source=ds.table, status="skipped_unchanged"))
    except Exception as exc:
        log.exception("table extraction failed", extra={"fields": {"dataset": ds.name}})
        result.add(FileOutcome(source=ds.table, status="failed", error=f"{type(exc).__name__}: {exc}"))
    result.finished_at = datetime.now(UTC)
    log.info("table extracted", extra={"fields": {k: v for k, v in result.to_dict().items() if k != "warnings"}})
    return result
