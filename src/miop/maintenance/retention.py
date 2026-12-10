"""Bronze retention for file-delivery datasets.

A file feed (ERP, HR, fuel card, CMMS, telematics) re-delivers *whole files*. Silver already reads only the
latest delivery of each source file (``latest_delivery(df, ["_source_name"])``), so older deliveries are
dead weight once nothing needs them for audit or replay.

Rule, per Bronze part file (one part = one delivery of one source file, written by ``BronzeWriter``):

* delete it only if a **newer delivery of the same source file** exists in Bronze, **and**
* it was ingested more than ``retention_days`` ago (audit / debugging window).

Never touched: the latest delivery of every file, parts that contain more than one delivery (unexpected
layout: left alone rather than guessed), and incremental datasets (PostgreSQL / REST), whose parts hold
*different* rows and are never superseded by a newer file.
"""

from __future__ import annotations

import json
from collections import defaultdict
from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pyarrow.compute as pc
import pyarrow.parquet as pq

from miop.common.config import Settings, get_settings
from miop.common.logging import get_logger
from miop.ingestion.files.datasets import FILE_DATASETS
from miop.ingestion.utils.state import atomic_write_text

log = get_logger(__name__)


@dataclass(frozen=True)
class Delivery:
    path: Path
    source_name: str
    ingested_at: datetime
    size_bytes: int


@dataclass
class DatasetRetention:
    dataset: str
    parts: int = 0
    source_files: int = 0
    deleted_parts: int = 0
    deleted_bytes: int = 0
    skipped_ambiguous: int = 0
    to_delete: list[Path] = field(default_factory=list, repr=False)


def _read_delivery(path: Path) -> Delivery | None:
    """Identify the delivery a part holds; ``None`` if it holds several (never deleted)."""
    table = pq.read_table(path, columns=["_source_name", "_ingested_at"])
    if table.num_rows == 0:
        return None
    names = pc.unique(table.column("_source_name"))
    ingested = pc.unique(table.column("_ingested_at"))
    if len(names) != 1 or len(ingested) != 1:
        return None
    ts = ingested[0].as_py()
    if ts.tzinfo is None:
        ts = ts.replace(tzinfo=UTC)
    return Delivery(path, names[0].as_py(), ts, path.stat().st_size)


def plan_dataset(root: Path, dataset: str, retention_days: int, now: datetime) -> DatasetRetention:
    """Decide which parts of one Bronze dataset can be deleted (pure planning, nothing is removed)."""
    result = DatasetRetention(dataset)
    cutoff = now - timedelta(days=retention_days)
    by_file: dict[str, list[Delivery]] = defaultdict(list)
    for part in sorted(root.glob("ingestion_date=*/*.parquet")):
        result.parts += 1
        delivery = _read_delivery(part)
        if delivery is None:
            result.skipped_ambiguous += 1
            continue
        by_file[delivery.source_name].append(delivery)
    result.source_files = len(by_file)
    for deliveries in by_file.values():
        newest = max(d.ingested_at for d in deliveries)
        for d in deliveries:
            if d.ingested_at < newest and d.ingested_at < cutoff:
                result.to_delete.append(d.path)
                result.deleted_parts += 1
                result.deleted_bytes += d.size_bytes
    return result


def _remove(paths: list[Path]) -> None:
    folders = {p.parent for p in paths}
    for p in paths:
        p.unlink(missing_ok=True)
    for folder in folders:  # drop ingestion_date=... folders left empty
        if folder.exists() and not any(folder.iterdir()):
            folder.rmdir()


def run_bronze_retention(
    settings: Settings | None = None,
    retention_days: int | None = None,
    dry_run: bool = False,
    now: datetime | None = None,
) -> list[DatasetRetention]:
    """Apply (or, with ``dry_run``, only report) the retention rule to every file-delivery dataset."""
    settings = settings or get_settings()
    days = settings.bronze_retention_days if retention_days is None else retention_days
    if days < 0:
        raise ValueError("retention_days must be >= 0")
    now = now or datetime.now(UTC)
    results: list[DatasetRetention] = []
    for ds in FILE_DATASETS:
        root = settings.lake.bronze / ds.source_system / ds.name
        if not root.exists():
            continue
        plan = plan_dataset(root, f"{ds.source_system}/{ds.name}", days, now)
        if not dry_run and plan.to_delete:
            _remove(plan.to_delete)
        results.append(plan)
        log.info(
            "bronze retention",
            extra={
                "fields": {
                    "dataset": plan.dataset,
                    "dry_run": dry_run,
                    "parts": plan.parts,
                    "deleted_parts": plan.deleted_parts,
                    "deleted_mb": round(plan.deleted_bytes / 1e6, 1),
                    "skipped_ambiguous": plan.skipped_ambiguous,
                }
            },
        )
    report = {
        "run_at": now.isoformat(timespec="seconds"),
        "retention_days": days,
        "dry_run": dry_run,
        "datasets": [{k: v for k, v in asdict(r).items() if k != "to_delete"} for r in results],
    }
    atomic_write_text(
        settings.lake.state / "runs" / f"bronze_retention_{now:%Y%m%dT%H%M%S}.json", json.dumps(report, indent=1)
    )
    return results
