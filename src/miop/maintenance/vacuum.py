"""Delta VACUUM for Silver, quarantine and Gold tables.

Every run fully overwrites Silver and Gold. Delta keeps the files of previous versions (time travel) until
they are vacuumed, so storage grows with every run. VACUUM removes files that are no longer referenced by
any table version younger than the retention period.

The default retention (168 h) is Delta's safety minimum: it protects readers of older versions and runs that
are still writing. A lower value disables Delta's ``retentionDurationCheck`` for the session and must only
be used when no pipeline run is active.
"""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

from pyspark.sql import SparkSession

from miop.common.config import Settings, get_settings
from miop.common.logging import get_logger

log = get_logger(__name__)

DELTA_MIN_RETENTION_HOURS = 168


@dataclass(frozen=True)
class VacuumResult:
    table: str
    files_listed: int | None  # files a DRY RUN would delete; Delta does not list them on a real run
    bytes_before: int
    bytes_after: int


def delta_tables(settings: Settings) -> list[Path]:
    """Every Delta table under Silver (incl. quarantine) and Gold: folders holding a ``_delta_log``."""
    roots = (settings.lake.silver, settings.lake.gold)
    return sorted(log_dir.parent for root in roots if root.exists() for log_dir in root.rglob("_delta_log"))


def _size(path: Path) -> int:
    return sum(f.stat().st_size for f in path.rglob("*") if f.is_file())


def run_vacuum(
    spark: SparkSession | None = None,
    settings: Settings | None = None,
    retention_hours: int | None = None,
    dry_run: bool = False,
) -> list[VacuumResult]:
    settings = settings or get_settings()
    if not settings.lake_use_delta:
        log.info("lake is plain Parquet (LAKE_USE_DELTA=false): nothing to vacuum")
        return []
    from miop.processing.spark_session import get_spark

    spark = spark or get_spark("miop-vacuum")
    hours = settings.delta_vacuum_retention_hours if retention_hours is None else retention_hours
    if hours < 0:
        raise ValueError("retention_hours must be >= 0")
    if hours < DELTA_MIN_RETENTION_HOURS:
        log.warning("vacuum retention below Delta's safety minimum", extra={"fields": {"hours": hours}})
        spark.conf.set("spark.databricks.delta.retentionDurationCheck.enabled", "false")

    results: list[VacuumResult] = []
    for table in delta_tables(settings):
        before = _size(table)
        rows = spark.sql(f"VACUUM delta.`{table.as_posix()}` RETAIN {hours} HOURS{' DRY RUN' if dry_run else ''}")
        listed = rows.count() if dry_run else None
        after = before if dry_run else _size(table)
        name = table.relative_to(settings.lake.root).as_posix()
        results.append(VacuumResult(name, listed, before, after))
        log.info(
            "delta vacuum",
            extra={
                "fields": {
                    "table": name,
                    "dry_run": dry_run,
                    "mb_before": round(before / 1e6, 1),
                    "mb_after": round(after / 1e6, 1),
                    "files_listed": listed,
                }
            },
        )
    return results
