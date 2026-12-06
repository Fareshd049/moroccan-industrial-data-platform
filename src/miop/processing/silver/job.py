"""Silver job: Bronze -> validated Silver tables + quarantine + metrics.

Datasets are processed in dependency order: reference data first (so that
foreign keys of transactional data are checked against *validated* masters).
Each run is a full, idempotent rebuild from Bronze; with Delta Lake every
overwrite is an ACID commit and older versions stay queryable (time travel).
"""

from __future__ import annotations

import json
from collections.abc import Callable
from datetime import UTC, datetime

from pyspark import StorageLevel
from pyspark.sql import DataFrame, SparkSession

from miop.common.config import Settings, get_settings
from miop.common.logging import get_logger
from miop.ingestion.utils.state import atomic_write_text
from miop.processing.lake import REJECT_COL, read_bronze, read_table, split_valid, to_quarantine, write_table
from miop.processing.silver import transforms as T

log = get_logger(__name__)


class SilverRunner:
    def __init__(self, spark: SparkSession, settings: Settings) -> None:
        self.spark = spark
        self.settings = settings
        self.metrics: dict[str, dict[str, object]] = {}

    def bronze(self, system: str, dataset: str) -> DataFrame:
        return read_bronze(self.spark, system, dataset, self.settings)

    def process(
        self,
        name: str,
        tagged: DataFrame,
        key_col: str,
        quarantine_cols: list[str] | Callable[[DataFrame], list[str]],
        drop_cols: tuple[str, ...] = (),
        partition_by: list[str] | None = None,
    ) -> DataFrame:
        started = datetime.now(UTC)
        tagged = tagged.persist(StorageLevel.MEMORY_AND_DISK)
        counts = {r[REJECT_COL]: r["count"] for r in tagged.groupBy(REJECT_COL).count().collect()}
        valid, rejects = split_valid(tagged)
        valid = valid.drop(*[c for c in drop_cols if c in valid.columns])
        write_table(valid, "silver", name, partition_by, self.settings)
        qcols = quarantine_cols(rejects) if callable(quarantine_cols) else quarantine_cols
        write_table(to_quarantine(rejects, name, key_col, qcols), "silver", f"quarantine/{name}", None, self.settings)
        tagged.unpersist()
        n_valid = int(counts.get(None, 0))
        reasons = {k: int(v) for k, v in sorted(counts.items(), key=lambda kv: -kv[1]) if k}
        self.metrics[name] = {
            "input_rows": n_valid + sum(reasons.values()),
            "valid_rows": n_valid,
            "rejected_rows": sum(reasons.values()),
            "reject_reasons": reasons,
            "duration_s": round((datetime.now(UTC) - started).total_seconds(), 1),
        }
        log.info("silver table written", extra={"fields": {"table": name, **self.metrics[name]}})
        return read_table(self.spark, "silver", name, self.settings)


def _business_cols(df: DataFrame) -> list[str]:
    return [c for c in df.columns if not c.startswith("_")]


def run_silver(spark: SparkSession | None = None, settings: Settings | None = None) -> dict[str, dict[str, object]]:
    from miop.processing.spark_session import get_spark

    settings = settings or get_settings()
    spark = spark or get_spark("miop-silver")
    r = SilverRunner(spark, settings)
    raw_json = ["raw_payload"]

    depts = r.process("departments", T.departments(r.bronze("erp", "departments")), "department_id", _business_cols)
    locs = r.process("locations", T.locations(r.bronze("erp", "locations")), "location_id", _business_cols)
    vehs = r.process("vehicles", T.vehicles(r.bronze("erp", "vehicles"), depts, locs), "vehicle_id", _business_cols)
    drvs = r.process(
        "drivers",
        T.drivers(r.bronze("hr_system", "drivers"), depts, settings.pii_hash_salt),
        "driver_id",
        ["driver_id", "department_id", "license_class"],  # never copy PII into quarantine
    )
    asg = r.process(
        "driver_assignments",
        T.driver_assignments(r.bronze("tms_postgres", "driver_assignments"), vehs, drvs),
        "assignment_id",
        raw_json,
        drop_cols=("raw_payload",),
    )
    r.process(
        "fuel_prices",
        T.fuel_prices(r.bronze("fuel_price_publisher", "fuel_prices")),
        "price_id",
        raw_json,
        drop_cols=("raw_payload",),
    )
    r.process(
        "weather_daily",
        T.weather(r.bronze("weather_provider", "weather_daily")),
        "city",
        raw_json,
        drop_cols=("raw_payload",),
    )
    r.process(
        "operations",
        T.operations(r.bronze("tms_postgres", "operations"), vehs, drvs, locs),
        "operation_id",
        raw_json,
        drop_cols=("raw_payload",),
    )
    fuel_bronze = r.bronze("fuel_card_provider", "fuel_transactions")
    fuel_raw_cols = [f"raw_{c}" for c in fuel_bronze.columns if not c.startswith("_") and c != "ingestion_date"]
    r.process(
        "fuel_transactions",
        T.fuel_transactions(fuel_bronze, vehs, drvs, locs, asg),
        "transaction_id",
        fuel_raw_cols,
        drop_cols=(*fuel_raw_cols, "_record_hash", "_tank"),
    )
    maint = r.process(
        "maintenance_work_orders",
        T.maintenance(r.bronze("cmms", "maintenance_work_orders"), vehs, locs),
        "work_order_id",
        raw_json,
        drop_cols=("raw_payload",),
    )
    parts = T.maintenance_parts(maint)
    write_table(parts, "silver", "maintenance_parts", None, settings)
    r.metrics["maintenance_parts"] = {
        "input_rows": parts.count(),
        "valid_rows": parts.count(),
        "rejected_rows": 0,
        "reject_reasons": {},
    }
    r.process(
        "telemetry_pings",
        T.telemetry(r.bronze("telematics", "telemetry_pings"), vehs),
        "vehicle_id",
        raw_json,
        drop_cols=("raw_payload",),
        partition_by=["event_date"],
    )

    report = {
        "run_at": datetime.now(UTC).isoformat(),
        "lake_format": "delta" if settings.lake_use_delta else "parquet",
        "tables": r.metrics,
    }
    atomic_write_text(settings.lake.state / "runs" / "silver_metrics.json", json.dumps(report, indent=1))
    return r.metrics
