"""Gold job: Silver -> star schema, anomalies and KPI datasets (Delta/Parquet)."""

from __future__ import annotations

import json
from datetime import UTC, date, datetime

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from miop.common.config import Settings, get_settings
from miop.common.logging import get_logger
from miop.ingestion.utils.state import atomic_write_text
from miop.processing.gold import dimensions as D
from miop.processing.gold import facts as FX
from miop.processing.lake import read_table, write_table

log = get_logger(__name__)

GOLD_TABLES = (
    "dim_date",
    "dim_department",
    "dim_location",
    "dim_vehicle",
    "dim_driver",
    "fact_fuel_transactions",
    "fact_vehicle_operations",
    "fact_maintenance",
    "fuel_anomalies",
    "vehicle_daily_telemetry",
    "kpi_vehicle_monthly",
)


def _data_window(spark: SparkSession, settings: Settings) -> tuple[date, date]:
    ops = read_table(spark, "silver", "operations", settings)
    row = ops.agg(F.min("operation_date").alias("lo"), F.max("operation_date").alias("hi")).collect()[0]
    return row["lo"], row["hi"]


def run_gold(spark: SparkSession | None = None, settings: Settings | None = None) -> dict[str, int]:
    from miop.processing.spark_session import get_spark

    settings = settings or get_settings()
    spark = spark or get_spark("miop-gold")

    def silver(name: str):
        return read_table(spark, "silver", name, settings)

    lo, hi = _data_window(spark, settings)
    cal_start = date(lo.year, lo.month, 1)
    cal_end = date(hi.year + (hi.month == 12), hi.month % 12 + 1, 1)  # first day of the next month
    as_of = hi
    vehicles = silver("vehicles")
    operations = silver("operations")
    maintenance = silver("maintenance_work_orders")

    counts: dict[str, int] = {}

    def save(name: str, df, partition_by=None) -> None:
        write_table(df, "gold", name, partition_by, settings)
        counts[name] = read_table(spark, "gold", name, settings).count()
        log.info("gold table written", extra={"fields": {"table": name, "rows": counts[name]}})

    save("dim_date", D.dim_date(spark, cal_start, cal_end))
    save("dim_department", D.dim_department(spark, silver("departments")))
    save("dim_location", D.dim_location(spark, silver("locations")))
    save("dim_vehicle", D.dim_vehicle(spark, vehicles, as_of))
    save("dim_driver", D.dim_driver(spark, silver("drivers"), as_of))

    consumption = FX.fuel_consumption(silver("fuel_transactions"), vehicles).cache()
    anomalies = FX.fuel_anomalies(consumption).cache()
    save("fuel_anomalies", anomalies)
    save("fact_fuel_transactions", FX.fact_fuel_transactions(consumption, anomalies))
    save("fact_vehicle_operations", FX.fact_vehicle_operations(operations))
    save("fact_maintenance", FX.fact_maintenance(maintenance, vehicles))
    save("vehicle_daily_telemetry", FX.vehicle_daily_telemetry(silver("telemetry_pings")))
    save(
        "kpi_vehicle_monthly",
        FX.kpi_vehicle_monthly(vehicles, operations, consumption, maintenance, anomalies, lo, hi),
    )
    consumption.unpersist()
    anomalies.unpersist()

    atomic_write_text(
        settings.lake.state / "runs" / "gold_metrics.json",
        json.dumps({"run_at": datetime.now(UTC).isoformat(), "window": [str(lo), str(hi)], "tables": counts}, indent=1),
    )
    return counts
