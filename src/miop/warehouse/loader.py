"""Load the Gold star schema into the PostgreSQL warehouse.

Two steps:

1. **Stage** - Spark writes every Gold table to ``staging_load.<table>`` over
   JDBC (parallel, batched inserts).
2. **Publish** - one PostgreSQL transaction synchronises ``warehouse.*`` with
   the staged data: rows that disappeared upstream are deleted (facts first,
   then dimensions, so FKs always hold), then dimensions and facts are upserted
   (``INSERT ... ON CONFLICT DO UPDATE``).

Because publication is a single transaction, BI users and the API never see a
half-loaded warehouse, and re-running the load is idempotent.
"""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

from pyspark.sql import SparkSession

from miop.common.config import Settings, get_settings
from miop.common.db import pg_connection, run_sql_file
from miop.common.logging import get_logger
from miop.processing.lake import read_table

log = get_logger(__name__)


@dataclass(frozen=True)
class LoadSpec:
    gold_table: str
    target: str
    primary_key: tuple[str, ...]


# FK-safe order: parents before children (deletes run in reverse order)
LOAD_PLAN: tuple[LoadSpec, ...] = (
    LoadSpec("dim_date", "dim_date", ("date_key",)),
    LoadSpec("dim_department", "dim_department", ("department_key",)),
    LoadSpec("dim_location", "dim_location", ("location_key",)),
    LoadSpec("dim_vehicle", "dim_vehicle", ("vehicle_key",)),
    LoadSpec("dim_driver", "dim_driver", ("driver_key",)),
    LoadSpec("fact_fuel_transactions", "fact_fuel_transactions", ("transaction_id",)),
    LoadSpec("fact_vehicle_operations", "fact_vehicle_operations", ("operation_id",)),
    LoadSpec("fact_maintenance", "fact_maintenance", ("work_order_id",)),
    LoadSpec("fuel_anomalies", "fuel_anomalies", ("transaction_id", "anomaly_type")),
    LoadSpec("vehicle_daily_telemetry", "agg_vehicle_daily_telemetry", ("vehicle_id", "event_date")),
    LoadSpec("kpi_vehicle_monthly", "agg_kpi_vehicle_monthly", ("vehicle_id", "year_month")),
)

DDL_DIR = "warehouse/sql/ddl"


def apply_ddl(settings: Settings) -> None:
    ddl_files = sorted((settings.project_root / DDL_DIR).glob("*.sql"))
    with pg_connection(settings.warehouse) as conn:
        for path in ddl_files:
            run_sql_file(conn, Path(path))
    log.info("warehouse DDL applied", extra={"fields": {"files": [p.name for p in ddl_files]}})


def stage(spark: SparkSession, settings: Settings) -> dict[str, int]:
    props = {
        "user": settings.warehouse.user,
        "password": settings.warehouse.password,
        "driver": "org.postgresql.Driver",
        "batchsize": "10000",
        "reWriteBatchedInserts": "true",
    }
    staged: dict[str, int] = {}
    for spec in LOAD_PLAN:
        df = read_table(spark, "gold", spec.gold_table, settings)
        df.write.jdbc(settings.warehouse.jdbc_url(), f"staging_load.{spec.target}", mode="overwrite", properties=props)
        staged[spec.target] = df.count()
    return staged


def _columns(cur, schema: str, table: str) -> list[str]:
    cur.execute(
        "SELECT column_name FROM information_schema.columns WHERE table_schema = %s AND table_name = %s "
        "ORDER BY ordinal_position",
        (schema, table),
    )
    return [r[0] for r in cur.fetchall()]


def publish(settings: Settings) -> dict[str, int]:
    """Synchronise warehouse.* with staging_load.* in ONE transaction."""
    counts: dict[str, int] = {}
    with pg_connection(settings.warehouse) as conn, conn.cursor() as cur:
        cur.execute("SET LOCAL TIME ZONE 'UTC'")
        for spec in reversed(LOAD_PLAN):
            match = " AND ".join(f"s.{c} = w.{c}" for c in spec.primary_key)
            cur.execute(
                f"DELETE FROM warehouse.{spec.target} w "
                f"WHERE NOT EXISTS (SELECT 1 FROM staging_load.{spec.target} s WHERE {match})"
            )
            if cur.rowcount:
                log.info("stale rows deleted", extra={"fields": {"table": spec.target, "rows": cur.rowcount}})
        for spec in LOAD_PLAN:
            target_cols = _columns(cur, "warehouse", spec.target)
            staged_cols = set(_columns(cur, "staging_load", spec.target))
            cols = [c for c in target_cols if c in staged_cols]
            missing = [c for c in target_cols if c not in staged_cols]
            if missing:
                log.warning("columns not provided by gold", extra={"fields": {"table": spec.target, "cols": missing}})
            col_list = ", ".join(cols)
            updates = ", ".join(f"{c} = EXCLUDED.{c}" for c in cols if c not in spec.primary_key)
            cur.execute(
                f"INSERT INTO warehouse.{spec.target} ({col_list}) "
                f"SELECT {col_list} FROM staging_load.{spec.target} "
                f"ON CONFLICT ({', '.join(spec.primary_key)}) DO UPDATE SET {updates}"
            )
            cur.execute(f"SELECT count(*) FROM warehouse.{spec.target}")
            counts[spec.target] = cur.fetchone()[0]
        cur.execute("ANALYZE")  # refresh planner statistics after a bulk load
    log.info("warehouse published", extra={"fields": counts})
    return counts


def load_warehouse(spark: SparkSession | None = None, settings: Settings | None = None) -> dict[str, int]:
    from miop.processing.spark_session import get_spark

    settings = settings or get_settings()
    spark = spark or get_spark("miop-warehouse-load")
    apply_ddl(settings)
    staged = stage(spark, settings)
    published = publish(settings)
    for table, n in staged.items():
        if published[table] != n:
            raise RuntimeError(f"row count mismatch for {table}: staged {n}, warehouse {published[table]}")
    return published
