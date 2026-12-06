"""Load the generated operational data into ``source_ops`` (simulated OLTP system).

``until`` lets the demo replay history: seed up to a date, run the pipeline,
then seed the remaining period and watch the incremental extraction pick up
only the new rows. Rows already present are never duplicated (ON CONFLICT).
"""

from __future__ import annotations

from datetime import date
from pathlib import Path

import pandas as pd

from miop.common.config import Settings
from miop.common.db import copy_dataframe, pg_connection, run_sql_file
from miop.common.logging import get_logger

log = get_logger(__name__)
SCHEMA_SQL = Path(__file__).with_name("schema.sql")

TABLES = {
    "driver_assignments": "assignment_id",
    "operations": "operation_id",
}


def seed_source_db(settings: Settings, until: date | None = None) -> dict[str, int]:
    src = settings.lake.sources / "source_ops"
    inserted: dict[str, int] = {}
    with pg_connection(settings.warehouse) as conn:
        run_sql_file(conn, SCHEMA_SQL)
        for table, pk in TABLES.items():
            df = pd.read_csv(src / f"{table}.csv", dtype=str, keep_default_na=False)
            df = df.replace({"": None})
            if until is not None:
                df = df[pd.to_datetime(df["created_at"]).dt.date <= until]
            with conn.cursor() as cur:
                cur.execute(f"CREATE TEMP TABLE tmp_{table} (LIKE source_ops.{table}) ON COMMIT DROP")
            copy_dataframe(conn, df, f"tmp_{table}")
            with conn.cursor() as cur:
                cur.execute(f"INSERT INTO source_ops.{table} SELECT * FROM tmp_{table} ON CONFLICT ({pk}) DO NOTHING")
                inserted[table] = cur.rowcount
    log.info("source_ops seeded", extra={"fields": {"until": str(until), **inserted}})
    return inserted
