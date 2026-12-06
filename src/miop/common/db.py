"""PostgreSQL helpers (psycopg2): connections, SQL files, bulk COPY."""

from __future__ import annotations

import io
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path

import pandas as pd
import psycopg2
import psycopg2.extensions

from miop.common.config import PostgresSettings

PgConnection = psycopg2.extensions.connection


@contextmanager
def pg_connection(settings: PostgresSettings, autocommit: bool = False) -> Iterator[PgConnection]:
    """Open a connection; commit on success, roll back on error, always close."""
    conn = psycopg2.connect(**settings.dsn_kwargs())
    conn.autocommit = autocommit
    try:
        yield conn
        if not autocommit:
            conn.commit()
    except BaseException:
        if not autocommit:
            conn.rollback()
        raise
    finally:
        conn.close()


def run_sql_file(conn: PgConnection, path: Path) -> None:
    """Execute a SQL script (statements separated by ';') in the current transaction."""
    with conn.cursor() as cur:
        cur.execute(path.read_text(encoding="utf-8"))


def copy_dataframe(conn: PgConnection, df: pd.DataFrame, table: str, columns: list[str] | None = None) -> int:
    """Bulk-load a DataFrame with COPY (orders of magnitude faster than INSERTs)."""
    columns = columns or list(df.columns)
    buf = io.StringIO()
    df[columns].to_csv(buf, index=False, header=False, na_rep="\\N")
    buf.seek(0)
    cols = ", ".join(f'"{c}"' for c in columns)
    with conn.cursor() as cur:
        cur.copy_expert(f"COPY {table} ({cols}) FROM STDIN WITH (FORMAT csv, NULL '\\N')", buf)
    return len(df)


def fetch_df(conn: PgConnection, sql: str, params: dict | tuple | None = None) -> pd.DataFrame:
    with conn.cursor() as cur:
        cur.execute(sql, params)
        cols = [d.name for d in cur.description]
        return pd.DataFrame(cur.fetchall(), columns=cols)
