"""Read-only database access for the API (connection pool + query helper)."""

from __future__ import annotations

import threading
from decimal import Decimal
from typing import Any, Protocol

from psycopg2 import OperationalError
from psycopg2.extras import RealDictCursor
from psycopg2.pool import ThreadedConnectionPool

from miop.common.config import get_settings


class DatabaseUnavailableError(RuntimeError):
    """The warehouse cannot be reached (mapped to HTTP 503)."""


class Database(Protocol):
    def fetch_all(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]: ...

    def ping(self) -> bool: ...


def _plain(row: dict[str, Any]) -> dict[str, Any]:
    """Decimal -> float so that responses serialise as JSON numbers."""
    return {k: float(v) if isinstance(v, Decimal) else v for k, v in row.items()}


class PostgresDatabase:
    """Thread-safe pool of read-only sessions using the least-privilege API role."""

    def __init__(self, minconn: int = 1, maxconn: int = 8) -> None:
        self._minconn, self._maxconn = minconn, maxconn
        self._pool: ThreadedConnectionPool | None = None
        self._lock = threading.Lock()

    def _get_pool(self) -> ThreadedConnectionPool:
        with self._lock:
            if self._pool is None:
                try:
                    self._pool = ThreadedConnectionPool(
                        self._minconn, self._maxconn, **get_settings().api_reader.dsn_kwargs()
                    )
                except OperationalError as exc:
                    raise DatabaseUnavailableError(str(exc).splitlines()[0]) from exc
            return self._pool

    def fetch_all(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
        pool = self._get_pool()
        conn = pool.getconn()
        try:
            conn.set_session(readonly=True, autocommit=True)
            with conn.cursor(cursor_factory=RealDictCursor) as cur:
                cur.execute("SET statement_timeout = '15s'")
                cur.execute(sql, params or {})
                return [_plain(dict(r)) for r in cur.fetchall()]
        except OperationalError as exc:
            pool.putconn(conn, close=True)
            conn = None
            raise DatabaseUnavailableError(str(exc).splitlines()[0]) from exc
        finally:
            if conn is not None:
                pool.putconn(conn)

    def ping(self) -> bool:
        try:
            return self.fetch_all("SELECT 1 AS ok")[0]["ok"] == 1
        except DatabaseUnavailableError:
            return False

    def close(self) -> None:
        if self._pool is not None:
            self._pool.closeall()


_db: PostgresDatabase | None = None


def get_db() -> Database:
    """FastAPI dependency (overridden in tests)."""
    global _db  # noqa: PLW0603 - process-wide pool
    if _db is None:
        _db = PostgresDatabase()
    return _db
