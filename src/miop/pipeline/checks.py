"""Pre-flight checks: are the sources available before we start extracting?"""

from __future__ import annotations

from typing import Any

import requests

from miop.common.config import Settings
from miop.common.db import pg_connection
from miop.ingestion.files.datasets import FILE_DATASETS


class SourceUnavailableError(RuntimeError):
    """A source system is unreachable: fail fast (Airflow retries the task)."""


def check_sources(settings: Settings, raise_on_failure: bool = True) -> dict[str, dict[str, Any]]:
    out: dict[str, dict[str, Any]] = {}

    missing = [d.name for d in FILE_DATASETS if not list(settings.lake.raw.glob(d.pattern))]
    out["landing_zone"] = {"ok": not missing, "missing_feeds": missing}

    try:
        r = requests.get(f"{settings.external_api_url}/health", timeout=5)
        out["external_api"] = {"ok": r.status_code == 200, "status_code": r.status_code}
    except requests.RequestException as exc:
        out["external_api"] = {"ok": False, "error": type(exc).__name__}

    try:
        with pg_connection(settings.warehouse) as conn, conn.cursor() as cur:
            cur.execute(
                "SELECT count(*) FROM information_schema.tables WHERE table_schema = 'source_ops' "
                "AND table_name IN ('operations', 'driver_assignments')"
            )
            n = cur.fetchone()[0]
        out["operational_db"] = {"ok": n == 2, "source_tables": n}
    except Exception as exc:  # psycopg2.OperationalError and friends
        out["operational_db"] = {"ok": False, "error": f"{type(exc).__name__}: {str(exc)[:120]}"}

    if raise_on_failure and not all(v["ok"] for v in out.values()):
        raise SourceUnavailableError(f"source check failed: {out}")
    return out
