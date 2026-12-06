"""Integration tests against the PostgreSQL 16 container (host port 5433) or the CI postgres service.

Marked ``integration``; skipped automatically when credentials are not configured or the server is down.
Tests that reset/modify ``source_ops`` only run when ``MIOP_IT_ALLOW_RESET=1`` (set in CI, never by default),
so a local run cannot wipe the seeded operational data.
"""

from __future__ import annotations

import dataclasses
import os
import shutil
from pathlib import Path

import psycopg2
import pytest

from miop.common.config import LakePaths, MissingSettingError, get_settings
from miop.common.db import pg_connection

pytestmark = pytest.mark.integration
destructive = pytest.mark.skipif(
    os.getenv("MIOP_IT_ALLOW_RESET") != "1", reason="modifies source_ops; set MIOP_IT_ALLOW_RESET=1 (CI only)"
)


@pytest.fixture(scope="module")
def settings(small_lake: Path, tmp_path_factory: pytest.TempPathFactory):
    get_settings.cache_clear()
    base = get_settings()
    try:
        with pg_connection(base.warehouse) as conn, conn.cursor() as cur:
            cur.execute("SELECT 1")
    except (MissingSettingError, psycopg2.OperationalError) as exc:
        pytest.skip(f"warehouse database not available: {type(exc).__name__}")
    root = tmp_path_factory.mktemp("it_lake")
    shutil.copytree(small_lake / "sources", root / "sources")
    return dataclasses.replace(base, lake=LakePaths(root=root))


def _count(settings, table: str) -> int:
    with pg_connection(settings.warehouse) as conn, conn.cursor() as cur:
        cur.execute(f"SELECT count(*) FROM {table}")  # fixed identifiers from the test, never user input
        return int(cur.fetchone()[0])


@destructive
def test_seed_is_idempotent(settings) -> None:
    from miop.source_db.seed import seed_source_db

    with pg_connection(settings.warehouse) as conn, conn.cursor() as cur:
        cur.execute("DROP SCHEMA IF EXISTS source_ops CASCADE; CREATE SCHEMA source_ops")
    first = seed_source_db(settings)
    second = seed_source_db(settings)
    assert first["operations"] > 0 and second["operations"] == 0
    assert _count(settings, "source_ops.operations") == first["operations"]


@destructive
def test_incremental_db_extraction(settings) -> None:
    from miop.ingestion.database.postgres_ingestion import DB_DATASETS_BY_NAME, ingest_table

    ds = DB_DATASETS_BY_NAME["operations"]
    first = ingest_table(ds, settings, "it-1")
    assert first.status == "success" and first.rows_ingested == _count(settings, "source_ops.operations")
    # only the look-back window is re-read on the next run
    second = ingest_table(ds, settings, "it-2")
    assert second.rows_ingested < first.rows_ingested / 10
    # a source-side update is picked up by the watermark
    with pg_connection(settings.warehouse) as conn, conn.cursor() as cur:
        cur.execute(
            "UPDATE source_ops.operations SET status = 'cancelled', updated_at = now() + interval '1 day' "
            "WHERE operation_id = 1"
        )
    third = ingest_table(ds, settings, "it-3")
    assert third.rows_ingested >= 1


def test_api_role_is_read_only(settings) -> None:
    with pytest.raises(psycopg2.Error), pg_connection(settings.api_reader) as conn, conn.cursor() as cur:
        cur.execute("CREATE TABLE warehouse.should_fail (id int)")


def test_api_health_against_real_database(settings, monkeypatch) -> None:
    from fastapi.testclient import TestClient

    from miop.api import db as api_db
    from miop.api.main import app

    monkeypatch.setattr(api_db, "_db", None)
    body = TestClient(app).get("/health").json()
    assert body["database"] == "up"
