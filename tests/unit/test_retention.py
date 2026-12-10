"""Bronze retention: only superseded, old deliveries of file feeds are removed."""

from __future__ import annotations

import dataclasses
import json
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pandas as pd
import pytest

from miop.common.config import LakePaths, get_settings
from miop.ingestion.utils.bronze import BronzeWriter
from miop.maintenance.retention import plan_dataset, run_bronze_retention

NOW = datetime(2026, 12, 10, 3, 0, tzinfo=UTC)


@pytest.fixture
def settings(tmp_path: Path):
    return dataclasses.replace(get_settings(), lake=LakePaths(root=tmp_path / "lake"), bronze_retention_days=30)


def _deliver(settings, system: str, dataset: str, source: str, days_ago: int, part: str) -> Path:
    writer = BronzeWriter(settings.lake.bronze, system, dataset)
    df = pd.DataFrame({"id": ["1", "2"], "value": [part, part]})
    path, _ = writer.write(
        df,
        batch_id=part,
        source_name=source,
        source_format="csv",
        part_name=part,
        ingested_at=NOW - timedelta(days=days_ago),
    )
    return path


def test_plan_keeps_latest_and_recent_deliveries(settings) -> None:
    old = _deliver(settings, "cmms", "maintenance_work_orders", "cmms/work_orders_2026-10.csv", 40, "a")
    older = _deliver(settings, "cmms", "maintenance_work_orders", "cmms/work_orders_2026-10.csv", 35, "b")
    recent = _deliver(settings, "cmms", "maintenance_work_orders", "cmms/work_orders_2026-10.csv", 10, "c")
    latest = _deliver(settings, "cmms", "maintenance_work_orders", "cmms/work_orders_2026-10.csv", 1, "d")
    single_old = _deliver(settings, "cmms", "maintenance_work_orders", "cmms/work_orders_2026-09.csv", 90, "e")

    plan = plan_dataset(settings.lake.bronze / "cmms" / "maintenance_work_orders", "cmms/work_orders", 30, NOW)

    assert set(plan.to_delete) == {old, older}
    assert plan.parts == 5 and plan.source_files == 2 and plan.deleted_parts == 2
    for kept in (recent, latest, single_old):
        assert kept not in plan.to_delete


def test_dry_run_deletes_nothing(settings) -> None:
    a = _deliver(settings, "cmms", "maintenance_work_orders", "cmms/wo.csv", 60, "a")
    b = _deliver(settings, "cmms", "maintenance_work_orders", "cmms/wo.csv", 1, "b")

    results = run_bronze_retention(settings, dry_run=True, now=NOW)

    assert a.exists() and b.exists()
    assert sum(r.deleted_parts for r in results) == 1
    report = json.loads(next((settings.lake.state / "runs").glob("bronze_retention_*.json")).read_text())
    assert report["dry_run"] is True and report["retention_days"] == 30


def test_run_deletes_superseded_parts_and_empty_folders(settings) -> None:
    a = _deliver(settings, "cmms", "maintenance_work_orders", "cmms/wo.csv", 60, "a")
    b = _deliver(settings, "cmms", "maintenance_work_orders", "cmms/wo.csv", 1, "b")

    run_bronze_retention(settings, now=NOW)

    assert not a.exists() and not a.parent.exists()
    assert b.exists()


def test_incremental_datasets_are_never_touched(settings) -> None:
    """PostgreSQL / REST parts hold different rows, not re-deliveries: out of scope even if old."""
    parts = [_deliver(settings, "tms_postgres", "trips", "tms.trips", days, f"p{days}") for days in (90, 60, 1)]

    run_bronze_retention(settings, retention_days=0, now=NOW)

    assert all(p.exists() for p in parts)


def test_negative_retention_is_rejected(settings) -> None:
    with pytest.raises(ValueError):
        run_bronze_retention(settings, retention_days=-1, now=NOW)
