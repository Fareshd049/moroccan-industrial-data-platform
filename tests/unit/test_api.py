"""Analytics API: routing, validation, error handling (fake database, no Postgres needed)."""

from __future__ import annotations

import json
from typing import Any

import pytest
from fastapi.testclient import TestClient

from miop.api.db import DatabaseUnavailableError, get_db
from miop.api.main import app
from miop.common.config import get_settings

SUMMARY = [
    {
        "department_id": "DEP01",
        "department_name": "Mining Haulage",
        "vehicles": 145,
        "distance_km": 1.2e6,
        "fuel_l": 4.1e5,
        "fuel_cost_mad": 4.6e6,
        "maintenance_cost_mad": 9.9e5,
        "road_fuel_l_per_100km": 38.2,
        "utilization_rate": 0.81,
        "availability_rate": 0.97,
        "downtime_days": 900,
        "breakdowns": 12,
        "anomalous_transactions": 40,
        "period_start": "2025-12-01",
        "period_end": "2026-11-01",
    },
    {
        "department_id": "ALL",
        "department_name": "Whole fleet",
        "vehicles": 560,
        "distance_km": 5e6,
        "fuel_l": 1.5e6,
        "fuel_cost_mad": 1.7e7,
        "maintenance_cost_mad": 3e6,
        "road_fuel_l_per_100km": 24.0,
        "utilization_rate": 0.8,
        "availability_rate": 0.97,
        "downtime_days": 3000,
        "breakdowns": 40,
        "anomalous_transactions": 150,
        "period_start": "2025-12-01",
        "period_end": "2026-11-01",
    },
]


class FakeDb:
    def __init__(self, fail: bool = False) -> None:
        self.fail = fail
        self.calls: list[tuple[str, dict | None]] = []

    def ping(self) -> bool:
        return not self.fail

    def fetch_all(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:  # noqa: PLR0911
        if self.fail:
            raise DatabaseUnavailableError("connection refused")
        self.calls.append((sql, params))
        if "mart_fleet_summary" in sql:
            return SUMMARY
        if "mart_vehicle_scorecard" in sql:
            if params and params["v"] == "V00001":
                return [
                    {
                        "vehicle_id": "V00001",
                        "vehicle_type": "heavy_truck",
                        "vehicle_category": "road",
                        "department_name": "Port Logistics",
                        "vehicle_age_years": 5,
                        "fuel_l": 30000.0,
                    }
                ]
            return []
        if "mart_fleet_monthly_performance" in sql:
            return [
                {
                    "year_month": "2026-01",
                    "distance_km": 9000.0,
                    "engine_hours": 160.0,
                    "fuel_l": 3100.0,
                    "fuel_cost_mad": 35000.0,
                    "fuel_l_per_100km": 34.4,
                    "fuel_l_per_hour": None,
                    "utilization_rate": 0.85,
                    "downtime_days": 1,
                    "maintenance_cost_mad": 2500.0,
                    "anomalous_transactions": 0,
                }
            ]
        if "mart_fuel_efficiency" in sql:
            return [
                {
                    "year_month": "2026-01",
                    "department_id": "DEP02",
                    "department_name": "Port Logistics",
                    "vehicle_type": "heavy_truck",
                    "vehicle_category": "road",
                    "vehicles": 60,
                    "distance_km": 5e5,
                    "engine_hours": 9000.0,
                    "fuel_l": 1.7e5,
                    "fuel_cost_mad": 1.9e6,
                    "fuel_l_per_100km": 34.0,
                    "fuel_l_per_hour": None,
                    "consumption_vs_nominal": 1.07,
                }
            ]
        if "mart_maintenance_summary" in sql:
            return [
                {
                    "maintenance_type": "breakdown",
                    "work_orders": 40,
                    "open_work_orders": 2,
                    "total_cost_mad": 2.1e6,
                    "parts_cost_mad": 1.7e6,
                    "labor_cost_mad": 4e5,
                    "downtime_hours": 4000.0,
                    "mttr_hours": 100.0,
                }
            ]
        if "mart_fuel_anomalies" in sql:
            return [
                {
                    "transaction_id": "FT00000001",
                    "anomaly_type": "sustained_overconsumption",
                    "severity": "medium",
                    "transaction_date": "2026-03-01",
                    "vehicle_id": "V00176",
                    "vehicle_type": "heavy_truck",
                    "department_name": "Port Logistics",
                    "metric_value": 1.38,
                    "threshold": 1.25,
                    "quantity_l": 300.0,
                    "amount_mad": 3400.0,
                }
            ]
        return []


@pytest.fixture()
def fake_db():
    db = FakeDb()
    app.dependency_overrides[get_db] = lambda: db
    yield db
    app.dependency_overrides.clear()


@pytest.fixture()
def client(fake_db) -> TestClient:
    return TestClient(app)


def test_health_ok(client) -> None:
    r = client.get("/health")
    assert r.status_code == 200 and r.json()["database"] == "up"


def test_health_degraded_when_db_down() -> None:
    app.dependency_overrides[get_db] = lambda: FakeDb(fail=True)
    try:
        r = TestClient(app).get("/health")
        assert r.status_code == 200 and r.json() == {"status": "degraded", "database": "down", "version": "0.1.0"}
    finally:
        app.dependency_overrides.clear()


def test_db_down_returns_503() -> None:
    app.dependency_overrides[get_db] = lambda: FakeDb(fail=True)
    try:
        r = TestClient(app).get("/fleet/summary")
        assert r.status_code == 503 and r.json()["error"] == "database_unavailable"
    finally:
        app.dependency_overrides.clear()


def test_fleet_summary_splits_total_and_departments(client) -> None:
    body = client.get("/fleet/summary").json()
    assert body["fleet"]["department_id"] == "ALL"
    assert [d["department_id"] for d in body["departments"]] == ["DEP01"]


def test_fuel_consumption_passes_filters_as_bind_parameters(client, fake_db) -> None:
    r = client.get("/fuel/consumption", params={"year_month_from": "2026-01", "department_id": "DEP02"})
    assert r.status_code == 200 and r.json()["count"] == 1
    sql, params = fake_db.calls[-1]
    assert params["ym_from"] == "2026-01" and params["dept"] == "DEP02"
    assert "DEP02" not in sql  # values are never interpolated into SQL


@pytest.mark.parametrize(
    ("url", "params"),
    [
        ("/fuel/consumption", {"year_month_from": "2026-13"}),
        ("/fuel/consumption", {"department_id": "DROP TABLE"}),
        ("/fuel/consumption", {"limit": 0}),
        ("/fuel/anomalies", {"severity": "critical"}),
        ("/vehicles/123/performance", {}),
    ],
)
def test_input_validation_returns_422(client, url, params) -> None:
    assert client.get(url, params=params).status_code == 422


def test_vehicle_performance(client) -> None:
    body = client.get("/vehicles/V00001/performance").json()
    assert body["vehicle_type"] == "heavy_truck"
    assert body["totals"]["fuel_l"] == 30000.0
    assert body["monthly"][0]["fuel_l_per_100km"] == 34.4


def test_unknown_vehicle_returns_404(client) -> None:
    r = client.get("/vehicles/V09999/performance")
    assert r.status_code == 404 and r.json()["error"] == "not_found"


def test_maintenance_summary_and_anomalies(client) -> None:
    assert client.get("/maintenance/summary").json()["by_type"][0]["mttr_hours"] == 100.0
    assert client.get("/fuel/anomalies", params={"severity": "medium"}).json()["count"] == 1


def test_quality_report_from_file(client, tmp_path, monkeypatch) -> None:
    monkeypatch.setenv("MIOP_REPORTS_DIR", str(tmp_path))
    get_settings.cache_clear()
    report = {
        "run_id": "dq-1",
        "generated_at": "2026-12-06T10:00:00+00:00",
        "status": "passed",
        "summary": {"checks": 1, "passed": 1, "failed_errors": 0, "failed_warnings": 0},
        "checks": [{"check_name": "x", "status": "pass"}],
        "quarantine": {},
    }
    (tmp_path / "quality_report_latest.json").write_text(json.dumps(report))
    try:
        assert client.get("/quality/report").json()["status"] == "passed"
    finally:
        get_settings.cache_clear()


def test_openapi_lists_required_endpoints(client) -> None:
    paths = client.get("/openapi.json").json()["paths"]
    for p in (
        "/health",
        "/fleet/summary",
        "/fuel/consumption",
        "/vehicles/{vehicle_id}/performance",
        "/maintenance/summary",
        "/quality/report",
    ):
        assert p in paths


def test_quality_report_falls_back_to_audit_table_when_file_unreadable(client, fake_db, tmp_path, monkeypatch) -> None:
    from pathlib import Path

    monkeypatch.setenv("MIOP_REPORTS_DIR", str(tmp_path))
    get_settings.cache_clear()
    (tmp_path / "quality_report_latest.json").write_text("{}")

    def deny(self, *args, **kwargs):
        raise PermissionError("other uid")

    monkeypatch.setattr(Path, "read_text", deny)
    audit_row = {
        "run_id": "dq-9",
        "check_name": "x",
        "layer": "silver",
        "dataset": "d",
        "severity": "error",
        "status": "pass",
        "observed": 0.0,
        "threshold": 0.0,
        "details": "",
        "checked_at": "2026-12-06T21:00:00",
    }
    monkeypatch.setattr(fake_db, "fetch_all", lambda sql, params=None: [audit_row])
    try:
        r = client.get("/quality/report")
        assert r.status_code == 200 and r.json()["run_id"] == "dq-9"
    finally:
        get_settings.cache_clear()


def test_atomic_write_text_is_world_readable(tmp_path) -> None:
    import os
    import stat

    from miop.ingestion.utils.state import atomic_write_text

    target = tmp_path / "report.json"
    atomic_write_text(target, "{}")
    if os.name == "posix":
        assert stat.S_IMODE(target.stat().st_mode) == 0o644
    assert target.read_text() == "{}"
