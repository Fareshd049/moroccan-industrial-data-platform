"""Analytics endpoints."""

from __future__ import annotations

from typing import Annotated, Literal

from fastapi import APIRouter, Depends, Path, Query

from miop import __version__
from miop.api.db import Database, get_db
from miop.api.schemas.models import (
    AnomaliesResponse,
    FleetSummaryResponse,
    FuelConsumptionResponse,
    HealthResponse,
    MaintenanceSummaryResponse,
    QualityReportResponse,
    VehiclePerformanceResponse,
)
from miop.api.services import analytics as svc

router = APIRouter()
Db = Annotated[Database, Depends(get_db)]
YM = r"^\d{4}-(0[1-9]|1[0-2])$"


@router.get("/health", response_model=HealthResponse, tags=["system"])
def health(db: Db) -> HealthResponse:
    """Liveness + database connectivity (the API stays up when the DB is down: status = degraded)."""
    up = db.ping()
    return HealthResponse(status="ok" if up else "degraded", database="up" if up else "down", version=__version__)


@router.get("/fleet/summary", response_model=FleetSummaryResponse, tags=["fleet"])
def fleet_summary(db: Db) -> dict:
    """Headline KPIs for the whole fleet and per department."""
    return svc.fleet_summary(db)


@router.get("/fuel/consumption", response_model=FuelConsumptionResponse, tags=["fuel"])
def fuel_consumption(
    db: Db,
    year_month_from: Annotated[str | None, Query(pattern=YM, examples=["2026-01"])] = None,
    year_month_to: Annotated[str | None, Query(pattern=YM, examples=["2026-06"])] = None,
    department_id: Annotated[str | None, Query(pattern=r"^DEP\d{2}$")] = None,
    vehicle_type: Annotated[str | None, Query(max_length=30)] = None,
    limit: Annotated[int, Query(ge=1, le=5000)] = 1000,
) -> dict:
    """Weighted fuel consumption (L/100 km road, L/h equipment) and spend per month / department / type."""
    items = svc.fuel_consumption(db, year_month_from, year_month_to, department_id, vehicle_type, limit)
    return {"count": len(items), "items": items}


@router.get("/fuel/anomalies", response_model=AnomaliesResponse, tags=["fuel"])
def fuel_anomalies(
    db: Db,
    severity: Literal["low", "medium", "high"] | None = None,
    vehicle_id: Annotated[str | None, Query(pattern=r"^V\d{5}$")] = None,
    anomaly_type: Annotated[str | None, Query(max_length=40)] = None,
    limit: Annotated[int, Query(ge=1, le=5000)] = 200,
) -> dict:
    """Detected fuel anomalies (fraud suspicion, impossible consumption, odometer issues...)."""
    items = svc.fuel_anomalies(db, severity, vehicle_id, anomaly_type, limit)
    return {"count": len(items), "items": items}


@router.get("/vehicles/{vehicle_id}/performance", response_model=VehiclePerformanceResponse, tags=["fleet"])
def vehicle_performance(
    db: Db,
    vehicle_id: Annotated[str, Path(pattern=r"^V\d{5}$", examples=["V00042"])],
) -> dict:
    """Scorecard and monthly time series of one vehicle."""
    return svc.vehicle_performance(db, vehicle_id)


@router.get("/maintenance/summary", response_model=MaintenanceSummaryResponse, tags=["maintenance"])
def maintenance_summary(
    db: Db,
    year_month_from: Annotated[str | None, Query(pattern=YM)] = None,
    year_month_to: Annotated[str | None, Query(pattern=YM)] = None,
    by_department: bool = False,
) -> dict:
    """Maintenance cost, downtime and MTTR by maintenance type (optionally per department)."""
    rows = svc.maintenance_summary(db, year_month_from, year_month_to, by_department)
    return {"year_month_from": year_month_from, "year_month_to": year_month_to, "by_type": rows}


@router.get("/quality/report", response_model=QualityReportResponse, tags=["quality"])
def quality_report(db: Db) -> dict:
    """Latest data quality report (checks, quarantine statistics, detection completeness)."""
    return svc.latest_quality_report(db)
