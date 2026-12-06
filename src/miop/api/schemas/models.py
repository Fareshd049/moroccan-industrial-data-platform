"""Response / query schemas of the analytics API."""

from __future__ import annotations

from datetime import date, datetime
from typing import Any, Literal

from pydantic import BaseModel, Field

YearMonth = Field(pattern=r"^\d{4}-(0[1-9]|1[0-2])$", examples=["2026-06"])


class HealthResponse(BaseModel):
    status: Literal["ok", "degraded"]
    database: Literal["up", "down"]
    version: str


class DepartmentSummary(BaseModel):
    department_id: str
    department_name: str
    vehicles: int
    distance_km: float | None
    fuel_l: float | None
    fuel_cost_mad: float | None
    maintenance_cost_mad: float | None
    road_fuel_l_per_100km: float | None
    utilization_rate: float | None
    availability_rate: float | None
    downtime_days: int | None
    breakdowns: int | None
    anomalous_transactions: int | None


class FleetSummaryResponse(BaseModel):
    period_start: date | None
    period_end: date | None
    fleet: DepartmentSummary
    departments: list[DepartmentSummary]


class FuelConsumptionRow(BaseModel):
    year_month: str
    department_id: str
    department_name: str
    vehicle_type: str
    vehicle_category: str
    vehicles: int
    distance_km: float | None
    engine_hours: float | None
    fuel_l: float | None
    fuel_cost_mad: float | None
    fuel_l_per_100km: float | None = Field(None, description="road vehicles")
    fuel_l_per_hour: float | None = Field(None, description="equipment")
    consumption_vs_nominal: float | None


class FuelConsumptionResponse(BaseModel):
    count: int
    items: list[FuelConsumptionRow]


class MonthlyPoint(BaseModel):
    year_month: str
    distance_km: float | None
    engine_hours: float | None
    fuel_l: float | None
    fuel_cost_mad: float | None
    fuel_l_per_100km: float | None
    fuel_l_per_hour: float | None
    utilization_rate: float | None
    downtime_days: int | None
    maintenance_cost_mad: float | None
    anomalous_transactions: int | None


class VehiclePerformanceResponse(BaseModel):
    vehicle_id: str
    vehicle_type: str
    vehicle_category: str
    department_name: str
    vehicle_age_years: int | None
    totals: dict[str, Any]
    monthly: list[MonthlyPoint]


class MaintenanceSummaryRow(BaseModel):
    maintenance_type: str
    department_name: str | None = None
    work_orders: int
    open_work_orders: int
    total_cost_mad: float | None
    parts_cost_mad: float | None
    labor_cost_mad: float | None
    downtime_hours: float | None
    mttr_hours: float | None


class MaintenanceSummaryResponse(BaseModel):
    year_month_from: str | None
    year_month_to: str | None
    by_type: list[MaintenanceSummaryRow]


class AnomalyRow(BaseModel):
    transaction_id: str
    anomaly_type: str
    severity: str
    transaction_date: date
    vehicle_id: str
    vehicle_type: str | None
    department_name: str | None
    metric_value: float | None
    threshold: float | None
    quantity_l: float | None
    amount_mad: float | None


class AnomaliesResponse(BaseModel):
    count: int
    items: list[AnomalyRow]


class QualityReportResponse(BaseModel):
    run_id: str
    generated_at: datetime | str
    status: str
    summary: dict[str, int]
    checks: list[dict[str, Any]]
    quarantine: dict[str, Any] | None = None


class ErrorResponse(BaseModel):
    error: str
    detail: Any = None
