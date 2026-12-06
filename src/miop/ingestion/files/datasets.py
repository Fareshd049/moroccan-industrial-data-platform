"""Declarative registry of file datasets (one entry per source feed)."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Literal

FileFormat = Literal["csv", "json_document", "jsonl_gz"]


@dataclass(frozen=True)
class FileDataset:
    """A file feed landing in ``data/raw``.

    ``expected_columns`` is the schema contract for CSV feeds: a file missing
    any of these columns is rejected (and retried on the next run once fixed);
    unexpected extra columns are accepted but logged (schema evolution).
    """

    name: str
    source_system: str
    fmt: FileFormat
    pattern: str
    expected_columns: tuple[str, ...] = ()
    record_path: str | None = None  # key of the record array in JSON documents
    key_field: str | None = None  # business key extracted for lineage/debugging


FILE_DATASETS: tuple[FileDataset, ...] = (
    FileDataset(
        "departments",
        "erp",
        "csv",
        "master/departments.csv",
        ("department_id", "department_name", "cost_center", "primary_site_id"),
    ),
    FileDataset(
        "locations",
        "erp",
        "csv",
        "master/locations.csv",
        (
            "location_id",
            "location_name",
            "location_type",
            "city",
            "region",
            "latitude",
            "longitude",
            "parent_location_id",
        ),
    ),
    FileDataset(
        "vehicles",
        "erp",
        "csv",
        "master/vehicles.csv",
        (
            "vehicle_id",
            "plate_number",
            "vin",
            "vehicle_type",
            "vehicle_category",
            "make",
            "model",
            "model_year",
            "fuel_type",
            "tank_capacity_l",
            "nominal_consumption",
            "consumption_unit",
            "max_payload_t",
            "service_interval",
            "department_id",
            "home_location_id",
            "acquisition_date",
            "acquisition_cost_mad",
            "initial_odometer_km",
            "initial_engine_hours",
            "telematics_device_id",
            "status",
            "retirement_date",
        ),
    ),
    FileDataset(
        "drivers",
        "hr_system",
        "csv",
        "master/drivers.csv",
        (
            "driver_id",
            "first_name",
            "last_name",
            "cin",
            "phone",
            "license_class",
            "license_expiry_date",
            "birth_date",
            "hire_date",
            "department_id",
            "home_location_id",
            "employment_status",
        ),
    ),
    FileDataset(
        "fuel_transactions",
        "fuel_card_provider",
        "csv",
        "fuel_card/fuel_transactions_*.csv",
        (
            "transaction_id",
            "transaction_datetime",
            "card_number",
            "vehicle_id",
            "driver_id",
            "station_id",
            "product",
            "quantity_l",
            "unit_price_mad",
            "amount_mad",
            "odometer_km",
            "engine_hours",
            "payment_method",
            "currency",
        ),
    ),
    FileDataset(
        "maintenance_work_orders",
        "cmms",
        "json_document",
        "maintenance/work_orders_*.json",
        record_path="work_orders",
        key_field="work_order_id",
    ),
    FileDataset(
        "telemetry_pings",
        "telematics",
        "jsonl_gz",
        "telemetry/date=*/*.jsonl.gz",
    ),
)

FILE_DATASETS_BY_NAME = {d.name: d for d in FILE_DATASETS}
