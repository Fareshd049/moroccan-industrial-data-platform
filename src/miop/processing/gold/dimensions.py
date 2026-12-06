"""Conformed dimensions with deterministic surrogate keys.

Surrogate key = ``xxhash64(natural key)``: identical on every run and on every
machine, so facts and dimensions can be (re)built independently and loads are
idempotent without database sequences. Key ``-1`` is the "Unknown" member that
facts point to when a reference is missing (never NULL foreign keys).
"""

from __future__ import annotations

from datetime import date

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

from miop.generators.reference import PUBLIC_HOLIDAYS, RAMADAN

UNKNOWN_KEY = -1


def sk(*cols: str | Column) -> Column:
    """Deterministic surrogate key (non-negative bigint)."""
    return F.abs(F.xxhash64(*[F.col(c) if isinstance(c, str) else c for c in cols]))


def fk(col: str | Column, prefix: str = "") -> Column:
    """Foreign key for a natural key column: surrogate key or the Unknown member."""
    c = F.col(col) if isinstance(col, str) else col
    return F.when(c.isNull(), F.lit(UNKNOWN_KEY)).otherwise(sk(c)).cast("bigint")


def _with_unknown(spark: SparkSession, dim: DataFrame, key: str, values: dict[str, object]) -> DataFrame:
    row = {c: None for c in dim.columns}
    row.update({key: UNKNOWN_KEY, **values})
    unknown = spark.createDataFrame([row], schema=dim.schema)
    return dim.unionByName(unknown)


def date_key(col: str | Column) -> Column:
    c = F.col(col) if isinstance(col, str) else col
    return F.date_format(c, "yyyyMMdd").cast("int")


def dim_date(spark: SparkSession, start: date, end: date) -> DataFrame:
    holidays = [d.isoformat() for d in sorted(PUBLIC_HOLIDAYS)]
    df = spark.sql(f"SELECT explode(sequence(DATE'{start.isoformat()}', DATE'{end.isoformat()}')) AS full_date")
    return df.select(
        date_key("full_date").alias("date_key"),
        "full_date",
        F.year("full_date").alias("year"),
        F.quarter("full_date").alias("quarter"),
        F.month("full_date").alias("month"),
        F.date_format("full_date", "MMMM").alias("month_name"),
        F.date_format("full_date", "yyyy-MM").alias("year_month"),
        F.weekofyear("full_date").alias("iso_week"),
        F.dayofmonth("full_date").alias("day_of_month"),
        ((F.dayofweek("full_date") + 5) % 7 + 1).alias("day_of_week"),  # 1 = Monday
        F.date_format("full_date", "EEEE").alias("day_name"),
        F.dayofweek("full_date").isin(1, 7).alias("is_weekend"),
        F.col("full_date").cast("string").isin(holidays).alias("is_public_holiday"),
        F.col("full_date").between(F.lit(RAMADAN[0]), F.lit(RAMADAN[1])).alias("is_ramadan"),
    )


def dim_department(spark: SparkSession, departments: DataFrame) -> DataFrame:
    dim = departments.select(
        sk("department_id").alias("department_key"),
        "department_id",
        "department_name",
        "cost_center",
        "primary_site_id",
    )
    return _with_unknown(spark, dim, "department_key", {"department_id": "UNKNOWN", "department_name": "Unknown"})


def dim_location(spark: SparkSession, locations: DataFrame) -> DataFrame:
    dim = locations.select(
        sk("location_id").alias("location_key"),
        "location_id",
        "location_name",
        "location_type",
        "city",
        "region",
        "latitude",
        "longitude",
        "parent_location_id",
    )
    return _with_unknown(spark, dim, "location_key", {"location_id": "UNKNOWN", "location_name": "Unknown"})


def dim_vehicle(spark: SparkSession, vehicles: DataFrame, as_of: date) -> DataFrame:
    dim = vehicles.select(
        sk("vehicle_id").alias("vehicle_key"),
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
        fk("department_id").alias("department_key"),
        "home_location_id",
        fk("home_location_id").alias("home_location_key"),
        "acquisition_date",
        "acquisition_cost_mad",
        "status",
        "retirement_date",
        (F.lit(as_of.year) - F.col("model_year")).alias("vehicle_age_years"),
    )
    return _with_unknown(
        spark,
        dim,
        "vehicle_key",
        {
            "vehicle_id": "UNKNOWN",
            "vehicle_type": "unknown",
            "department_key": UNKNOWN_KEY,
            "home_location_key": UNKNOWN_KEY,
        },
    )


def dim_driver(spark: SparkSession, drivers: DataFrame, as_of: date) -> DataFrame:
    dim = drivers.select(
        sk("driver_id").alias("driver_key"),
        "driver_id",
        "full_name",
        "license_class",
        "license_expiry_date",
        "birth_year",
        "hire_date",
        F.round(F.months_between(F.lit(as_of), "hire_date") / 12, 1).alias("tenure_years"),
        "department_id",
        fk("department_id").alias("department_key"),
        "home_location_id",
        "employment_status",
    )
    return _with_unknown(
        spark, dim, "driver_key", {"driver_id": "UNKNOWN", "full_name": "Unknown", "department_key": UNKNOWN_KEY}
    )
