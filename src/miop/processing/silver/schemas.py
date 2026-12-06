"""Explicit schemas applied to JSON payloads (schema-on-read, enforced in Silver).

Timestamps are parsed from strings afterwards so that a malformed value
becomes NULL and is quarantined instead of failing the whole job.
"""

from pyspark.sql.types import (
    ArrayType,
    BooleanType,
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
)

TELEMETRY = StructType(
    [
        StructField("device_id", StringType()),
        StructField("vehicle_id", StringType()),
        StructField("event_ts", StringType()),
        StructField(
            "position",
            StructType(
                [
                    StructField("lat", DoubleType()),
                    StructField("lon", DoubleType()),
                    StructField("heading", DoubleType()),
                ]
            ),
        ),
        StructField("speed_kmh", DoubleType()),
        StructField(
            "engine",
            StructType(
                [
                    StructField("rpm", IntegerType()),
                    StructField("temp_c", DoubleType()),
                    StructField("hours", DoubleType()),
                ]
            ),
        ),
        StructField("fuel_level_pct", DoubleType()),
        StructField("odometer_km", DoubleType()),
        StructField("ignition", BooleanType()),
    ]
)

MAINTENANCE = StructType(
    [
        StructField("work_order_id", StringType()),
        StructField("vehicle_id", StringType()),
        StructField("maintenance_type", StringType()),
        StructField("category", StringType()),
        StructField("description", StringType()),
        StructField("priority", StringType()),
        StructField("opened_at", StringType()),
        StructField("closed_at", StringType()),
        StructField("odometer_km", DoubleType()),
        StructField("engine_hours", DoubleType()),
        StructField("workshop_location_id", StringType()),
        StructField("external_garage", BooleanType()),
        StructField("technician_id", StringType()),
        StructField("labor_hours", DoubleType()),
        StructField("labor_rate_mad", DoubleType()),
        StructField(
            "parts",
            ArrayType(
                StructType(
                    [
                        StructField("part_code", StringType()),
                        StructField("description", StringType()),
                        StructField("quantity", DoubleType()),
                        StructField("unit_cost_mad", DoubleType()),
                    ]
                )
            ),
        ),
        StructField("total_cost_mad", DoubleType()),
        StructField("status", StringType()),
    ]
)

OPERATIONS = StructType(
    [
        StructField("operation_id", LongType()),
        StructField("vehicle_id", StringType()),
        StructField("driver_id", StringType()),
        StructField("department_id", StringType()),
        StructField("operation_date", StringType()),
        StructField("operation_type", StringType()),
        StructField("origin_location_id", StringType()),
        StructField("destination_location_id", StringType()),
        StructField("trip_count", IntegerType()),
        StructField("cargo_type", StringType()),
        StructField("load_tonnes", DoubleType()),
        StructField("distance_km", DoubleType()),
        StructField("engine_hours", DoubleType()),
        StructField("start_ts", StringType()),
        StructField("end_ts", StringType()),
        StructField("status", StringType()),
        StructField("created_at", StringType()),
        StructField("updated_at", StringType()),
    ]
)

ASSIGNMENTS = StructType(
    [
        StructField("assignment_id", LongType()),
        StructField("driver_id", StringType()),
        StructField("vehicle_id", StringType()),
        StructField("start_date", StringType()),
        StructField("end_date", StringType()),
        StructField("assignment_role", StringType()),
        StructField("created_at", StringType()),
        StructField("updated_at", StringType()),
    ]
)

FUEL_PRICES = StructType(
    [
        StructField("price_id", LongType()),
        StructField("effective_date", StringType()),
        StructField("end_date", StringType()),
        StructField("region", StringType()),
        StructField("fuel_type", StringType()),
        StructField("price_mad_per_l", DoubleType()),
    ]
)

WEATHER = StructType(
    [
        StructField("city", StringType()),
        StructField("observation_date", StringType()),
        StructField("temp_max_c", DoubleType()),
        StructField("temp_min_c", DoubleType()),
        StructField("precipitation_mm", DoubleType()),
        StructField("wind_speed_kmh", DoubleType()),
        StructField("condition", StringType()),
    ]
)
