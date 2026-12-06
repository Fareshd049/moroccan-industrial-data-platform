"""Fact tables, fuel anomaly detection and KPI aggregates."""

from __future__ import annotations

from datetime import date

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from miop.processing.gold.dimensions import date_key, fk

# anomaly thresholds (documented in docs/pipeline_design.md)
IMPOSSIBLE_HIGH = 3.0  # x nominal consumption
IMPOSSIBLE_LOW = 0.3
OVERCONSUMPTION_RATIO = 1.25  # rolling consumption vs the vehicle's own median
ROLLING_FILLS = 10
MIN_FILLS_IN_WINDOW = 5


def fuel_consumption(fuel: DataFrame, vehicles: DataFrame) -> DataFrame:
    """Fill-to-fill consumption per transaction.

    When a tank is filled (to ~full), the litres bought replace the fuel burnt
    since the previous fill: ``L/100km = litres / (odo - previous odo) * 100``.
    Equipment uses engine hours instead of the odometer (L/h).
    """
    v = vehicles.select("vehicle_id", "vehicle_category", "nominal_consumption")
    df = fuel.drop("vehicle_category").join(F.broadcast(v), "vehicle_id", "left")
    w = Window.partitionBy("vehicle_id").orderBy("transaction_ts_utc", "transaction_id")
    df = (
        df.withColumn("prev_odometer_km", F.lag("odometer_km").over(w))
        .withColumn("prev_engine_hours", F.lag("engine_hours").over(w))
        .withColumn("distance_since_prev_km", F.round(F.col("odometer_km") - F.col("prev_odometer_km"), 1))
        .withColumn("hours_since_prev", F.round(F.col("engine_hours") - F.col("prev_engine_hours"), 2))
    )
    road = F.col("vehicle_category") == "road"
    df = df.withColumn(
        "consumption_l_per_100km",
        F.when(
            road & (F.col("distance_since_prev_km") > 0),
            F.round(F.col("quantity_l") / F.col("distance_since_prev_km") * 100, 2),
        ),
    ).withColumn(
        "consumption_l_per_hour",
        F.when(~road & (F.col("hours_since_prev") > 0), F.round(F.col("quantity_l") / F.col("hours_since_prev"), 2)),
    )
    df = df.withColumn(
        "consumption_ratio",
        F.round(F.coalesce("consumption_l_per_100km", "consumption_l_per_hour") / F.col("nominal_consumption"), 3),
    )
    # rolling consumption over the last N fills (smooths partial-fill noise)
    roll = w.rowsBetween(-(ROLLING_FILLS - 1), 0)
    usage = F.when(road, F.col("distance_since_prev_km")).otherwise(F.col("hours_since_prev"))
    valid_usage = F.when(usage > 0, usage)
    df = df.withColumn("_usage", valid_usage).withColumn(
        "_q_for_usage", F.when(valid_usage.isNotNull(), F.col("quantity_l"))
    )
    df = (
        df.withColumn("rolling_fills", F.count("_usage").over(roll))
        .withColumn("_roll_q", F.sum("_q_for_usage").over(roll))
        .withColumn("_roll_u", F.sum("_usage").over(roll))
        .withColumn(
            "rolling_consumption",
            F.round(F.col("_roll_q") / F.col("_roll_u") * F.when(road, 100).otherwise(1), 2),
        )
    )
    baseline = (
        df.filter(F.col("consumption_ratio").between(IMPOSSIBLE_LOW, IMPOSSIBLE_HIGH))
        .groupBy("vehicle_id")
        .agg(
            F.percentile_approx(F.coalesce("consumption_l_per_100km", "consumption_l_per_hour"), 0.5).alias(
                "vehicle_median_consumption"
            )
        )
    )
    return df.join(baseline, "vehicle_id", "left").drop("_usage", "_q_for_usage", "_roll_q", "_roll_u")


def fuel_anomalies(consumption: DataFrame) -> DataFrame:
    """One row per (transaction, anomaly type)."""
    c = consumption
    rules = [
        (
            "odometer_regression",
            "high",
            F.col("distance_since_prev_km") < 0,
            F.col("distance_since_prev_km"),
            F.lit(0.0),
        ),
        (
            "impossible_consumption",
            "high",
            (F.col("consumption_ratio") > IMPOSSIBLE_HIGH) | (F.col("consumption_ratio") < IMPOSSIBLE_LOW),
            F.col("consumption_ratio"),
            F.lit(IMPOSSIBLE_HIGH),
        ),
        (
            "sustained_overconsumption",
            "medium",
            (F.col("rolling_fills") >= MIN_FILLS_IN_WINDOW)
            & (F.col("rolling_consumption") > F.col("vehicle_median_consumption") * OVERCONSUMPTION_RATIO),
            F.round(F.col("rolling_consumption") / F.col("vehicle_median_consumption"), 3),
            F.lit(OVERCONSUMPTION_RATIO),
        ),
        (
            "unassigned_driver",
            "low",
            ~F.col("is_assigned_driver"),
            F.lit(None).cast("double"),
            F.lit(None).cast("double"),
        ),
        (
            "night_refuel",
            "low",
            F.hour("transaction_ts_local").between(0, 4),
            F.hour("transaction_ts_local").cast("double"),
            F.lit(4.0),
        ),
    ]
    parts = [
        c.filter(F.coalesce(cond, F.lit(False))).select(
            "transaction_id",
            "vehicle_id",
            "driver_id",
            F.to_date("transaction_ts_local").alias("transaction_date"),
            "transaction_ts_utc",
            F.lit(name).alias("anomaly_type"),
            F.lit(sev).alias("severity"),
            metric.cast("double").alias("metric_value"),
            thr.cast("double").alias("threshold"),
            "quantity_l",
            "amount_mad",
        )
        for name, sev, cond, metric, thr in rules
    ]
    out = parts[0]
    for p in parts[1:]:
        out = out.unionByName(p)
    return out


def fact_fuel_transactions(consumption: DataFrame, anomalies: DataFrame) -> DataFrame:
    flags = (
        anomalies.filter(F.col("severity").isin("high", "medium"))
        .groupBy("transaction_id")
        .agg(F.concat_ws(",", F.sort_array(F.collect_set("anomaly_type"))).alias("anomaly_types"))
    )
    df = consumption.join(flags, "transaction_id", "left")
    return df.select(
        "transaction_id",
        date_key(F.to_date("transaction_ts_local")).alias("date_key"),
        fk("vehicle_id").alias("vehicle_key"),
        fk("driver_id").alias("driver_key"),
        fk("station_id").alias("station_location_key"),
        fk("department_id").alias("department_key"),
        "transaction_ts_utc",
        "transaction_ts_local",
        "fuel_type",
        "quantity_l",
        "unit_price_mad",
        "amount_mad",
        "odometer_km",
        "engine_hours",
        "distance_since_prev_km",
        "hours_since_prev",
        "consumption_l_per_100km",
        "consumption_l_per_hour",
        "payment_method",
        "is_assigned_driver",
        F.col("anomaly_types").isNotNull().alias("is_anomaly"),
        "anomaly_types",
    )


def fact_vehicle_operations(operations: DataFrame) -> DataFrame:
    return operations.select(
        "operation_id",
        date_key("operation_date").alias("date_key"),
        fk("vehicle_id").alias("vehicle_key"),
        fk("driver_id").alias("driver_key"),
        fk("department_id").alias("department_key"),
        fk("origin_location_id").alias("origin_location_key"),
        fk("destination_location_id").alias("destination_location_key"),
        "operation_type",
        "cargo_type",
        "status",
        "trip_count",
        "distance_km",
        "engine_hours",
        "load_tonnes",
        F.round(F.coalesce(F.col("load_tonnes"), F.lit(0.0)) * F.col("distance_km"), 1).alias("tonne_km"),
        "duration_hours",
        "start_ts_utc",
        "end_ts_utc",
    )


def fact_maintenance(maintenance: DataFrame, vehicles: DataFrame) -> DataFrame:
    v = vehicles.select("vehicle_id", F.col("department_id").alias("vehicle_department_id"))
    df = maintenance.join(F.broadcast(v), "vehicle_id", "left")
    return df.select(
        "work_order_id",
        date_key(F.to_date("opened_at_local")).alias("opened_date_key"),
        date_key(F.to_date("closed_at_local")).alias("closed_date_key"),
        fk("vehicle_id").alias("vehicle_key"),
        fk("workshop_location_id").alias("workshop_location_key"),
        fk("vehicle_department_id").alias("department_key"),
        "maintenance_type",
        "category",
        "priority",
        "status",
        "external_garage",
        "downtime_hours",
        "labor_hours",
        "labor_cost_mad",
        "parts_cost_mad",
        "total_cost_mad",
        "parts_lines",
        "opened_at_utc",
        "closed_at_utc",
    )


def vehicle_daily_telemetry(telemetry: DataFrame) -> DataFrame:
    """Daily activity profile per vehicle derived from telematics pings."""
    moving = F.col("speed_kmh") > 0
    return telemetry.groupBy("vehicle_id", "event_date").agg(
        F.count("*").alias("pings"),
        F.min("event_ts_utc").alias("first_ping_utc"),
        F.max("event_ts_utc").alias("last_ping_utc"),
        F.round((F.unix_timestamp(F.max("event_ts_utc")) - F.unix_timestamp(F.min("event_ts_utc"))) / 3600, 2).alias(
            "active_hours"
        ),
        F.round(F.max("odometer_km") - F.min("odometer_km"), 1).alias("telemetry_km"),
        F.round(F.avg(F.when(moving, F.col("speed_kmh"))), 1).alias("avg_moving_speed_kmh"),
        F.max("speed_kmh").alias("max_speed_kmh"),
        F.sum(F.when(F.col("speed_kmh") > 100, 1).otherwise(0)).alias("speeding_pings"),
        F.max("engine_temp_c").alias("max_engine_temp_c"),
        F.sum(F.when(F.col("engine_temp_c") > 100, 1).otherwise(0)).alias("overheat_pings"),
        F.round(F.min("fuel_level_pct"), 1).alias("min_fuel_level_pct"),
    )


def kpi_vehicle_monthly(
    vehicles: DataFrame,
    operations: DataFrame,
    consumption: DataFrame,
    maintenance: DataFrame,
    anomalies: DataFrame,
    start: date,
    end: date,
) -> DataFrame:
    """Vehicle x month KPIs: fuel, distance, utilisation, downtime, maintenance cost."""
    spark = vehicles.sparkSession
    days = spark.sql(f"SELECT explode(sequence(DATE'{start}', DATE'{end}')) AS d")
    # vehicle-days in service (between acquisition and retirement)
    in_service = (
        vehicles.select("vehicle_id", "acquisition_date", "retirement_date", "vehicle_category", "nominal_consumption")
        .crossJoin(days)
        .filter(
            (F.col("d") >= F.col("acquisition_date"))
            & (F.col("retirement_date").isNull() | (F.col("d") < F.col("retirement_date")))
        )
    )
    # workshop downtime days
    down = (
        maintenance.select(
            "vehicle_id",
            F.explode(
                F.sequence(
                    F.to_date("opened_at_local"),
                    F.to_date(F.coalesce("closed_at_local", F.lit(f"{end} 23:59:59").cast("timestamp"))),
                )
            ).alias("d"),
        )
        .distinct()
        .withColumn("is_down", F.lit(1))
    )
    op_days = (
        operations.filter(F.col("status") == "completed")
        .select("vehicle_id", F.col("operation_date").alias("d"))
        .distinct()
        .withColumn("is_operating", F.lit(1))
    )
    daily = (
        in_service.join(down, ["vehicle_id", "d"], "left")
        .join(op_days, ["vehicle_id", "d"], "left")
        .withColumn("year_month", F.date_format("d", "yyyy-MM"))
    )
    base = daily.groupBy("vehicle_id", "year_month", "vehicle_category", "nominal_consumption").agg(
        F.count("*").alias("days_in_service"),
        F.sum(F.coalesce("is_down", F.lit(0))).alias("downtime_days"),
        F.sum(F.coalesce("is_operating", F.lit(0))).alias("operating_days"),
    )
    ops = (
        operations.filter(F.col("status") == "completed")
        .groupBy("vehicle_id", F.date_format("operation_date", "yyyy-MM").alias("year_month"))
        .agg(
            F.round(F.sum("distance_km"), 1).alias("distance_km"),
            F.round(F.sum("engine_hours"), 1).alias("engine_hours"),
            F.count("*").alias("operations"),
            F.round(F.sum(F.coalesce(F.col("load_tonnes"), F.lit(0.0)) * F.col("distance_km")), 0).alias("tonne_km"),
        )
    )
    fuel = consumption.groupBy("vehicle_id", F.date_format("transaction_ts_local", "yyyy-MM").alias("year_month")).agg(
        F.round(F.sum("quantity_l"), 1).alias("fuel_l"),
        F.round(F.sum("amount_mad"), 2).alias("fuel_cost_mad"),
        F.count("*").alias("fuel_transactions"),
    )
    maint = maintenance.groupBy("vehicle_id", F.date_format("opened_at_local", "yyyy-MM").alias("year_month")).agg(
        F.count("*").alias("work_orders"),
        F.round(F.sum("total_cost_mad"), 2).alias("maintenance_cost_mad"),
        F.round(F.sum("downtime_hours"), 1).alias("downtime_hours"),
        F.sum(F.when(F.col("maintenance_type") == "breakdown", 1).otherwise(0)).alias("breakdowns"),
    )
    anom = (
        anomalies.filter(F.col("severity").isin("high", "medium"))
        .groupBy("vehicle_id", F.date_format("transaction_date", "yyyy-MM").alias("year_month"))
        .agg(F.countDistinct("transaction_id").alias("anomalous_transactions"))
    )
    df = (
        base.join(ops, ["vehicle_id", "year_month"], "left")
        .join(fuel, ["vehicle_id", "year_month"], "left")
        .join(maint, ["vehicle_id", "year_month"], "left")
        .join(anom, ["vehicle_id", "year_month"], "left")
        .fillna(
            0,
            subset=[
                "distance_km",
                "engine_hours",
                "operations",
                "tonne_km",
                "fuel_l",
                "fuel_cost_mad",
                "fuel_transactions",
                "work_orders",
                "maintenance_cost_mad",
                "downtime_hours",
                "breakdowns",
                "anomalous_transactions",
            ],
        )
    )
    road = F.col("vehicle_category") == "road"
    available = F.col("days_in_service") - F.col("downtime_days")
    return df.select(
        "vehicle_id",
        fk("vehicle_id").alias("vehicle_key"),
        "year_month",
        "days_in_service",
        "operating_days",
        "downtime_days",
        F.round(F.when(available > 0, F.col("operating_days") / available), 4).alias("utilization_rate"),
        F.round(available / F.col("days_in_service"), 4).alias("availability_rate"),
        "operations",
        "distance_km",
        "engine_hours",
        "tonne_km",
        "fuel_l",
        "fuel_cost_mad",
        "fuel_transactions",
        F.when(road & (F.col("distance_km") > 0), F.round(F.col("fuel_l") / F.col("distance_km") * 100, 2)).alias(
            "fuel_l_per_100km"
        ),
        F.when(~road & (F.col("engine_hours") > 0), F.round(F.col("fuel_l") / F.col("engine_hours"), 2)).alias(
            "fuel_l_per_hour"
        ),
        "nominal_consumption",
        "work_orders",
        "breakdowns",
        "maintenance_cost_mad",
        "downtime_hours",
        "anomalous_transactions",
    )
