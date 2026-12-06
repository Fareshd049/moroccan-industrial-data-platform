"""Bronze -> Silver transformations.

Every function is pure (DataFrames in, DataFrames out) and returns a tagged
DataFrame where ``_reject_reason`` is NULL for valid rows. The job module
splits valid rows (Silver tables) from rejected rows (quarantine).

Conventions
-----------
* Timestamps are stored in **UTC**. Source systems that export Moroccan local
  wall-clock time (fuel cards, CMMS, operational DB) are converted with the
  ``Africa/Casablanca`` time-zone rules (UTC+1, UTC+0 during Ramadan).
* Lineage columns ``_batch_id``, ``_ingested_at`` and ``_source_name`` are kept.
* Business keys are validated against conformed reference data (referential
  integrity) before a row may enter Silver.
"""

from __future__ import annotations

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

from miop.generators.reference import MOROCCO_BBOX
from miop.processing.lake import (
    apply_rules,
    clean_str,
    flag_duplicates,
    latest_delivery,
    latest_per_key,
    latest_snapshot,
    to_decimal,
)
from miop.processing.silver import schemas

LOCAL_TZ = "Africa/Casablanca"
LINEAGE = ["_batch_id", "_ingested_at", "_source_name"]


def _in_morocco(lat: Column, lon: Column) -> Column:
    return lat.between(MOROCCO_BBOX["lat_min"], MOROCCO_BBOX["lat_max"]) & lon.between(
        MOROCCO_BBOX["lon_min"], MOROCCO_BBOX["lon_max"]
    )


def _exists_in(df: DataFrame, ref: DataFrame, df_key: str, ref_key: str, flag: str) -> DataFrame:
    """Add boolean ``flag``: does ``df[df_key]`` exist in ``ref[ref_key]``? (broadcast lookup)."""
    keys = ref.select(F.col(ref_key).alias(f"__k_{flag}")).distinct().withColumn(flag, F.lit(True))
    out = df.join(F.broadcast(keys), df[df_key] == keys[f"__k_{flag}"], "left").drop(f"__k_{flag}")
    return out.withColumn(flag, F.coalesce(F.col(flag), F.lit(False)))


# --- master data (full snapshots, CSV) ----------------------------------------


def departments(bronze: DataFrame) -> DataFrame:
    df = latest_snapshot(bronze).select(
        clean_str("department_id").alias("department_id"),
        clean_str("department_name").alias("department_name"),
        clean_str("cost_center").alias("cost_center"),
        clean_str("primary_site_id").alias("primary_site_id"),
        "_record_hash",
        *LINEAGE,
    )
    df = flag_duplicates(df, ["department_id"], ["_record_hash"])
    return apply_rules(
        df,
        [
            ("missing_department_id", F.col("department_id").isNull()),
            ("duplicate_department_id", F.col("_dup_rank") > 1),
        ],
    ).drop("_dup_rank", "_record_hash")


def locations(bronze: DataFrame) -> DataFrame:
    df = latest_snapshot(bronze).select(
        clean_str("location_id").alias("location_id"),
        clean_str("location_name").alias("location_name"),
        F.lower(clean_str("location_type")).alias("location_type"),
        clean_str("city").alias("city"),
        clean_str("region").alias("region"),
        to_decimal("latitude", 6).alias("latitude"),
        to_decimal("longitude", 6).alias("longitude"),
        clean_str("parent_location_id").alias("parent_location_id"),
        "_record_hash",
        *LINEAGE,
    )
    df = flag_duplicates(df, ["location_id"], ["_record_hash"])
    return apply_rules(
        df,
        [
            ("missing_location_id", F.col("location_id").isNull()),
            ("duplicate_location_id", F.col("_dup_rank") > 1),
            ("invalid_coordinates", ~_in_morocco(F.col("latitude"), F.col("longitude"))),
        ],
    ).drop("_dup_rank", "_record_hash")


def vehicles(bronze: DataFrame, depts: DataFrame, locs: DataFrame) -> DataFrame:
    df = latest_snapshot(bronze).select(
        F.upper(clean_str("vehicle_id")).alias("vehicle_id"),
        F.upper(F.regexp_replace(clean_str("plate_number"), r"\s+", "")).alias("plate_number"),
        F.upper(clean_str("vin")).alias("vin"),
        F.lower(clean_str("vehicle_type")).alias("vehicle_type"),
        F.lower(clean_str("vehicle_category")).alias("vehicle_category"),
        clean_str("make").alias("make"),
        clean_str("model").alias("model"),
        clean_str("model_year").cast("int").alias("model_year"),
        F.lower(clean_str("fuel_type")).alias("fuel_type"),
        clean_str("tank_capacity_l").cast("int").alias("tank_capacity_l"),
        to_decimal("nominal_consumption").alias("nominal_consumption"),
        clean_str("consumption_unit").alias("consumption_unit"),
        to_decimal("max_payload_t").alias("max_payload_t"),
        clean_str("service_interval").cast("int").alias("service_interval"),
        clean_str("department_id").alias("department_id"),
        clean_str("home_location_id").alias("home_location_id"),
        F.to_date(clean_str("acquisition_date")).alias("acquisition_date"),
        to_decimal("acquisition_cost_mad").alias("acquisition_cost_mad"),
        to_decimal("initial_odometer_km", 1).alias("initial_odometer_km"),
        to_decimal("initial_engine_hours", 1).alias("initial_engine_hours"),
        clean_str("telematics_device_id").alias("telematics_device_id"),
        F.lower(clean_str("status")).alias("status"),
        F.to_date(clean_str("retirement_date")).alias("retirement_date"),
        "_record_hash",
        *LINEAGE,
    )
    df = flag_duplicates(df, ["vehicle_id"], ["_record_hash"])
    df = _exists_in(df, depts, "department_id", "department_id", "_dept_ok")
    df = _exists_in(df, locs, "home_location_id", "location_id", "_loc_ok")
    return apply_rules(
        df,
        [
            ("missing_vehicle_id", F.col("vehicle_id").isNull()),
            ("duplicate_vehicle_id", F.col("_dup_rank") > 1),
            ("unknown_department_id", ~F.col("_dept_ok")),
            ("unknown_home_location_id", ~F.col("_loc_ok")),
            ("invalid_tank_capacity", F.col("tank_capacity_l").isNull() | (F.col("tank_capacity_l") <= 0)),
            (
                "invalid_nominal_consumption",
                F.col("nominal_consumption").isNull() | (F.col("nominal_consumption") <= 0),
            ),
        ],
    ).drop("_dup_rank", "_record_hash", "_dept_ok", "_loc_ok")


def drivers(bronze: DataFrame, depts: DataFrame, salt: str) -> DataFrame:
    """Driver master data with PII minimisation: CIN hashed (salted SHA-256), phone masked,
    birth date reduced to birth year."""
    phone = clean_str("phone")
    df = latest_snapshot(bronze).select(
        F.upper(clean_str("driver_id")).alias("driver_id"),
        clean_str("first_name").alias("first_name"),
        clean_str("last_name").alias("last_name"),
        F.concat_ws(" ", clean_str("first_name"), clean_str("last_name")).alias("full_name"),
        F.sha2(F.concat(F.lit(salt), F.upper(clean_str("cin"))), 256).alias("cin_hash"),
        F.concat(F.substring(phone, 1, 5), F.lit("****"), F.substring(phone, -4, 4)).alias("phone_masked"),
        F.upper(clean_str("license_class")).alias("license_class"),
        F.to_date(clean_str("license_expiry_date")).alias("license_expiry_date"),
        F.year(F.to_date(clean_str("birth_date"))).alias("birth_year"),
        F.to_date(clean_str("hire_date")).alias("hire_date"),
        clean_str("department_id").alias("department_id"),
        clean_str("home_location_id").alias("home_location_id"),
        F.lower(clean_str("employment_status")).alias("employment_status"),
        "_record_hash",
        *LINEAGE,
    )
    df = flag_duplicates(df, ["driver_id"], ["_record_hash"])
    df = _exists_in(df, depts, "department_id", "department_id", "_dept_ok")
    return apply_rules(
        df,
        [
            ("missing_driver_id", F.col("driver_id").isNull()),
            ("duplicate_driver_id", F.col("_dup_rank") > 1),
            ("unknown_department_id", ~F.col("_dept_ok")),
        ],
    ).drop("_dup_rank", "_record_hash", "_dept_ok")


# --- operational DB (CDC-style JSON rows) ----------------------------------------


def _parse_json(bronze: DataFrame, schema) -> DataFrame:
    return bronze.withColumn("p", F.from_json("raw_payload", schema))


def driver_assignments(bronze: DataFrame, vehs: DataFrame, drvs: DataFrame) -> DataFrame:
    df = _parse_json(bronze, schemas.ASSIGNMENTS)
    df = df.select(
        F.col("p.assignment_id").alias("assignment_id"),
        F.col("p.driver_id").alias("driver_id"),
        F.col("p.vehicle_id").alias("vehicle_id"),
        F.to_date("p.start_date").alias("start_date"),
        F.to_date("p.end_date").alias("end_date"),
        F.col("p.assignment_role").alias("assignment_role"),
        F.to_utc_timestamp(F.col("p.updated_at").cast("timestamp"), LOCAL_TZ).alias("updated_at_utc"),
        "raw_payload",
        *LINEAGE,
    )
    # the extraction overlaps (look-back window): keep the latest version of each row
    df = latest_per_key(df, ["assignment_id"], ["updated_at_utc", "_ingested_at"])
    df = _exists_in(df, vehs, "vehicle_id", "vehicle_id", "_veh_ok")
    df = _exists_in(df, drvs, "driver_id", "driver_id", "_drv_ok")
    return apply_rules(
        df,
        [
            ("malformed_record", F.col("assignment_id").isNull()),
            ("unknown_vehicle_id", ~F.col("_veh_ok")),
            ("unknown_driver_id", ~F.col("_drv_ok")),
            ("end_before_start", F.col("end_date") < F.col("start_date")),
        ],
    ).drop("_veh_ok", "_drv_ok")


def operations(bronze: DataFrame, vehs: DataFrame, drvs: DataFrame, locs: DataFrame) -> DataFrame:
    df = _parse_json(bronze, schemas.OPERATIONS)
    start_local = F.col("p.start_ts").cast("timestamp")
    end_local = F.col("p.end_ts").cast("timestamp")
    df = df.select(
        F.col("p.operation_id").alias("operation_id"),
        F.col("p.vehicle_id").alias("vehicle_id"),
        F.col("p.driver_id").alias("driver_id"),
        F.col("p.department_id").alias("department_id"),
        F.to_date("p.operation_date").alias("operation_date"),
        F.lower("p.operation_type").alias("operation_type"),
        F.col("p.origin_location_id").alias("origin_location_id"),
        F.col("p.destination_location_id").alias("destination_location_id"),
        F.col("p.trip_count").alias("trip_count"),
        F.col("p.cargo_type").alias("cargo_type"),
        F.col("p.load_tonnes").alias("load_tonnes"),
        F.col("p.distance_km").alias("distance_km"),
        F.col("p.engine_hours").alias("engine_hours"),
        start_local.alias("start_ts_local"),
        end_local.alias("end_ts_local"),
        F.to_utc_timestamp(start_local, LOCAL_TZ).alias("start_ts_utc"),
        F.to_utc_timestamp(end_local, LOCAL_TZ).alias("end_ts_utc"),
        F.round((F.unix_timestamp(end_local) - F.unix_timestamp(start_local)) / 3600.0, 2).alias("duration_hours"),
        F.lower("p.status").alias("status"),
        F.to_utc_timestamp(F.col("p.updated_at").cast("timestamp"), LOCAL_TZ).alias("updated_at_utc"),
        "raw_payload",
        *LINEAGE,
    )
    df = latest_per_key(df, ["operation_id"], ["updated_at_utc", "_ingested_at"])
    df = _exists_in(df, vehs, "vehicle_id", "vehicle_id", "_veh_ok")
    df = _exists_in(df, drvs, "driver_id", "driver_id", "_drv_ok")
    df = _exists_in(df, locs, "origin_location_id", "location_id", "_orig_ok")
    df = _exists_in(df, locs, "destination_location_id", "location_id", "_dest_ok")
    return apply_rules(
        df,
        [
            ("malformed_record", F.col("operation_id").isNull()),
            ("invalid_timestamp", F.col("start_ts_local").isNull() | F.col("end_ts_local").isNull()),
            ("unknown_vehicle_id", ~F.col("_veh_ok")),
            ("unknown_driver_id", F.col("driver_id").isNotNull() & ~F.col("_drv_ok")),
            ("unknown_location_id", ~F.col("_orig_ok") | ~F.col("_dest_ok")),
            ("negative_distance", F.col("distance_km") < 0),
            ("end_before_start", F.col("end_ts_local") < F.col("start_ts_local")),
            ("invalid_status", ~F.col("status").isin("completed", "cancelled")),
        ],
    ).drop("_veh_ok", "_drv_ok", "_orig_ok", "_dest_ok")


# --- fuel card CSV ------------------------------------------------------------------


def fuel_transactions(
    bronze: DataFrame, vehs: DataFrame, drvs: DataFrame, locs: DataFrame, assignments: DataFrame
) -> DataFrame:
    # keep the original text values (prefixed raw_) for quarantine records; dropped from Silver by the job
    raw_cols = [c for c in bronze.columns if not c.startswith("_") and c != "ingestion_date"]
    base = bronze.select(*[F.col(c).alias(f"raw_{c}") for c in raw_cols], "_record_hash", *LINEAGE)
    product = F.lower(clean_str("raw_product"))
    ts_local = F.to_timestamp(clean_str("raw_transaction_datetime"), "yyyy-MM-dd HH:mm:ss")
    df = base.select(
        clean_str("raw_transaction_id").alias("transaction_id"),
        ts_local.alias("transaction_ts_local"),
        F.to_utc_timestamp(ts_local, LOCAL_TZ).alias("transaction_ts_utc"),
        F.upper(clean_str("raw_vehicle_id")).alias("vehicle_id"),
        F.upper(clean_str("raw_driver_id")).alias("driver_id"),
        clean_str("raw_station_id").alias("station_id"),
        clean_str("raw_card_number").alias("card_number_masked"),
        # standardise provider product labels ("Gasoil 50ppm", "SANS PLOMB", "Essence", ...)
        F.when(product.rlike("gasoil|diesel"), "diesel")
        .when(product.rlike("sans plomb|essence|ssp"), "gasoline")
        .alias("fuel_type"),
        to_decimal("raw_quantity_l").alias("quantity_l"),
        to_decimal("raw_unit_price_mad", 3).alias("unit_price_mad"),
        to_decimal("raw_amount_mad").alias("amount_mad"),
        to_decimal("raw_odometer_km", 1).alias("odometer_km"),
        to_decimal("raw_engine_hours", 1).alias("engine_hours"),
        F.lower(clean_str("raw_payment_method")).alias("payment_method"),
        F.upper(clean_str("raw_currency")).alias("currency"),
        *[f"raw_{c}" for c in raw_cols],
        "_record_hash",
        *LINEAGE,
    )

    df = latest_delivery(df, ["_source_name"])  # a re-delivered file replaces its previous delivery
    df = latest_delivery(df, ["transaction_id"])  # re-delivered transactions: newest version wins
    df = flag_duplicates(df, ["transaction_id"], ["_ingested_at", "_record_hash"])
    v = vehs.select(
        F.col("vehicle_id").alias("_v_id"),
        F.col("tank_capacity_l").alias("_tank"),
        F.col("fuel_type").alias("vehicle_fuel_type"),
        F.col("vehicle_category"),
        F.col("department_id"),
    )
    df = df.join(F.broadcast(v), df["vehicle_id"] == v["_v_id"], "left")
    df = _exists_in(df, drvs, "driver_id", "driver_id", "_drv_ok")
    stations = locs.filter(F.col("location_type").isin("fuel_station", "fuel_depot")).select(
        F.col("location_id").alias("_s_id"),
        F.col("city").alias("station_city"),
        F.col("region").alias("station_region"),
        F.col("location_type").alias("station_type"),
    )
    df = df.join(F.broadcast(stations), df["station_id"] == stations["_s_id"], "left")
    tagged = apply_rules(
        df,
        [
            ("missing_transaction_id", F.col("transaction_id").isNull()),
            ("duplicate_transaction_id", F.col("_dup_rank") > 1),
            ("invalid_timestamp", F.col("transaction_ts_local").isNull()),
            ("missing_vehicle_id", F.col("vehicle_id").isNull()),
            ("unknown_vehicle_id", F.col("_v_id").isNull()),
            ("unknown_driver_id", F.col("driver_id").isNotNull() & ~F.col("_drv_ok")),
            ("unknown_station_id", F.col("_s_id").isNull()),
            ("non_positive_quantity", F.col("quantity_l").isNull() | (F.col("quantity_l") <= 0)),
            ("quantity_exceeds_tank", F.col("quantity_l") > F.col("_tank") * 1.05),
            ("invalid_fuel_type", F.col("fuel_type").isNull()),
            ("amount_mismatch", F.abs(F.col("quantity_l") * F.col("unit_price_mad") - F.col("amount_mad")) > 1.0),
        ],
    )
    # was the buyer the driver assigned to that vehicle on that day? (governance flag, not a reject)
    a = assignments.select(
        F.col("vehicle_id").alias("_a_v"),
        F.col("driver_id").alias("_a_d"),
        F.col("start_date").alias("_a_s"),
        F.coalesce("end_date", F.lit("9999-12-31").cast("date")).alias("_a_e"),
    )
    cond = (
        (tagged["vehicle_id"] == a["_a_v"])
        & (tagged["driver_id"] == a["_a_d"])
        & (F.to_date("transaction_ts_local") >= a["_a_s"])
        & (F.to_date("transaction_ts_local") <= a["_a_e"])
    )
    tagged = tagged.join(F.broadcast(a), cond, "left").withColumn("is_assigned_driver", F.col("_a_v").isNotNull())
    return tagged.withColumn("fuel_type_mismatch", F.col("fuel_type") != F.col("vehicle_fuel_type")).drop(
        "_dup_rank", "_v_id", "_drv_ok", "_s_id", "_a_v", "_a_d", "_a_s", "_a_e"
    )


# --- CMMS JSON --------------------------------------------------------------------


def maintenance(bronze: DataFrame, vehs: DataFrame, locs: DataFrame) -> DataFrame:
    df = _parse_json(bronze, schemas.MAINTENANCE)
    opened = F.col("p.opened_at").cast("timestamp")
    closed = F.col("p.closed_at").cast("timestamp")
    parts_cost = F.aggregate(
        F.coalesce(F.col("p.parts"), F.array()), F.lit(0.0), lambda acc, x: acc + x["quantity"] * x["unit_cost_mad"]
    )
    df = df.select(
        F.col("p.work_order_id").alias("work_order_id"),
        F.upper("p.vehicle_id").alias("vehicle_id"),
        F.lower("p.maintenance_type").alias("maintenance_type"),
        F.lower("p.category").alias("category"),
        F.col("p.description").alias("description"),
        F.lower("p.priority").alias("priority"),
        opened.alias("opened_at_local"),
        closed.alias("closed_at_local"),
        F.to_utc_timestamp(opened, LOCAL_TZ).alias("opened_at_utc"),
        F.to_utc_timestamp(closed, LOCAL_TZ).alias("closed_at_utc"),
        F.round((F.unix_timestamp(closed) - F.unix_timestamp(opened)) / 3600.0, 2).alias("downtime_hours"),
        F.col("p.odometer_km").alias("odometer_km"),
        F.col("p.engine_hours").alias("engine_hours"),
        F.col("p.workshop_location_id").alias("workshop_location_id"),
        F.col("p.external_garage").alias("external_garage"),
        F.col("p.technician_id").alias("technician_id"),
        F.col("p.labor_hours").alias("labor_hours"),
        F.col("p.labor_rate_mad").alias("labor_rate_mad"),
        F.round(F.col("p.labor_hours") * F.col("p.labor_rate_mad"), 2).alias("labor_cost_mad"),
        F.round(parts_cost, 2).alias("parts_cost_mad"),
        F.col("p.total_cost_mad").alias("total_cost_mad"),
        F.size(F.coalesce(F.col("p.parts"), F.array())).alias("parts_lines"),
        F.col("p.parts").alias("parts"),
        F.lower("p.status").alias("status"),
        "raw_payload",
        "_record_hash",
        *LINEAGE,
    )
    df = latest_delivery(df, ["_source_name"])  # a re-delivered file replaces its previous delivery
    df = latest_delivery(df, ["work_order_id"])  # CMMS re-exports carry updated / corrected work orders
    df = flag_duplicates(df, ["work_order_id"], ["_ingested_at", "_record_hash"])
    df = _exists_in(df, vehs, "vehicle_id", "vehicle_id", "_veh_ok")
    df = _exists_in(df, locs, "workshop_location_id", "location_id", "_loc_ok")
    return apply_rules(
        df,
        [
            ("malformed_record", F.col("work_order_id").isNull()),
            ("duplicate_work_order_id", F.col("_dup_rank") > 1),
            ("invalid_timestamp", F.col("opened_at_local").isNull()),
            ("unknown_vehicle_id", ~F.col("_veh_ok")),
            ("unknown_workshop_location_id", ~F.col("_loc_ok")),
            ("closed_before_opened", F.col("closed_at_local") < F.col("opened_at_local")),
            ("negative_labor_hours", F.col("labor_hours") < 0),
            (
                "total_cost_mismatch",
                F.abs(F.col("labor_cost_mad") + F.col("parts_cost_mad") - F.col("total_cost_mad")) > 1.0,
            ),
        ],
    ).drop("_dup_rank", "_veh_ok", "_loc_ok", "_record_hash")


def maintenance_parts(valid_maintenance: DataFrame) -> DataFrame:
    """One row per part line of a valid work order."""
    return valid_maintenance.select(
        "work_order_id", "vehicle_id", "opened_at_utc", F.posexplode("parts").alias("line_no", "part")
    ).select(
        "work_order_id",
        (F.col("line_no") + 1).alias("line_no"),
        "vehicle_id",
        "opened_at_utc",
        F.col("part.part_code").alias("part_code"),
        F.col("part.description").alias("part_description"),
        F.col("part.quantity").alias("quantity"),
        F.col("part.unit_cost_mad").alias("unit_cost_mad"),
        F.round(F.col("part.quantity") * F.col("part.unit_cost_mad"), 2).alias("line_cost_mad"),
    )


# --- telematics JSON lines ------------------------------------------------------------


def telemetry(bronze: DataFrame, vehs: DataFrame) -> DataFrame:
    df = _parse_json(bronze, schemas.TELEMETRY)
    event_ts = F.to_timestamp("p.event_ts", "yyyy-MM-dd'T'HH:mm:ss'Z'")  # session time zone is UTC
    df = df.select(
        F.col("p.device_id").alias("device_id"),
        F.upper("p.vehicle_id").alias("vehicle_id"),
        event_ts.alias("event_ts_utc"),
        F.to_date(event_ts).alias("event_date"),
        F.col("p.position.lat").alias("latitude"),
        F.col("p.position.lon").alias("longitude"),
        F.col("p.position.heading").alias("heading"),
        F.col("p.speed_kmh").alias("speed_kmh"),
        F.col("p.engine.rpm").alias("engine_rpm"),
        F.col("p.engine.temp_c").alias("engine_temp_c"),
        F.col("p.engine.hours").alias("engine_hours"),
        F.col("p.fuel_level_pct").alias("fuel_level_pct"),
        F.col("p.odometer_km").alias("odometer_km"),
        F.col("p.ignition").alias("ignition"),
        F.col("p").isNull().alias("_malformed"),
        "raw_payload",
        *LINEAGE,
    )
    df = latest_delivery(df, ["_source_name"])  # a re-delivered file replaces its previous delivery
    df = latest_delivery(df, ["vehicle_id", "event_ts_utc"])
    df = flag_duplicates(df, ["vehicle_id", "event_ts_utc"], ["_ingested_at", "raw_payload"])
    df = _exists_in(df, vehs, "vehicle_id", "vehicle_id", "_veh_ok")
    return apply_rules(
        df,
        [
            ("malformed_json", F.col("_malformed")),
            ("missing_vehicle_id", F.col("vehicle_id").isNull()),
            ("unknown_vehicle_id", ~F.col("_veh_ok")),
            ("invalid_timestamp", F.col("event_ts_utc").isNull()),
            # device clock errors: an event cannot be later than its ingestion
            ("future_timestamp", F.col("event_ts_utc") > F.col("_ingested_at") + F.expr("INTERVAL 1 DAY")),
            ("invalid_gps", ~_in_morocco(F.col("latitude"), F.col("longitude"))),
            ("duplicate_ping", F.col("_dup_rank") > 1),
            ("invalid_speed", (F.col("speed_kmh") < 0) | (F.col("speed_kmh") > 180)),
            ("invalid_fuel_level", ~F.col("fuel_level_pct").between(0, 100)),
        ],
    ).drop("_dup_rank", "_veh_ok", "_malformed")


# --- external API ------------------------------------------------------------------------


def fuel_prices(bronze: DataFrame) -> DataFrame:
    df = _parse_json(bronze, schemas.FUEL_PRICES).select(
        F.col("p.price_id").alias("price_id"),
        F.to_date("p.effective_date").alias("effective_date"),
        F.to_date("p.end_date").alias("end_date"),
        F.col("p.region").alias("region"),
        F.lower("p.fuel_type").alias("fuel_type"),
        F.col("p.price_mad_per_l").alias("price_mad_per_l"),
        "raw_payload",
        *LINEAGE,
    )
    # the incremental API pull overlaps on the watermark day -> keep the latest copy
    df = latest_per_key(df, ["price_id"], ["_ingested_at"])
    return apply_rules(
        df,
        [
            ("malformed_record", F.col("price_id").isNull() | F.col("effective_date").isNull()),
            ("invalid_price", ~F.col("price_mad_per_l").between(5, 30)),
            ("invalid_fuel_type", ~F.col("fuel_type").isin("diesel", "gasoline")),
        ],
    )


def weather(bronze: DataFrame) -> DataFrame:
    df = _parse_json(bronze, schemas.WEATHER).select(
        F.col("p.city").alias("city"),
        F.to_date("p.observation_date").alias("observation_date"),
        F.col("p.temp_max_c").alias("temp_max_c"),
        F.col("p.temp_min_c").alias("temp_min_c"),
        F.col("p.precipitation_mm").alias("precipitation_mm"),
        F.col("p.wind_speed_kmh").alias("wind_speed_kmh"),
        F.lower("p.condition").alias("condition"),
        "raw_payload",
        *LINEAGE,
    )
    df = latest_per_key(df, ["city", "observation_date"], ["_ingested_at"])
    return apply_rules(
        df,
        [
            ("malformed_record", F.col("city").isNull() | F.col("observation_date").isNull()),
            (
                "invalid_temperature",
                ~F.col("temp_max_c").between(-20, 60) | (F.col("temp_min_c") > F.col("temp_max_c")),
            ),
        ],
    )
