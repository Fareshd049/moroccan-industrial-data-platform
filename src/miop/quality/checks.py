"""Quality checks on the Silver and Gold layers (PySpark).

Severity:
* ``error`` - blocks publication to the warehouse (Airflow task fails, BI keeps
  serving the last good load);
* ``warn``  - reported and tracked, does not block.
"""

from __future__ import annotations

import json
from dataclasses import asdict, dataclass

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from miop.common.config import Settings
from miop.generators.reference import MOROCCO_BBOX
from miop.processing.gold.dimensions import UNKNOWN_KEY
from miop.processing.lake import read_table, table_exists

# Schema contracts: columns each published table must expose.
SCHEMA_CONTRACTS: dict[tuple[str, str], set[str]] = {
    ("silver", "fuel_transactions"): {
        "transaction_id",
        "transaction_ts_utc",
        "vehicle_id",
        "driver_id",
        "station_id",
        "fuel_type",
        "quantity_l",
        "unit_price_mad",
        "amount_mad",
        "odometer_km",
        "is_assigned_driver",
    },
    ("silver", "telemetry_pings"): {
        "vehicle_id",
        "event_ts_utc",
        "event_date",
        "latitude",
        "longitude",
        "speed_kmh",
        "fuel_level_pct",
    },
    ("silver", "maintenance_work_orders"): {
        "work_order_id",
        "vehicle_id",
        "maintenance_type",
        "opened_at_utc",
        "closed_at_utc",
        "total_cost_mad",
    },
    ("silver", "operations"): {"operation_id", "vehicle_id", "driver_id", "distance_km", "start_ts_utc", "status"},
    ("gold", "fact_fuel_transactions"): {
        "transaction_id",
        "date_key",
        "vehicle_key",
        "driver_key",
        "station_location_key",
        "quantity_l",
        "amount_mad",
    },
    ("gold", "fact_vehicle_operations"): {"operation_id", "date_key", "vehicle_key", "driver_key", "distance_km"},
    ("gold", "fact_maintenance"): {"work_order_id", "opened_date_key", "vehicle_key", "total_cost_mad"},
    ("gold", "kpi_vehicle_monthly"): {"vehicle_id", "year_month", "utilization_rate", "fuel_l_per_100km"},
}

# Injected defect type (generator manifest) -> Silver reject reason that must catch it.
DETECTION_MAP: dict[tuple[str, str], tuple[str, tuple[str, ...]]] = {
    ("fuel_transactions", "duplicate_transaction"): ("fuel_transactions", ("duplicate_transaction_id",)),
    ("fuel_transactions", "missing_vehicle_id"): ("fuel_transactions", ("missing_vehicle_id",)),
    ("fuel_transactions", "negative_quantity"): ("fuel_transactions", ("non_positive_quantity",)),
    ("fuel_transactions", "invalid_timestamp"): ("fuel_transactions", ("invalid_timestamp",)),
    ("fuel_transactions", "unknown_vehicle_id"): ("fuel_transactions", ("unknown_vehicle_id",)),
    ("fuel_transactions", "quantity_exceeds_tank"): ("fuel_transactions", ("quantity_exceeds_tank",)),
    ("telemetry", "duplicate_ping"): ("telemetry_pings", ("duplicate_ping",)),
    ("telemetry", "missing_vehicle_id"): ("telemetry_pings", ("missing_vehicle_id",)),
    ("telemetry", "future_timestamp"): ("telemetry_pings", ("future_timestamp",)),
    ("telemetry", "invalid_gps_null_island"): ("telemetry_pings", ("invalid_gps",)),
    ("telemetry", "invalid_gps_out_of_range"): ("telemetry_pings", ("invalid_gps",)),
    ("maintenance", "closed_before_opened"): ("maintenance_work_orders", ("closed_before_opened",)),
    ("maintenance", "negative_labor_hours"): ("maintenance_work_orders", ("negative_labor_hours",)),
    ("maintenance", "unknown_vehicle_id"): ("maintenance_work_orders", ("unknown_vehicle_id",)),
    ("operations", "negative_distance"): ("operations", ("negative_distance",)),
    ("operations", "end_before_start"): ("operations", ("end_before_start",)),
}


@dataclass
class CheckResult:
    check_name: str
    layer: str
    dataset: str
    severity: str  # error | warn
    status: str  # pass | fail
    observed: float | None
    threshold: float | None
    details: str = ""

    def to_dict(self) -> dict[str, object]:
        return asdict(self)


def _result(name, layer, dataset, severity, observed, threshold, ok, details="") -> CheckResult:
    return CheckResult(
        name,
        layer,
        dataset,
        severity,
        "pass" if ok else "fail",
        None if observed is None else float(observed),
        threshold,
        details,
    )


class QualitySuite:
    def __init__(self, spark: SparkSession, settings: Settings) -> None:
        self.spark = spark
        self.settings = settings
        self.results: list[CheckResult] = []

    def t(self, layer: str, name: str) -> DataFrame:
        return read_table(self.spark, layer, name, self.settings)

    def add(self, *args, **kwargs) -> None:
        self.results.append(_result(*args, **kwargs))

    # ------------------------------------------------------------------ checks
    def schema_contracts(self) -> None:
        for (layer, name), expected in SCHEMA_CONTRACTS.items():
            if not table_exists(layer, name, self.settings):
                self.add(f"schema_contract:{layer}.{name}", layer, name, "error", None, None, False, "table missing")
                continue
            missing = sorted(expected - set(self.t(layer, name).columns))
            self.add(
                f"schema_contract:{layer}.{name}",
                layer,
                name,
                "error",
                len(missing),
                0,
                not missing,
                f"missing columns: {missing}" if missing else "all contract columns present",
            )

    def silver_rules(self) -> None:
        fuel = self.t("silver", "fuel_transactions")
        n = fuel.count()
        dup = n - fuel.select("transaction_id").distinct().count()
        self.add("no_duplicate_transaction_ids", "silver", "fuel_transactions", "error", dup, 0, dup == 0)
        missing = fuel.filter(F.col("vehicle_id").isNull()).count()
        self.add("no_missing_vehicle_ids", "silver", "fuel_transactions", "error", missing, 0, missing == 0)
        neg = fuel.filter(F.col("quantity_l") <= 0).count()
        self.add("no_negative_fuel_quantities", "silver", "fuel_transactions", "error", neg, 0, neg == 0)
        bad_ts = fuel.filter(F.col("transaction_ts_utc").isNull()).count()
        self.add("no_invalid_timestamps", "silver", "fuel_transactions", "error", bad_ts, 0, bad_ts == 0)

        tel = self.t("silver", "telemetry_pings")
        b = MOROCCO_BBOX
        bad_gps = tel.filter(
            ~(
                F.col("latitude").between(b["lat_min"], b["lat_max"])
                & F.col("longitude").between(b["lon_min"], b["lon_max"])
            )
        ).count()
        self.add("no_invalid_gps_coordinates", "silver", "telemetry_pings", "error", bad_gps, 0, bad_gps == 0)
        tel_ts = tel.filter(F.col("event_ts_utc").isNull()).count()
        self.add("no_invalid_telemetry_timestamps", "silver", "telemetry_pings", "error", tel_ts, 0, tel_ts == 0)

        # referential integrity Silver -> validated masters
        vehicles = self.t("silver", "vehicles").select("vehicle_id")
        for ds in ("fuel_transactions", "operations", "maintenance_work_orders", "telemetry_pings"):
            orphans = (
                self.t("silver", ds).select("vehicle_id").distinct().join(vehicles, "vehicle_id", "left_anti").count()
            )
            self.add(f"fk_vehicle_id_valid:{ds}", "silver", ds, "error", orphans, 0, orphans == 0)

    def gold_rules(self) -> None:
        for fact, keys in {
            "fact_fuel_transactions": ["vehicle_key", "driver_key", "station_location_key", "department_key"],
            "fact_vehicle_operations": ["vehicle_key", "driver_key", "origin_location_key", "destination_location_key"],
            "fact_maintenance": ["vehicle_key", "workshop_location_key"],
        }.items():
            df = self.t("gold", fact)
            unknown = df.filter(F.greatest(*[(F.col(k) == UNKNOWN_KEY).cast("int") for k in keys]) == 1).count()
            self.add(f"no_unknown_member_keys:{fact}", "gold", fact, "error", unknown, 0, unknown == 0)
            dims = {"vehicle_key": "dim_vehicle", "driver_key": "dim_driver", "department_key": "dim_department"}
            for k, dim in dims.items():
                if k in keys:
                    orphans = df.select(k).distinct().join(self.t("gold", dim).select(k), k, "left_anti").count()
                    self.add(f"fk_{k}_in_{dim}:{fact}", "gold", fact, "error", orphans, 0, orphans == 0)

        fact = self.t("gold", "fact_fuel_transactions")
        total = fact.count()
        impossible = self.t("gold", "fuel_anomalies").filter(F.col("anomaly_type") == "impossible_consumption").count()
        rate = impossible / total if total else 0.0
        self.add(
            "impossible_consumption_rate",
            "gold",
            "fact_fuel_transactions",
            "warn",
            round(rate, 5),
            0.01,
            rate <= 0.01,
            f"{impossible} fills flagged as physically impossible consumption",
        )
        kpi = self.t("gold", "kpi_vehicle_monthly")
        bad_util = kpi.filter(~F.col("utilization_rate").between(0, 1)).count()
        self.add("utilization_rate_in_0_1", "gold", "kpi_vehicle_monthly", "error", bad_util, 0, bad_util == 0)

    def quarantine_rates(self, silver_metrics: dict[str, dict]) -> None:
        for ds, m in silver_metrics.items():
            if not m.get("input_rows"):
                continue
            rate = m["rejected_rows"] / m["input_rows"]
            self.add(
                f"quarantine_rate:{ds}",
                "silver",
                ds,
                "warn",
                round(rate, 5),
                0.02,
                rate <= 0.02,
                json.dumps(m.get("reject_reasons", {})),
            )

    def detection_completeness(self, manifest: dict, silver_metrics: dict[str, dict]) -> None:
        """Did Silver catch every defect deliberately injected at the source?"""
        expected: dict[tuple[str, str], int] = {}
        for (src_ds, defect), (silver_ds, _) in DETECTION_MAP.items():
            n = manifest.get("injected_defects", {}).get(src_ds, {}).get(defect, 0)
            if n:
                reasons = DETECTION_MAP[(src_ds, defect)][1]
                expected[(silver_ds, reasons[0])] = expected.get((silver_ds, reasons[0]), 0) + n
        for (silver_ds, reason), n_injected in sorted(expected.items()):
            caught = silver_metrics.get(silver_ds, {}).get("reject_reasons", {}).get(reason, 0)
            self.add(
                f"detects_injected:{silver_ds}.{reason}",
                "silver",
                silver_ds,
                "warn",
                caught,
                float(n_injected),
                caught >= n_injected,
                f"caught {caught} / injected {n_injected}",
            )
        # the reverse direction: rejects that no injected defect explains are either real source problems or
        # an over-strict / buggy rule (e.g. a rounding tolerance) - surface them by name instead of only as a rate
        explained = {(silver_ds, r) for silver_ds, reasons in DETECTION_MAP.values() for r in reasons}
        for silver_ds in sorted({ds for ds, _ in explained}):
            for reason, n in sorted(silver_metrics.get(silver_ds, {}).get("reject_reasons", {}).items()):
                if (silver_ds, reason) in explained:
                    continue
                self.add(
                    f"unexplained_rejects:{silver_ds}.{reason}",
                    "silver",
                    silver_ds,
                    "warn",
                    float(n),
                    0.0,
                    n == 0,
                    f"{n} rows rejected as '{reason}' with no injected defect behind them",
                )

    def fraud_detection(self, manifest: dict) -> None:
        """Recall/precision of 'sustained_overconsumption' vs the hidden fuel-fraud ground truth."""
        cases = manifest.get("ground_truth", {}).get("fuel_fraud_cases", [])
        if not cases:
            return
        flagged = self.t("gold", "fuel_anomalies").filter(F.col("anomaly_type") == "sustained_overconsumption")
        rows = flagged.groupBy("vehicle_id").agg(F.count("*").alias("n")).collect()
        flagged_vehicles = {r["vehicle_id"] for r in rows if r["n"] >= 3}
        fraud_vehicles = {c["vehicle_id"] for c in cases}
        tp = len(flagged_vehicles & fraud_vehicles)
        recall = tp / len(fraud_vehicles)
        precision = tp / len(flagged_vehicles) if flagged_vehicles else 0.0
        self.add(
            "fraud_detection_recall",
            "gold",
            "fuel_anomalies",
            "warn",
            round(recall, 3),
            0.8,
            recall >= 0.8,
            f"detected {tp}/{len(fraud_vehicles)} fraud vehicles: {sorted(fraud_vehicles & flagged_vehicles)}",
        )
        self.add(
            "fraud_detection_precision",
            "gold",
            "fuel_anomalies",
            "warn",
            round(precision, 3),
            0.5,
            precision >= 0.5,
            f"{len(flagged_vehicles)} vehicles flagged (>=3 overconsumption fills)",
        )
