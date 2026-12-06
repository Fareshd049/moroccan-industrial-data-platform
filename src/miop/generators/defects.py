"""Deterministic injection of realistic data-quality defects.

Two families of defects are injected:

* **rejectable** - records the Silver layer must quarantine (duplicates, missing
  keys, negative quantities, invalid timestamps / GPS, unknown foreign keys,
  impossible values);
* **recoverable** - formatting issues Silver must standardise without losing the
  record (decimal commas, inconsistent fuel product labels).

Every injection is counted in the generation manifest, which acts as ground
truth for the data-quality tests.
"""

from __future__ import annotations

from collections import Counter

import numpy as np
import pandas as pd

BAD_TIMESTAMPS = ("2026-02-30 12:00:00", "", "31/12/2026 25:61", "not_a_date", "2026-13-01 08:00:00")
PRODUCT_VARIANTS = {
    "diesel": ("GASOIL", "gasoil ", "Diesel", "GASOIL 50PPM", " Gasoil 50ppm"),
    "gasoline": ("SANS PLOMB", "super sans plomb", "Essence", " SSP"),
}


def _pick(rng: np.random.Generator, index: pd.Index, rate: float, exclude: set[int]) -> list[int]:
    candidates = np.array([i for i in index if i not in exclude])
    n = max(1, int(round(len(index) * rate))) if len(candidates) else 0
    chosen = rng.choice(candidates, size=min(n, len(candidates)), replace=False).tolist()
    exclude.update(chosen)
    return chosen


def inject_fuel_defects(df: pd.DataFrame, rng: np.random.Generator) -> tuple[pd.DataFrame, Counter]:
    """Defects on the fuel-card CSV export (string-typed columns)."""
    counts: Counter = Counter()
    df = df.copy()
    used: set[int] = set()

    for i in _pick(rng, df.index, 0.0008, used):
        df.at[i, "vehicle_id"] = ""
        counts["missing_vehicle_id"] += 1
    for i in _pick(rng, df.index, 0.0008, used):
        df.at[i, "quantity_l"] = f"-{df.at[i, 'quantity_l']}"
        counts["negative_quantity"] += 1
    for i in _pick(rng, df.index, 0.0005, used):
        df.at[i, "transaction_datetime"] = BAD_TIMESTAMPS[rng.integers(len(BAD_TIMESTAMPS))]
        counts["invalid_timestamp"] += 1
    for i in _pick(rng, df.index, 0.0004, used):
        df.at[i, "vehicle_id"] = f"V9{rng.integers(1000, 9999)}"
        counts["unknown_vehicle_id"] += 1
    for i in _pick(rng, df.index, 0.0004, used):
        # +800 L guarantees the value exceeds every tank in the fleet (max 700 L)
        df.at[i, "quantity_l"] = f"{float(df.at[i, 'quantity_l']) * rng.uniform(2, 4) + 800:.2f}"
        counts["quantity_exceeds_tank"] += 1
    for i in _pick(rng, df.index, 0.0005, used):
        odo = df.at[i, "odometer_km"]
        if odo:
            df.at[i, "odometer_km"] = f"{float(odo) * 10:.1f}"  # extra digit typed at the pump
            counts["odometer_typo"] += 1
    # recoverable formatting issues
    for i in _pick(rng, df.index, 0.003, used):
        df.at[i, "quantity_l"] = str(df.at[i, "quantity_l"]).replace(".", ",")
        counts["recoverable_decimal_comma"] += 1
    for i in _pick(rng, df.index, 0.03, used):
        fuel = "diesel" if "gasoil" in str(df.at[i, "product"]).lower() else "gasoline"
        variants = PRODUCT_VARIANTS[fuel]
        df.at[i, "product"] = variants[rng.integers(len(variants))]
        counts["recoverable_product_label"] += 1
    # exact duplicate rows (file re-export) - appended last so they are true copies
    dup_idx = rng.choice(np.array(sorted(set(df.index) - used)), size=max(1, int(len(df) * 0.004)), replace=False)
    df = pd.concat([df, df.loc[dup_idx]], ignore_index=True)
    counts["duplicate_transaction"] += len(dup_idx)
    return df, counts


def inject_telemetry_defects(df: pd.DataFrame, rng: np.random.Generator) -> tuple[pd.DataFrame, Counter]:
    counts: Counter = Counter()
    df = df.copy()
    used: set[int] = set()
    for i in _pick(rng, df.index, 0.0005, used):
        df.at[i, "lat"], df.at[i, "lon"] = 0.0, 0.0
        counts["invalid_gps_null_island"] += 1
    for i in _pick(rng, df.index, 0.0002, used):
        df.at[i, "lat"] = float(rng.uniform(91, 99))
        counts["invalid_gps_out_of_range"] += 1
    for i in _pick(rng, df.index, 0.0003, used):
        df.at[i, "vehicle_id"] = None
        counts["missing_vehicle_id"] += 1
    for i in _pick(rng, df.index, 0.0001, used):
        df.at[i, "event_ts"] = df.at[i, "event_ts"] + pd.Timedelta(days=730)
        counts["future_timestamp"] += 1
    dup_idx = rng.choice(np.array(sorted(set(df.index) - used)), size=max(1, int(len(df) * 0.003)), replace=False)
    df = pd.concat([df, df.loc[dup_idx]], ignore_index=True)
    counts["duplicate_ping"] += len(dup_idx)
    return df, counts


def inject_maintenance_defects(
    work_orders: list[dict[str, object]], rng: np.random.Generator
) -> tuple[list[dict[str, object]], Counter]:
    counts: Counter = Counter()
    n = len(work_orders)
    idx = rng.permutation(n)
    k = max(1, int(n * 0.005))
    for i in idx[:k]:
        wo = work_orders[i]
        if wo["closed_at"] is not None:
            wo["closed_at"], wo["opened_at"] = wo["opened_at"], wo["closed_at"]
            counts["closed_before_opened"] += 1
    for i in idx[k : 2 * k]:
        work_orders[i]["labor_hours"] = -abs(float(work_orders[i]["labor_hours"]))
        counts["negative_labor_hours"] += 1
    for i in idx[2 * k : 3 * k]:
        work_orders[i]["vehicle_id"] = f"V9{rng.integers(1000, 9999)}"
        counts["unknown_vehicle_id"] += 1
    return work_orders, counts


def inject_operations_defects(df: pd.DataFrame, rng: np.random.Generator) -> tuple[pd.DataFrame, Counter]:
    counts: Counter = Counter()
    df = df.copy()
    used: set[int] = set()
    completed = df.index[df["status"] == "completed"]
    for i in _pick(rng, completed, 0.0005, used):
        df.at[i, "distance_km"] = -abs(float(df.at[i, "distance_km"])) - 1
        counts["negative_distance"] += 1
    for i in _pick(rng, completed, 0.0005, used):
        df.at[i, "end_ts"] = df.at[i, "start_ts"] - pd.Timedelta(hours=2)
        counts["end_before_start"] += 1
    return df, counts
