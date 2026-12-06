"""Master data: departments, locations (sites + fuel stations), vehicles, drivers
and driver-to-vehicle assignments."""

from __future__ import annotations

import math
from dataclasses import dataclass
from datetime import date, datetime, timedelta

import numpy as np
import pandas as pd

from miop.generators.reference import (
    DEPARTMENT_SHARE,
    DEPARTMENTS,
    FIRST_NAMES,
    LAST_NAMES,
    SITES,
    VEHICLE_PROFILES,
)
from miop.generators.settings import GeneratorConfig

PLATE_LETTERS = ("A", "B", "D", "H", "W", "T")
VIN_ALPHABET = "ABCDEFGHJKLMNPRSTUVWXYZ0123456789"  # VINs exclude I, O, Q


@dataclass
class MasterData:
    departments: pd.DataFrame
    locations: pd.DataFrame
    vehicles: pd.DataFrame
    drivers: pd.DataFrame
    assignments: pd.DataFrame


def build_departments() -> pd.DataFrame:
    rows = [
        {
            "department_id": d.department_id,
            "department_name": d.name,
            "cost_center": d.cost_center,
            "primary_site_id": d.home_sites[0],
        }
        for d in DEPARTMENTS
    ]
    return pd.DataFrame(rows)


def build_locations(rng: np.random.Generator) -> pd.DataFrame:
    """Company sites, an internal fuel depot per site and public stations per city."""
    rows: list[dict[str, object]] = []
    for s in SITES:
        rows.append(
            {
                "location_id": s.location_id,
                "location_name": s.name,
                "location_type": s.site_type,
                "city": s.city,
                "region": s.region,
                "latitude": s.latitude,
                "longitude": s.longitude,
                "parent_location_id": None,
            }
        )
    station_no = 1
    for s in SITES:
        # internal fuel depot (contract price) at every operational site
        rows.append(
            {
                "location_id": f"STN{station_no:03d}",
                "location_name": f"{s.name} - Internal Fuel Depot",
                "location_type": "fuel_depot",
                "city": s.city,
                "region": s.region,
                "latitude": round(s.latitude + rng.uniform(-0.004, 0.004), 6),
                "longitude": round(s.longitude + rng.uniform(-0.004, 0.004), 6),
                "parent_location_id": s.location_id,
            }
        )
        station_no += 1
        for k in range(2):
            rows.append(
                {
                    "location_id": f"STN{station_no:03d}",
                    "location_name": f"Public Fuel Station {s.city} {('Nord', 'Sud')[k]}",
                    "location_type": "fuel_station",
                    "city": s.city,
                    "region": s.region,
                    "latitude": round(s.latitude + rng.uniform(-0.05, 0.05), 6),
                    "longitude": round(s.longitude + rng.uniform(-0.05, 0.05), 6),
                    "parent_location_id": None,
                }
            )
            station_no += 1
    return pd.DataFrame(rows)


def _plate(rng: np.random.Generator) -> str:
    return f"{rng.integers(10000, 99999)}-{rng.choice(PLATE_LETTERS)}-{rng.integers(1, 90)}"


def _vin(rng: np.random.Generator) -> str:
    return "".join(rng.choice(list(VIN_ALPHABET), size=17))


def build_vehicles(cfg: GeneratorConfig, rng: np.random.Generator) -> pd.DataFrame:
    """Allocate the fleet across departments and vehicle types with per-vehicle specs."""
    rows: list[dict[str, object]] = []
    seq = 1
    dept_counts = _largest_remainder(DEPARTMENT_SHARE, cfg.n_vehicles)
    window_start = cfg.start_date
    for dept in DEPARTMENTS:
        n_dept = dept_counts[dept.department_id]
        type_counts = _largest_remainder(dept.fleet_mix, n_dept)
        for vtype, n_type in type_counts.items():
            prof = VEHICLE_PROFILES[vtype]
            for _ in range(n_type):
                make, model = prof.makes_models[rng.integers(len(prof.makes_models))]
                model_year = int(rng.integers(2014, 2026))
                age_years = window_start.year - model_year
                acq_date = date(model_year, int(rng.integers(1, 13)), int(rng.integers(1, 29)))
                # ~4% of the fleet is commissioned during the simulated window
                if rng.random() < 0.04:
                    margin = max(5, min(30, cfg.n_days // 8))
                    acq_date = window_start + timedelta(days=int(rng.integers(margin, cfg.n_days - margin)))
                    model_year = acq_date.year
                    age_years = 0
                acq_date = max(acq_date, date(model_year, 1, 1))
                retirement = None
                if age_years >= 8 and rng.random() < 0.05:
                    margin = max(5, min(30, cfg.n_days // 8))
                    retirement = window_start + timedelta(days=int(rng.integers(margin, cfg.n_days - 5)))
                usage_mid = float(np.mean(prof.daily_usage))
                annual_usage = usage_mid * 260
                fuel_type = prof.fuel_types[rng.integers(len(prof.fuel_types))]
                rows.append(
                    {
                        "vehicle_id": f"V{seq:05d}",
                        "plate_number": _plate(rng),
                        "vin": _vin(rng),
                        "vehicle_type": vtype,
                        "vehicle_category": prof.category,
                        "make": make,
                        "model": model,
                        "model_year": model_year,
                        "fuel_type": fuel_type,
                        "tank_capacity_l": int(rng.integers(prof.tank_l[0], prof.tank_l[1] + 1)),
                        "nominal_consumption": round(float(rng.uniform(*prof.consumption)), 2),
                        "consumption_unit": "L/100km" if prof.category == "road" else "L/h",
                        "max_payload_t": prof.max_payload_t,
                        "service_interval": prof.service_interval,
                        "department_id": dept.department_id,
                        "home_location_id": dept.home_sites[rng.integers(len(dept.home_sites))],
                        "acquisition_date": acq_date.isoformat(),
                        "acquisition_cost_mad": int(rng.integers(*prof.price_mad)),
                        "initial_odometer_km": (
                            int(age_years * annual_usage * rng.uniform(0.7, 1.2)) if prof.category == "road" else None
                        ),
                        "initial_engine_hours": int(
                            age_years
                            * (annual_usage if prof.category == "equipment" else annual_usage / 45)
                            * rng.uniform(0.7, 1.2)
                        ),
                        "telematics_device_id": f"TEL-{100000 + seq}",
                        "status": "retired" if retirement else "active",
                        "retirement_date": retirement.isoformat() if retirement else None,
                    }
                )
                seq += 1
    return pd.DataFrame(rows)


def build_drivers(vehicles: pd.DataFrame, cfg: GeneratorConfig, rng: np.random.Generator) -> pd.DataFrame:
    """One driver pool per (department, license class), sized above the fleet."""
    rows: list[dict[str, object]] = []
    seq = 1
    lic = vehicles["vehicle_type"].map(lambda t: VEHICLE_PROFILES[t].license_class)
    groups = vehicles.assign(license_class=lic).groupby(["department_id", "license_class"])
    for (dept_id, license_class), grp in groups:
        pool_size = math.ceil(len(grp) * cfg.driver_pool_factor) + 1
        home_sites = grp["home_location_id"].unique()
        for _ in range(pool_size):
            hire = date(int(rng.integers(2008, 2025)), int(rng.integers(1, 13)), int(rng.integers(1, 29)))
            birth = date(int(rng.integers(1966, 2001)), int(rng.integers(1, 13)), int(rng.integers(1, 29)))
            rows.append(
                {
                    "driver_id": f"D{seq:05d}",
                    "first_name": FIRST_NAMES[rng.integers(len(FIRST_NAMES))],
                    "last_name": LAST_NAMES[rng.integers(len(LAST_NAMES))],
                    # synthetic national id (CIN) and phone -> PII handled in Silver
                    "cin": f"{''.join(rng.choice(list('ABCDEFGHJKLMNPRSTUWXYZ'), 2))}{rng.integers(100000, 999999)}",
                    "phone": f"+2126{rng.integers(10000000, 99999999)}",
                    "license_class": license_class,
                    "license_expiry_date": (cfg.end_date + timedelta(days=int(rng.integers(60, 3000)))).isoformat(),
                    "birth_date": birth.isoformat(),
                    "hire_date": hire.isoformat(),
                    "department_id": dept_id,
                    "home_location_id": home_sites[rng.integers(len(home_sites))],
                    "employment_status": "active",
                }
            )
            seq += 1
    return pd.DataFrame(rows)


def build_assignments(
    vehicles: pd.DataFrame, drivers: pd.DataFrame, cfg: GeneratorConfig, rng: np.random.Generator
) -> pd.DataFrame:
    """Non-overlapping driver<->vehicle assignments.

    Within each (department, license class) group, drivers are re-dispatched on
    two rotation dates. Inside a rotation period the mapping is injective, which
    guarantees that no driver holds two vehicles at the same time.
    """
    lic = vehicles["vehicle_type"].map(lambda t: VEHICLE_PROFILES[t].license_class)
    veh = vehicles.assign(license_class=lic)
    pieces: list[dict[str, object]] = []
    for (dept_id, license_class), grp in veh.groupby(["department_id", "license_class"]):
        pool = drivers.loc[
            (drivers["department_id"] == dept_id) & (drivers["license_class"] == license_class), "driver_id"
        ].tolist()
        margin = max(5, min(30, cfg.n_days // 8))
        cuts = sorted(rng.choice(np.arange(margin, cfg.n_days - margin), size=2, replace=False).tolist())
        boundaries = [0, *cuts, cfg.n_days]
        previous: dict[str, str] = {}
        for p in range(len(boundaries) - 1):
            p_start = cfg.start_date + timedelta(days=boundaries[p])
            p_end = cfg.start_date + timedelta(days=boundaries[p + 1] - 1)
            available = set(pool)
            mapping: dict[str, str] = {}
            vehicle_ids = grp["vehicle_id"].tolist()
            rng.shuffle(vehicle_ids)
            for vid in vehicle_ids:
                prev = previous.get(vid)
                if prev in available and rng.random() < 0.7:
                    mapping[vid] = prev
                    available.discard(prev)
            for vid in vehicle_ids:
                if vid not in mapping:
                    choice = sorted(available)[rng.integers(len(available))]
                    mapping[vid] = choice
                    available.discard(choice)
            for vid, did in mapping.items():
                pieces.append({"vehicle_id": vid, "driver_id": did, "start_date": p_start, "end_date": p_end})
            previous = mapping

    df = pd.DataFrame(pieces).sort_values(["vehicle_id", "start_date"]).reset_index(drop=True)
    # merge consecutive periods with the same driver
    merged: list[dict[str, object]] = []
    for row in df.itertuples(index=False):
        last = merged[-1] if merged else None
        if last and last["vehicle_id"] == row.vehicle_id and last["driver_id"] == row.driver_id:
            last["end_date"] = row.end_date
        else:
            merged.append(row._asdict())
    out = pd.DataFrame(merged)

    # clip to the vehicle service life
    life = vehicles.set_index("vehicle_id")[["acquisition_date", "retirement_date"]]
    acq = pd.to_datetime(out["vehicle_id"].map(life["acquisition_date"])).dt.date
    ret = pd.to_datetime(out["vehicle_id"].map(life["retirement_date"])).dt.date
    out["start_date"] = [max(s, a) for s, a in zip(out["start_date"], acq, strict=True)]
    out["end_date"] = [
        min(e, r - timedelta(days=1)) if isinstance(r, date) and not pd.isna(r) else e
        for e, r in zip(out["end_date"], ret, strict=True)
    ]
    out = out[out["start_date"] <= out["end_date"]].reset_index(drop=True)
    # the current assignment is open-ended in the operational system
    is_last = out["vehicle_id"] != out["vehicle_id"].shift(-1)
    still_open = is_last & (out["end_date"] == cfg.end_date)
    out["end_date"] = out["end_date"].astype(object).where(~still_open, None)
    out.insert(0, "assignment_id", np.arange(1, len(out) + 1))
    out["assignment_role"] = "primary"
    created = [datetime.combine(s, datetime.min.time()) + timedelta(hours=8) for s in out["start_date"]]
    out["created_at"] = created
    out["updated_at"] = [
        datetime.combine(e, datetime.min.time()) + timedelta(hours=18) if e is not None else c
        for e, c in zip(out["end_date"], created, strict=True)
    ]
    return out


def _largest_remainder(shares: dict[str, float], total: int) -> dict[str, int]:
    """Split ``total`` proportionally to ``shares`` with integer counts summing to total."""
    norm = sum(shares.values())
    raw = {k: total * v / norm for k, v in shares.items()}
    counts = {k: int(math.floor(v)) for k, v in raw.items()}
    remainder = total - sum(counts.values())
    for k in sorted(raw, key=lambda k: raw[k] - counts[k], reverse=True)[:remainder]:
        counts[k] += 1
    return counts


def build_master_data(cfg: GeneratorConfig) -> MasterData:
    rng = np.random.default_rng([cfg.seed, 1])
    departments = build_departments()
    locations = build_locations(rng)
    vehicles = build_vehicles(cfg, rng)
    drivers = build_drivers(vehicles, cfg, rng)
    assignments = build_assignments(vehicles, drivers, cfg, rng)
    return MasterData(departments, locations, vehicles, drivers, assignments)
