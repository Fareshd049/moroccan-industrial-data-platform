"""Day-by-day fleet simulation.

Each vehicle is simulated as a small state machine (tank level, odometer,
engine hours, current location, workshop downtime). From that single source of
truth we derive mutually consistent datasets:

* operations (shift-level trips / equipment shifts)   -> operational PostgreSQL
* fuel transactions (fuel-card provider export)       -> CSV
* maintenance work orders (CMMS export)               -> JSON
* telemetry pings (on-board telematics)               -> JSON lines

Ground truth that the platform should later rediscover (fuel fraud cases,
breakdowns preceded by engine overheating) is returned separately.
"""

from __future__ import annotations

import math
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta
from typing import Any

import numpy as np
import pandas as pd

from miop.generators.master_data import MasterData
from miop.generators.reference import (
    CARGO_BY_DEPARTMENT,
    DEPARTMENTS,
    PUBLIC_HOLIDAYS,
    RAMADAN,
    ROAD_DETOUR_FACTOR,
    SITE_BY_ID,
    TECHNICIANS,
    VEHICLE_PROFILES,
)
from miop.generators.settings import GeneratorConfig

ROUTED_TYPES = {"heavy_truck", "light_truck", "van"}
OCCASIONALLY_ROUTED = {"pickup", "car"}
AVG_SPEED_KMH = {
    "heavy_truck": 58,
    "tipper_truck": 32,
    "light_truck": 62,
    "van": 64,
    "pickup": 60,
    "car": 70,
    "bus": 42,
}
WORKSHOP_SITES = ("LOC001", "LOC002", "LOC003", "LOC004", "LOC006", "LOC012")
COST_CLASS = {
    "car": 0.35,
    "van": 0.5,
    "pickup": 0.5,
    "light_truck": 0.7,
    "heavy_truck": 1.0,
    "tipper_truck": 1.0,
    "bus": 1.0,
    "excavator": 1.5,
    "wheel_loader": 1.4,
    "bulldozer": 1.6,
}
PARTS: dict[str, tuple[tuple[str, str, float], ...]] = {
    "oil_service": (
        ("ENG-OIL-15W40", "Engine oil 15W40 (litre)", 38.0),
        ("FLT-OIL", "Oil filter", 180.0),
        ("FLT-AIR", "Air filter", 420.0),
        ("FLT-FUEL", "Fuel filter", 260.0),
    ),
    "brakes": (("BRK-PAD", "Brake pad set", 1400.0), ("BRK-DISC", "Brake disc", 2100.0)),
    "tires": (("TYR-HD", "Heavy duty tire", 4200.0), ("TYR-VAL", "Tire valve kit", 120.0)),
    "electrical": (
        ("ELC-BAT", "Battery 12V", 2600.0),
        ("ELC-ALT", "Alternator", 5200.0),
        ("ELC-STR", "Starter motor", 4800.0),
    ),
    "suspension": (("SUS-SHK", "Shock absorber", 1800.0), ("SUS-LEAF", "Leaf spring", 3500.0)),
    "cooling": (
        ("COL-RAD", "Radiator", 9500.0),
        ("COL-PMP", "Water pump", 3200.0),
        ("COL-FLD", "Coolant (litre)", 45.0),
    ),
    "hydraulics": (
        ("HYD-HOSE", "Hydraulic hose", 900.0),
        ("HYD-PMP", "Hydraulic pump", 38000.0),
        ("HYD-OIL", "Hydraulic oil (litre)", 42.0),
    ),
    "transmission": (("TRN-CLU", "Clutch kit", 8500.0), ("TRN-GBX", "Gearbox overhaul kit", 42000.0)),
    "engine": (
        ("ENG-TURBO", "Turbocharger", 24000.0),
        ("ENG-INJ", "Fuel injector", 4500.0),
        ("ENG-GSK", "Head gasket kit", 6500.0),
    ),
    "towing": (("SRV-TOW", "Towing service", 2500.0),),
}
CORRECTIVE_CATEGORIES = {
    "road": ("brakes", "tires", "electrical", "suspension", "cooling"),
    "equipment": ("hydraulics", "electrical", "cooling", "tires"),
}
BREAKDOWN_CATEGORIES = {"road": ("engine", "transmission", "cooling"), "equipment": ("hydraulics", "engine")}


@dataclass
class SimulationResult:
    operations: pd.DataFrame
    fuel_transactions: pd.DataFrame
    work_orders: list[dict[str, object]]
    telemetry: pd.DataFrame
    fraud_cases: list[dict[str, object]] = field(default_factory=list)
    breakdowns: list[dict[str, object]] = field(default_factory=list)


@dataclass
class _Context:
    cfg: GeneratorConfig
    days: list[date]
    op_prob: np.ndarray
    ramadan: np.ndarray
    price: dict[tuple[str, str], np.ndarray]
    tmax: dict[str, np.ndarray]
    dist_km: dict[tuple[str, str], float]
    depot_by_site: dict[str, str]
    public_by_city: dict[str, list[str]]
    region_by_location: dict[str, str]
    driver_by_day: dict[str, np.ndarray]
    substitutes: dict[tuple[str, str], list[str]]


def haversine_km(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    r = 6371.0
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dp, dl = p2 - p1, math.radians(lon2 - lon1)
    a = math.sin(dp / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2) ** 2
    return 2 * r * math.asin(math.sqrt(a))


def _build_context(cfg: GeneratorConfig, master: MasterData, prices: pd.DataFrame, weather: pd.DataFrame) -> _Context:
    days = [cfg.start_date + timedelta(days=i) for i in range(cfg.n_days)]
    op_prob = np.empty(len(days))
    ramadan = np.zeros(len(days), dtype=bool)
    for i, d in enumerate(days):
        wd = d.weekday()
        p = 0.93 if wd < 5 else (0.62 if wd == 5 else 0.08)
        if d in PUBLIC_HOLIDAYS:
            p = 0.10
        op_prob[i] = p
        ramadan[i] = RAMADAN[0] <= d <= RAMADAN[1]

    # daily price per (region, fuel_type) by forward-filling the revision dates
    day_index = pd.DatetimeIndex(pd.to_datetime(days))
    price: dict[tuple[str, str], np.ndarray] = {}
    for (region, fuel_type), grp in prices.groupby(["region", "fuel_type"]):
        s = grp.set_index(pd.to_datetime(grp["effective_date"]))["price_mad_per_l"].sort_index()
        price[(region, fuel_type)] = s.reindex(s.index.union(day_index)).ffill().reindex(day_index).to_numpy()

    tmax = {city: grp.sort_values("observation_date")["temp_max_c"].to_numpy() for city, grp in weather.groupby("city")}

    sites = list(SITE_BY_ID.values())
    dist_km = {
        (a.location_id, b.location_id): haversine_km(a.latitude, a.longitude, b.latitude, b.longitude)
        * ROAD_DETOUR_FACTOR
        for a in sites
        for b in sites
    }
    loc = master.locations
    depot_by_site = dict(
        zip(
            loc.loc[loc["location_type"] == "fuel_depot", "parent_location_id"],
            loc.loc[loc["location_type"] == "fuel_depot", "location_id"],
            strict=True,
        )
    )
    public_by_city = loc[loc["location_type"] == "fuel_station"].groupby("city")["location_id"].apply(list).to_dict()
    region_by_location = dict(zip(loc["location_id"], loc["region"], strict=True))

    # driver per vehicle per day from the assignment intervals
    driver_by_day: dict[str, np.ndarray] = {}
    n = len(days)
    for row in master.assignments.itertuples(index=False):
        arr = driver_by_day.setdefault(row.vehicle_id, np.full(n, None, dtype=object))
        s = (row.start_date - cfg.start_date).days
        e = ((row.end_date or cfg.end_date) - cfg.start_date).days
        arr[max(s, 0) : e + 1] = row.driver_id
    substitutes = master.drivers.groupby(["department_id", "license_class"])["driver_id"].apply(list).to_dict()
    return _Context(
        cfg,
        days,
        op_prob,
        ramadan,
        price,
        tmax,
        dist_km,
        depot_by_site,
        public_by_city,
        region_by_location,
        driver_by_day,
        substitutes,
    )


def _work_order(
    kind: str,
    category: str,
    vehicle: Any,
    opened: datetime,
    duration_h: float,
    odometer: float | None,
    engine_hours: float,
    workshop: str,
    external: bool,
    rng: np.random.Generator,
) -> dict[str, object]:
    cls = COST_CLASS[vehicle.vehicle_type]
    parts: list[dict[str, object]] = []
    if kind == "preventive":
        oil_l = {"car": 5, "van": 8, "pickup": 8, "light_truck": 14}.get(vehicle.vehicle_type, 38)
        for code, desc, cost in PARTS["oil_service"]:
            qty = oil_l if code.startswith("ENG-OIL") else 1
            parts.append(
                {
                    "part_code": code,
                    "description": desc,
                    "quantity": qty,
                    "unit_cost_mad": round(cost * (1 if code.startswith("ENG-OIL") else cls), 2),
                }
            )
        labor_h = rng.uniform(2, 5) * (1.3 if vehicle.vehicle_category == "equipment" else 1.0)
        description = "Scheduled preventive service (oil, filters, inspection)"
    else:
        catalog = PARTS[category]
        n_lines = int(rng.integers(1, min(3, len(catalog)) + 1))
        for idx in rng.choice(len(catalog), size=n_lines, replace=False):
            code, desc, cost = catalog[idx]
            qty = int(rng.integers(1, 7)) if code.startswith("TYR") else int(rng.integers(1, 3))
            if "(litre)" in desc:
                qty = int(rng.integers(10, 60))
            parts.append(
                {
                    "part_code": code,
                    "description": desc,
                    "quantity": qty,
                    "unit_cost_mad": round(cost * cls * rng.uniform(0.9, 1.15), 2),
                }
            )
        if kind == "breakdown" and external:
            code, desc, cost = PARTS["towing"][0]
            parts.append({"part_code": code, "description": desc, "quantity": 1, "unit_cost_mad": cost})
        labor_h = rng.uniform(12, 45) if kind == "breakdown" else rng.uniform(3, 14)
        description = f"{'Breakdown' if kind == 'breakdown' else 'Corrective'} repair - {category}"
    labor_rate = 350.0 if external else 220.0
    # invoice arithmetic uses the hours as stated on the work order (rounded), so total == hours x rate + parts
    labor_h = round(labor_h, 2)
    parts_cost = sum(p["quantity"] * p["unit_cost_mad"] for p in parts)
    labor_cost = labor_h * labor_rate
    return {
        "vehicle_id": vehicle.vehicle_id,
        "maintenance_type": kind,
        "category": "oil_service" if kind == "preventive" else category,
        "description": description,
        "priority": {"preventive": "low", "corrective": "medium", "breakdown": "critical"}[kind],
        "opened_at": opened,
        "closed_at": opened + timedelta(hours=duration_h),
        "odometer_km": None if odometer is None else round(odometer, 1),
        "engine_hours": round(engine_hours, 1),
        "workshop_location_id": workshop,
        "external_garage": external,
        "technician_id": TECHNICIANS[rng.integers(len(TECHNICIANS))],
        "labor_hours": round(labor_h, 2),
        "labor_rate_mad": labor_rate,
        "parts": parts,
        "total_cost_mad": round(parts_cost + labor_cost, 2),
    }


def _station_for(ctx: _Context, site_id: str, category: str, rng: np.random.Generator) -> str:
    if category == "equipment" or rng.random() < 0.45:
        return ctx.depot_by_site[site_id]
    publics = ctx.public_by_city[SITE_BY_ID[site_id].city]
    return publics[rng.integers(len(publics))]


def _simulate_vehicle(
    v: Any, v_index: int, ctx: _Context, fraud: dict[str, object] | None
) -> tuple[list[dict], list[dict], list[dict], list[dict], list[dict]]:
    cfg = ctx.cfg
    rng = np.random.default_rng([cfg.seed, 100, v_index])
    prof = VEHICLE_PROFILES[v.vehicle_type]
    road = prof.category == "road"
    dept = next(d for d in DEPARTMENTS if d.department_id == v.department_id)
    cap = float(v.tank_capacity_l)
    reserve = 0.12 * cap
    level = cap * rng.uniform(0.5, 0.9)
    odo = float(v.initial_odometer_km) if road else None
    eh = float(v.initial_engine_hours)
    meter = odo if road else eh
    next_service = (math.floor(meter / v.service_interval) + 1) * v.service_interval
    # company fuel-card policy: top up at the end of the shift below 65-90% (road)
    refuel_threshold = rng.uniform(0.65, 0.90) if road else 0.60
    age = max(0, cfg.start_date.year - int(v.model_year))
    acq = date.fromisoformat(v.acquisition_date)
    ret = date.fromisoformat(v.retirement_date) if isinstance(v.retirement_date, str) else None
    home = v.home_location_id
    current = home
    home_city = SITE_BY_ID[home].city
    region_fuel_key = v.fuel_type
    lic = prof.license_class
    workshop = min(WORKSHOP_SITES, key=lambda w: ctx.dist_km[(home, w)])

    n = len(ctx.days)
    breakdown_days = rng.random(n) < 0.0009 * (1 + age / 5)
    corrective_days = rng.random(n) < 0.0035 * (1 + age / 8)
    overheat_days = np.zeros(n, dtype=bool)
    for b in np.flatnonzero(breakdown_days):
        overheat_days[max(0, b - 3) : b] = True

    ops: list[dict] = []
    fuel: list[dict] = []
    wos: list[dict] = []
    tel: list[dict] = []
    breakdowns: list[dict] = []
    downtime_until: date | None = None
    pending_service = False
    max_km = prof.daily_usage[1] * 1.2

    for i, d in enumerate(ctx.days):
        if d < acq or (ret and d >= ret):
            continue
        if downtime_until and d <= downtime_until:
            continue
        day_start = datetime.combine(d, datetime.min.time())
        meter_now = odo if road else eh

        if pending_service:
            duration = rng.uniform(3, 9) * (1.4 if not road else 1.0)
            opened = day_start + timedelta(hours=7.5 + rng.uniform(0, 1.5))
            wos.append(_work_order("preventive", "oil_service", v, opened, duration, odo, eh, workshop, False, rng))
            downtime_until = (opened + timedelta(hours=duration)).date()
            next_service += v.service_interval
            pending_service = False
            continue
        if breakdown_days[i] or corrective_days[i]:
            kind = "breakdown" if breakdown_days[i] else "corrective"
            cat_pool = (BREAKDOWN_CATEGORIES if kind == "breakdown" else CORRECTIVE_CATEGORIES)[prof.category]
            category = cat_pool[rng.integers(len(cat_pool))]
            duration = rng.uniform(36, 200) if kind == "breakdown" else rng.uniform(4, 56)
            opened = day_start + timedelta(hours=rng.uniform(6.5, 15))
            external = current != home and kind == "breakdown"
            wos.append(
                _work_order(
                    kind, category, v, opened, duration, odo, eh, current if external else workshop, external, rng
                )
            )
            if kind == "breakdown":
                breakdowns.append({"vehicle_id": v.vehicle_id, "date": d.isoformat(), "category": category})
            downtime_until = (opened + timedelta(hours=duration)).date()
            current = home  # vehicle is repaired / towed back to its home base
            continue
        if rng.random() >= ctx.op_prob[i]:
            continue

        driver = ctx.driver_by_day.get(v.vehicle_id, np.full(n, None, dtype=object))[i]
        if driver is None:
            continue
        if rng.random() < 0.01:  # occasional substitute driver
            pool = ctx.substitutes[(v.department_id, lic)]
            driver = pool[rng.integers(len(pool))]

        cargo_pool = CARGO_BY_DEPARTMENT[v.department_id]
        origin = current
        start = day_start + timedelta(hours=rng.uniform(6.0, 8.5) + (1.0 if ctx.ramadan[i] else 0.0))
        if rng.random() < 0.015:
            ops.append(
                {
                    "vehicle_id": v.vehicle_id,
                    "driver_id": driver,
                    "department_id": v.department_id,
                    "operation_date": d,
                    "operation_type": "cancelled_dispatch",
                    "origin_location_id": origin,
                    "destination_location_id": origin,
                    "trip_count": 0,
                    "cargo_type": None,
                    "load_tonnes": None,
                    "distance_km": 0.0,
                    "engine_hours": 0.0,
                    "start_ts": start,
                    "end_ts": start,
                    "status": "cancelled",
                }
            )
            continue

        mode = "local"
        dest = origin
        trip_count = 1
        if road:
            routed = v.vehicle_type in ROUTED_TYPES or (v.vehicle_type in OCCASIONALLY_ROUTED and rng.random() < 0.3)
            if routed and current != home:
                dest, mode = home, "oneway"
                route_km = ctx.dist_km[(current, home)]
            elif routed:
                round_c = [x for x in dept.destinations if x != home and 2 * ctx.dist_km[(home, x)] <= max_km]
                one_c = [x for x in dept.destinations if x != home and ctx.dist_km[(home, x)] <= max_km]
                if round_c and rng.random() < 0.6:
                    dest, mode = round_c[rng.integers(len(round_c))], "round"
                elif one_c:
                    dest, mode = one_c[rng.integers(len(one_c))], "oneway"
            if mode == "round":
                route_km = 2 * ctx.dist_km[(origin, dest)]
            elif mode == "oneway":
                route_km = ctx.dist_km[(origin, dest)]
            else:
                route_km = rng.uniform(*prof.daily_usage) * (0.85 if ctx.ramadan[i] else 1.0)
            km = route_km + (rng.uniform(5, 25) if mode != "local" else 0.0)
            if v.vehicle_type == "tipper_truck":
                trip_count = max(1, round(km / rng.uniform(12, 25)))
            elif mode == "local" and v.vehicle_type in {"light_truck", "van", "bus"}:
                trip_count = int(rng.integers(2, 7))
            speed = AVG_SPEED_KMH[v.vehicle_type]
            drive_h = km / speed
            duration = min(drive_h + rng.uniform(0.8, 2.5), 14.0)
            op_hours = drive_h + rng.uniform(0.3, 1.0)
            load_ratio = rng.uniform(0.55, 1.0) if prof.max_payload_t > 0 else 0.0
            load_t = round(prof.max_payload_t * load_ratio, 2) if prof.max_payload_t > 0 else None
            if v.vehicle_type in {"car", "bus"}:
                load_t, load_ratio = None, 0.0
            op_type = {
                "tipper_truck": "haulage",
                "bus": "staff_shuttle",
                "car": "business_trip",
            }.get(v.vehicle_type, "transport" if mode != "local" else "local_delivery")
        else:
            km = 0.0
            speed = 6.0
            op_hours = rng.uniform(*prof.daily_usage) * (0.85 if ctx.ramadan[i] else 1.0)
            duration = op_hours + rng.uniform(0.5, 1.5)
            load_t, load_ratio = None, 0.0
            op_type = {"excavator": "excavation", "wheel_loader": "loading", "bulldozer": "earthmoving"}[v.vehicle_type]
            start = day_start + timedelta(hours=rng.uniform(6.5, 8.0))

        end = start + timedelta(hours=duration)
        heat = 0.04 if ctx.tmax[home_city][i] > 33 else 0.0
        factor = (1 + 0.006 * age + heat + 0.06 * load_ratio) * rng.normal(1.0, 0.05)
        cons = (km * v.nominal_consumption / 100 if road else op_hours * v.nominal_consumption) * factor

        level_start = level
        refuel_f = float("nan")
        level_after_refuel = float("nan")
        if cons > level - reserve:
            f = max(0.0, (level - reserve) / cons)
            fill_to = cap * rng.uniform(0.95, 1.0)
            qty = fill_to - (level - cons * f)
            loc_site = dest if (mode != "local" and f >= 0.35) else origin
            fuel.append(
                {
                    "vehicle_id": v.vehicle_id,
                    "driver_id": driver,
                    "transaction_ts": start + timedelta(hours=duration * f),
                    "station_id": _station_for(ctx, loc_site, prof.category, rng),
                    "quantity_l": qty,
                    "odometer_km": None if not road else odo + km * f,
                    "engine_hours": eh + op_hours * f,
                    "day_index": i,
                    "fuel_type": region_fuel_key,
                }
            )
            refuel_f, level_after_refuel = f, fill_to
            level = fill_to - cons * (1 - f)
        else:
            level -= cons
        level = max(level, 0.02 * cap)

        ops.append(
            {
                "vehicle_id": v.vehicle_id,
                "driver_id": driver,
                "department_id": v.department_id,
                "operation_date": d,
                "operation_type": op_type,
                "origin_location_id": origin,
                "destination_location_id": dest,
                "trip_count": trip_count,
                "cargo_type": cargo_pool[rng.integers(len(cargo_pool))] if load_t else None,
                "load_tonnes": load_t,
                "distance_km": round(km, 1),
                "engine_hours": round(op_hours, 2),
                "start_ts": start,
                "end_ts": end,
                "status": "completed",
            }
        )
        o_site, d_site = SITE_BY_ID[origin], SITE_BY_ID[dest]
        tel.append(
            {
                "vehicle_id": v.vehicle_id,
                "device_id": v.telematics_device_id,
                "start": start,
                "duration_h": duration,
                "mode": mode,
                "o_lat": o_site.latitude,
                "o_lon": o_site.longitude,
                "d_lat": d_site.latitude,
                "d_lon": d_site.longitude,
                "km": km,
                "odo_start": odo if road else np.nan,
                "eh_start": eh,
                "eh_total": op_hours,
                "lvl_start": level_start,
                "cons": cons,
                "ref_f": refuel_f,
                "lvl_after": level_after_refuel,
                "cap": cap,
                "overheat": bool(overheat_days[i]),
                "road": road,
                "speed": speed,
            }
        )

        if road:
            odo += km
        eh += op_hours
        if mode == "oneway":  # round trips and local work end where they started
            current = dest

        # fuel fraud: fuel bought on the card disappears from the tank (siphoning)
        if fraud and fraud["start_index"] <= i <= fraud["end_index"]:
            level = max(level - cons * float(fraud["drain_factor"]), 0.05 * cap)

        if level < refuel_threshold * cap or rng.random() < 0.08:
            fill_to = cap * rng.uniform(0.96, 1.0)
            qty = fill_to - level
            if qty >= 5:
                fuel.append(
                    {
                        "vehicle_id": v.vehicle_id,
                        "driver_id": driver,
                        "transaction_ts": end + timedelta(minutes=float(rng.uniform(10, 45))),
                        "station_id": _station_for(ctx, current, prof.category, rng),
                        "quantity_l": qty,
                        "odometer_km": odo,
                        "engine_hours": eh,
                        "day_index": i,
                        "fuel_type": region_fuel_key,
                    }
                )
                level = fill_to

        meter_now = odo if road else eh
        if meter_now >= next_service:
            pending_service = True

    return ops, fuel, wos, tel, breakdowns


def _choose_fraud(vehicles: pd.DataFrame, cfg: GeneratorConfig) -> dict[str, dict[str, object]]:
    rng = np.random.default_rng([cfg.seed, 4])
    eligible = vehicles[
        vehicles["vehicle_type"].isin(["heavy_truck", "light_truck", "van", "pickup"])
        & (vehicles["status"] == "active")
    ]["vehicle_id"].to_numpy()
    chosen = rng.choice(eligible, size=min(cfg.n_fraud_vehicles, len(eligible)), replace=False)
    out: dict[str, dict[str, object]] = {}
    for vid in sorted(chosen):
        length = int(rng.integers(min(30, cfg.n_days // 3), min(90, cfg.n_days // 2) + 1))
        start = int(rng.integers(0, cfg.n_days - length))
        out[str(vid)] = {
            "vehicle_id": str(vid),
            "start_index": start,
            "end_index": start + length - 1,
            "start_date": (cfg.start_date + timedelta(days=start)).isoformat(),
            "end_date": (cfg.start_date + timedelta(days=start + length - 1)).isoformat(),
            "drain_factor": round(float(rng.uniform(0.30, 0.45)), 3),
        }
    return out


def _price_fuel(fuel: pd.DataFrame, ctx: _Context, cfg: GeneratorConfig) -> pd.DataFrame:
    rng = np.random.default_rng([cfg.seed, 5])
    region = fuel["station_id"].map(ctx.region_by_location)
    base = np.array(
        [ctx.price[(r, f)][i] for r, f, i in zip(region, fuel["fuel_type"], fuel["day_index"], strict=True)]
    )
    is_depot = fuel["station_id"].isin(set(ctx.depot_by_site.values())).to_numpy()
    premium = np.where(is_depot, -0.35, rng.normal(0.0, 0.04, len(fuel)))
    fuel["unit_price_mad"] = np.round(base + premium, 2)
    fuel["quantity_l"] = fuel["quantity_l"].round(2)
    fuel["amount_mad"] = (fuel["quantity_l"] * fuel["unit_price_mad"]).round(2)
    fuel["payment_method"] = np.where(
        is_depot, "internal_depot", np.where(rng.random(len(fuel)) < 0.02, "cash", "fuel_card")
    )
    return fuel


def _telemetry(tel_ops: pd.DataFrame, cfg: GeneratorConfig) -> pd.DataFrame:
    """Vectorised expansion of operations into periodic telemetry pings."""
    rng = np.random.default_rng([cfg.seed, 6])
    interval_h = cfg.telemetry_interval_minutes / 60
    n_pings = (np.floor(tel_ops["duration_h"] / interval_h).astype(int) + 1).to_numpy()
    t = tel_ops.loc[tel_ops.index.repeat(n_pings)].reset_index(drop=True)
    # ping number within each operation: 0, 1, 2, ... (vectorised cumcount)
    k = np.arange(n_pings.sum()) - np.repeat(np.cumsum(n_pings) - n_pings, n_pings)
    elapsed_h = k * interval_h
    p = np.clip(elapsed_h / t["duration_h"].to_numpy(), 0, 1)

    mode = t["mode"].to_numpy()
    frac = np.where(mode == "round", np.where(p < 0.5, 2 * p, 2 * (1 - p)), np.where(mode == "oneway", p, 0.0))
    road = t["road"].to_numpy()
    local_sigma = np.where(road, 0.02, 0.004)
    is_local = mode == "local"
    lat = t["o_lat"].to_numpy() + (t["d_lat"].to_numpy() - t["o_lat"].to_numpy()) * frac
    lon = t["o_lon"].to_numpy() + (t["d_lon"].to_numpy() - t["o_lon"].to_numpy()) * frac
    lat = lat + np.where(is_local, rng.normal(0, 1, len(t)) * local_sigma, rng.normal(0, 0.003, len(t)))
    lon = lon + np.where(is_local, rng.normal(0, 1, len(t)) * local_sigma, rng.normal(0, 0.003, len(t)))
    outbound = (mode == "oneway") | ((mode == "round") & (p < 0.5))
    dlat = np.where(outbound, t["d_lat"] - t["o_lat"], t["o_lat"] - t["d_lat"])
    dlon = np.where(outbound, t["d_lon"] - t["o_lon"], t["o_lon"] - t["d_lon"])
    heading = np.where(is_local, rng.uniform(0, 360, len(t)), np.degrees(np.arctan2(dlon, dlat)) % 360)

    moving = rng.random(len(t)) > np.where(road, 0.18, 0.30)
    speed = np.where(
        road,
        np.where(moving, t["speed"].to_numpy() * rng.uniform(0.5, 1.35, len(t)), 0.0),
        np.where(moving, rng.uniform(1, 12, len(t)), 0.0),
    )
    rpm = np.where(speed > 0, rng.uniform(1100, 1900, len(t)), rng.uniform(600, 800, len(t)))
    rpm = np.where(road, rpm, rng.uniform(1200, 2000, len(t)))
    temp = np.where(t["overheat"].to_numpy(), rng.normal(106, 3, len(t)), rng.normal(88, 3, len(t)))

    ref_f = t["ref_f"].to_numpy()
    cons = t["cons"].to_numpy()
    before = np.isnan(ref_f) | (p < ref_f)
    level = np.where(
        before, t["lvl_start"].to_numpy() - cons * p, t["lvl_after"].to_numpy() - cons * (p - np.nan_to_num(ref_f))
    )
    fuel_pct = np.clip(level / t["cap"].to_numpy() * 100, 0, 100)

    local_ts = t["start"] + pd.to_timedelta(elapsed_h, unit="h")
    utc_ts = (
        pd.DatetimeIndex(local_ts)
        .tz_localize("Africa/Casablanca", ambiguous="NaT", nonexistent="shift_forward")
        .tz_convert("UTC")
    )
    out = pd.DataFrame(
        {
            "device_id": t["device_id"],
            "vehicle_id": t["vehicle_id"],
            "event_ts": utc_ts,
            "lat": np.round(lat, 6),
            "lon": np.round(lon, 6),
            "heading": np.round(heading, 1),
            "speed_kmh": np.round(speed, 1),
            "rpm": np.round(rpm).astype(int),
            "engine_temp_c": np.round(temp, 1),
            "engine_hours": np.round(t["eh_start"].to_numpy() + t["eh_total"].to_numpy() * p, 2),
            "fuel_level_pct": np.round(fuel_pct, 1),
            "odometer_km": np.round(t["odo_start"].to_numpy() + t["km"].to_numpy() * p, 1),
            "ignition": True,
        }
    )
    return out.dropna(subset=["event_ts"]).sort_values(["event_ts", "vehicle_id"]).reset_index(drop=True)


def simulate(cfg: GeneratorConfig, master: MasterData, prices: pd.DataFrame, weather: pd.DataFrame) -> SimulationResult:
    """Run the simulation for every vehicle and assemble the output datasets."""
    ctx = _build_context(cfg, master, prices, weather)
    fraud = _choose_fraud(master.vehicles, cfg)
    all_ops: list[dict] = []
    all_fuel: list[dict] = []
    all_wos: list[dict] = []
    all_tel: list[dict] = []
    all_brk: list[dict] = []
    for idx, v in enumerate(master.vehicles.itertuples(index=False)):
        ops, fuel, wos, tel, brk = _simulate_vehicle(v, idx, ctx, fraud.get(v.vehicle_id))
        all_ops += ops
        all_fuel += fuel
        all_wos += wos
        all_tel += tel
        all_brk += brk

    rng = np.random.default_rng([cfg.seed, 7])

    operations = pd.DataFrame(all_ops).sort_values(["start_ts", "vehicle_id"]).reset_index(drop=True)
    operations.insert(0, "operation_id", np.arange(1, len(operations) + 1))
    created = operations["end_ts"] + pd.to_timedelta(rng.uniform(5, 120, len(operations)), unit="m")
    operations["created_at"] = created.dt.floor("s")
    corrected = rng.random(len(operations)) < 0.02
    operations["updated_at"] = (
        created + pd.to_timedelta(np.where(corrected, rng.uniform(1, 10, len(operations)), 0), unit="D")
    ).dt.floor("s")
    for col in ("start_ts", "end_ts"):
        operations[col] = operations[col].dt.floor("s")

    fuel = pd.DataFrame(all_fuel).sort_values(["transaction_ts", "vehicle_id"]).reset_index(drop=True)
    fuel = _price_fuel(fuel, ctx, cfg)
    fuel["transaction_ts"] = fuel["transaction_ts"].dt.floor("s")
    fuel.insert(0, "transaction_id", [f"FT{n:08d}" for n in range(1, len(fuel) + 1)])

    all_wos.sort(key=lambda w: (w["opened_at"], w["vehicle_id"]))
    for n, wo in enumerate(all_wos, start=1):
        wo["work_order_id"] = f"WO-{wo['opened_at'].year}-{n:06d}"

    telemetry = _telemetry(pd.DataFrame(all_tel), cfg)
    return SimulationResult(
        operations=operations,
        fuel_transactions=fuel.drop(columns=["day_index"]),
        work_orders=all_wos,
        telemetry=telemetry,
        fraud_cases=list(fraud.values()),
        breakdowns=all_brk,
    )
