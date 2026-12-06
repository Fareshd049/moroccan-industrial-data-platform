"""Write generated datasets in the formats of their (simulated) source systems."""

from __future__ import annotations

import gzip
import io
import json
import math
import shutil
from collections import Counter
from collections.abc import Iterable
from datetime import datetime
from pathlib import Path

import numpy as np
import pandas as pd

from miop.common.logging import get_logger
from miop.generators import defects
from miop.generators.external import build_fuel_prices, build_weather
from miop.generators.master_data import build_master_data
from miop.generators.settings import GeneratorConfig
from miop.generators.simulation import simulate

log = get_logger(__name__)

PRODUCT_LABEL = {"diesel": "Gasoil 50ppm", "gasoline": "Super Sans Plomb"}


def _fmt_ts(ts: pd.Series) -> pd.Series:
    return ts.dt.strftime("%Y-%m-%d %H:%M:%S")


def _fuel_export(fuel: pd.DataFrame, vehicles: pd.DataFrame) -> pd.DataFrame:
    """Shape fuel transactions like a fuel-card provider CSV export (all strings)."""
    card = {vid: f"****-****-****-{1000 + i:04d}" for i, vid in enumerate(vehicles["vehicle_id"])}
    out = pd.DataFrame(
        {
            "transaction_id": fuel["transaction_id"],
            "transaction_datetime": _fmt_ts(fuel["transaction_ts"]),
            "card_number": fuel["vehicle_id"].map(card),
            "vehicle_id": fuel["vehicle_id"],
            "driver_id": fuel["driver_id"],
            "station_id": fuel["station_id"],
            "product": fuel["fuel_type"].map(PRODUCT_LABEL),
            "quantity_l": fuel["quantity_l"].map(lambda x: f"{x:.2f}"),
            "unit_price_mad": fuel["unit_price_mad"].map(lambda x: f"{x:.2f}"),
            "amount_mad": fuel["amount_mad"].map(lambda x: f"{x:.2f}"),
            "odometer_km": fuel["odometer_km"].map(lambda x: "" if pd.isna(x) else f"{x:.1f}"),
            "engine_hours": fuel["engine_hours"].map(lambda x: f"{x:.1f}"),
            "payment_method": fuel["payment_method"],
            "currency": "MAD",
        }
    )
    return out


def _telemetry_line(row: tuple) -> str:
    (device_id, vehicle_id, event_ts, lat, lon, heading, speed, rpm, temp, eh, fuel_pct, odo, ignition) = row
    doc = {
        "device_id": device_id,
        "vehicle_id": vehicle_id,
        "event_ts": event_ts.strftime("%Y-%m-%dT%H:%M:%SZ"),
        "position": {"lat": lat, "lon": lon, "heading": heading},
        "speed_kmh": speed,
        "engine": {"rpm": int(rpm), "temp_c": temp, "hours": eh},
        "fuel_level_pct": fuel_pct,
        "odometer_km": None if math.isnan(odo) else odo,  # NaN -> null (equipment has no odometer)
        "ignition": bool(ignition),
    }
    return json.dumps(doc, separators=(",", ":"))


def _jsonable_wo(wo: dict[str, object], window_end: datetime) -> dict[str, object]:
    out = dict(wo)
    closed = out["closed_at"]
    if isinstance(closed, datetime) and closed > window_end and out["opened_at"] <= window_end:
        out["closed_at"] = None
        out["status"] = "in_progress"
    else:
        out["status"] = "closed"
    for key in ("opened_at", "closed_at"):
        if isinstance(out[key], datetime):
            out[key] = out[key].strftime("%Y-%m-%dT%H:%M:%S")
    return out


def _reset_dir(path: Path) -> None:
    if path.exists():
        shutil.rmtree(path)
    path.mkdir(parents=True, exist_ok=True)


# --- byte-deterministic output --------------------------------------------------------
# Same seed => same *bytes* on every platform, so checksum-based incremental ingestion
# sees a regeneration as "no new data". Text is always written with LF (Windows would
# otherwise translate to CRLF) and gzip headers carry mtime=0 instead of the write time.


LF = "\n"


def _write_csv(df: pd.DataFrame, path: Path) -> None:
    df.to_csv(path, index=False, lineterminator=LF)


def _write_text(path: Path, text: str) -> None:
    path.write_text(text, encoding="utf-8", newline=LF)


def _write_jsonl_gz(path: Path, lines: Iterable[str]) -> None:
    with (
        open(path, "wb") as raw_fh,
        gzip.GzipFile(filename=path.name, mode="wb", fileobj=raw_fh, mtime=0) as gz,
        io.TextIOWrapper(gz, encoding="utf-8", newline=LF) as fh,
    ):
        for line in lines:
            fh.write(line + LF)


def generate_all(cfg: GeneratorConfig, data_dir: Path) -> dict[str, object]:
    """Generate every source dataset under ``data_dir`` and return the manifest."""
    started = datetime.now()
    raw, sources = data_dir / "raw", data_dir / "sources"
    for sub in ("master", "fuel_card", "maintenance", "telemetry"):
        _reset_dir(raw / sub)
    for sub in ("source_ops", "external"):
        _reset_dir(sources / sub)

    log.info("building master data", extra={"fields": {"n_vehicles": cfg.n_vehicles}})
    master = build_master_data(cfg)
    prices = build_fuel_prices(cfg)
    weather = build_weather(cfg)

    log.info("simulating fleet activity", extra={"fields": {"days": cfg.n_days}})
    sim = simulate(cfg, master, prices, weather)
    rng = np.random.default_rng([cfg.seed, 99])
    injected: dict[str, Counter] = {}

    # --- master data (ERP / HR exports) -----------------------------------
    _write_csv(master.departments, raw / "master" / "departments.csv")
    _write_csv(master.locations, raw / "master" / "locations.csv")
    _write_csv(master.vehicles, raw / "master" / "vehicles.csv")
    _write_csv(master.drivers, raw / "master" / "drivers.csv")

    # --- fuel card CSV, one file per month ---------------------------------
    fuel_export = _fuel_export(sim.fuel_transactions, master.vehicles)
    month_key = sim.fuel_transactions["transaction_ts"].dt.strftime("%Y_%m")
    fuel_export["_month"] = month_key
    if cfg.inject_defects:
        fuel_export, injected["fuel_transactions"] = defects.inject_fuel_defects(fuel_export, rng)
    for month, part in fuel_export.groupby("_month", sort=True):
        _write_csv(part.drop(columns="_month"), raw / "fuel_card" / f"fuel_transactions_{month}.csv")

    # --- maintenance JSON (CMMS export), one file per month ------------------
    work_orders = sim.work_orders
    if cfg.inject_defects:
        work_orders, injected["maintenance"] = defects.inject_maintenance_defects(work_orders, rng)
    window_end = datetime.combine(cfg.end_date, datetime.max.time())
    by_month: dict[str, list[dict[str, object]]] = {}
    for wo in work_orders:
        anchor = min(wo["opened_at"], wo["closed_at"]) if wo["closed_at"] else wo["opened_at"]
        by_month.setdefault(anchor.strftime("%Y_%m"), []).append(_jsonable_wo(wo, window_end))
    for month, items in sorted(by_month.items()):
        _write_text(
            raw / "maintenance" / f"work_orders_{month}.json",
            json.dumps(
                {"export_system": "CMMS", "export_month": month, "work_orders": items}, indent=1, ensure_ascii=False
            ),
        )

    # --- telemetry JSON lines, one gzip file per UTC day ---------------------
    telemetry = sim.telemetry
    if cfg.inject_defects:
        telemetry, injected["telemetry"] = defects.inject_telemetry_defects(telemetry, rng)
    tel_day = telemetry["event_ts"].dt.strftime("%Y-%m-%d")
    for day, part in telemetry.groupby(tel_day, sort=True):
        folder = raw / "telemetry" / f"date={day}"
        folder.mkdir(parents=True, exist_ok=True)
        _write_jsonl_gz(
            folder / f"telemetry_{day.replace('-', '')}.jsonl.gz",
            (_telemetry_line(row) for row in part.itertuples(index=False, name=None)),
        )

    # --- operational DB seed (driver assignments + operations) --------------
    operations = sim.operations
    if cfg.inject_defects:
        operations, injected["operations"] = defects.inject_operations_defects(operations, rng)
    _write_csv(operations, sources / "source_ops" / "operations.csv")
    _write_csv(master.assignments, sources / "source_ops" / "driver_assignments.csv")

    # --- external API backing data -------------------------------------------
    _write_csv(prices, sources / "external" / "fuel_prices.csv")
    _write_csv(weather, sources / "external" / "weather_daily.csv")

    manifest: dict[str, object] = {
        "generated_at": started.isoformat(timespec="seconds"),
        "duration_s": round((datetime.now() - started).total_seconds(), 1),
        "config": {k: str(v) for k, v in cfg.__dict__.items()},
        "row_counts": {
            "departments": len(master.departments),
            "locations": len(master.locations),
            "vehicles": len(master.vehicles),
            "drivers": len(master.drivers),
            "driver_assignments": len(master.assignments),
            "operations": len(operations),
            "fuel_transactions_clean": len(sim.fuel_transactions),
            "fuel_transactions_raw": len(fuel_export),
            "maintenance_work_orders": len(work_orders),
            "telemetry_pings_raw": len(telemetry),
            "fuel_prices": len(prices),
            "weather_daily": len(weather),
        },
        "injected_defects": {k: dict(v) for k, v in injected.items()},
        "ground_truth": {"fuel_fraud_cases": sim.fraud_cases, "breakdowns": sim.breakdowns},
    }
    _write_text(sources / "_generation_manifest.json", json.dumps(manifest, indent=2))
    log.info("generation complete", extra={"fields": manifest["row_counts"]})
    return manifest
