"""Validate generated source files: keys, foreign keys and business invariants.

The validator reads the *files on disk* (what the ingestion layer will see) and
compares every violation count with the defects that were deliberately injected
(``_generation_manifest.json``). A check passes when the violations found are
exactly the injected ones, i.e. the clean data is consistent.
"""

from __future__ import annotations

import gzip
import json
from dataclasses import asdict, dataclass
from pathlib import Path

import pandas as pd

from miop.generators.reference import MOROCCO_BBOX


@dataclass
class CheckResult:
    check: str
    violations: int
    expected: int
    status: str


def _load(data_dir: Path) -> dict[str, pd.DataFrame]:
    raw, src = data_dir / "raw", data_dir / "sources"
    master = {
        n: pd.read_csv(raw / "master" / f"{n}.csv", dtype=str)
        for n in ("departments", "locations", "vehicles", "drivers")
    }
    fuel = pd.concat(
        [pd.read_csv(p, dtype=str, keep_default_na=False) for p in sorted((raw / "fuel_card").glob("*.csv"))],
        ignore_index=True,
    )
    wos: list[dict] = []
    for p in sorted((raw / "maintenance").glob("*.json")):
        wos += json.loads(p.read_text(encoding="utf-8"))["work_orders"]
    maint = pd.DataFrame(wos)
    tel_rows: list[dict] = []
    for p in sorted((raw / "telemetry").glob("date=*/*.jsonl.gz")):
        with gzip.open(p, "rt", encoding="utf-8") as fh:
            for line in fh:
                d = json.loads(line)
                tel_rows.append(
                    {
                        "vehicle_id": d["vehicle_id"],
                        "event_ts": d["event_ts"],
                        "lat": d["position"]["lat"],
                        "lon": d["position"]["lon"],
                    }
                )
    tel = pd.DataFrame(tel_rows)
    ops = pd.read_csv(src / "source_ops" / "operations.csv", dtype=str)
    asg = pd.read_csv(src / "source_ops" / "driver_assignments.csv", dtype=str)
    return {**master, "fuel": fuel, "maintenance": maint, "telemetry": tel, "operations": ops, "assignments": asg}


def _fk(child: pd.Series, parent: pd.Series) -> int:
    child = child.dropna()
    child = child[child != ""]
    return int((~child.isin(set(parent))).sum())


def _overlaps(df: pd.DataFrame, key: str) -> int:
    d = df.copy()
    d["s"] = pd.to_datetime(d["start_date"])
    d["e"] = pd.to_datetime(d["end_date"]).fillna(pd.Timestamp("2100-01-01"))
    d = d.sort_values([key, "s"])
    prev_end = d.groupby(key)["e"].shift()
    return int((d["s"] <= prev_end).sum())


def validate_sources(data_dir: Path) -> list[CheckResult]:
    manifest = json.loads((data_dir / "sources" / "_generation_manifest.json").read_text(encoding="utf-8"))
    inj = manifest.get("injected_defects", {})
    fi, mi, ti = inj.get("fuel_transactions", {}), inj.get("maintenance", {}), inj.get("telemetry", {})
    d = _load(data_dir)
    veh, drv, loc, dep = d["vehicles"], d["drivers"], d["locations"], d["departments"]
    fuel, maint, tel, ops, asg = d["fuel"], d["maintenance"], d["telemetry"], d["operations"], d["assignments"]

    results: list[CheckResult] = []

    def add(name: str, violations: int, expected: int = 0) -> None:
        results.append(CheckResult(name, violations, expected, "PASS" if violations == expected else "FAIL"))

    # primary keys
    add("pk vehicles.vehicle_id unique", int(veh["vehicle_id"].duplicated().sum()))
    add("pk drivers.driver_id unique", int(drv["driver_id"].duplicated().sum()))
    add("pk locations.location_id unique", int(loc["location_id"].duplicated().sum()))
    add("pk operations.operation_id unique", int(ops["operation_id"].duplicated().sum()))
    add("pk maintenance.work_order_id unique", int(maint["work_order_id"].duplicated().sum()))
    add(
        "fuel duplicated transaction_id (injected re-exports)",
        int(fuel["transaction_id"].duplicated().sum()),
        fi.get("duplicate_transaction", 0),
    )

    # foreign keys - master data
    add("fk vehicles.department_id -> departments", _fk(veh["department_id"], dep["department_id"]))
    add("fk vehicles.home_location_id -> locations", _fk(veh["home_location_id"], loc["location_id"]))
    add("fk drivers.department_id -> departments", _fk(drv["department_id"], dep["department_id"]))
    add("fk assignments.vehicle_id -> vehicles", _fk(asg["vehicle_id"], veh["vehicle_id"]))
    add("fk assignments.driver_id -> drivers", _fk(asg["driver_id"], drv["driver_id"]))
    # foreign keys - transactional data
    add("fk operations.vehicle_id -> vehicles", _fk(ops["vehicle_id"], veh["vehicle_id"]))
    add("fk operations.driver_id -> drivers", _fk(ops["driver_id"], drv["driver_id"]))
    add(
        "fk operations.origin/destination -> locations",
        _fk(ops["origin_location_id"], loc["location_id"]) + _fk(ops["destination_location_id"], loc["location_id"]),
    )
    add(
        "fk fuel.vehicle_id -> vehicles (injected unknown ids)",
        _fk(fuel["vehicle_id"], veh["vehicle_id"]),
        fi.get("unknown_vehicle_id", 0),
    )
    add("fuel missing vehicle_id (injected)", int((fuel["vehicle_id"] == "").sum()), fi.get("missing_vehicle_id", 0))
    add("fk fuel.driver_id -> drivers", _fk(fuel["driver_id"], drv["driver_id"]))
    add("fk fuel.station_id -> locations", _fk(fuel["station_id"], loc["location_id"]))
    add(
        "fk maintenance.vehicle_id -> vehicles (injected unknown ids)",
        _fk(maint["vehicle_id"], veh["vehicle_id"]),
        mi.get("unknown_vehicle_id", 0),
    )
    add("fk maintenance.workshop_location_id -> locations", _fk(maint["workshop_location_id"], loc["location_id"]))
    # a work order's total must equal its stated labour (hours x rate) + parts lines (same 1 MAD tolerance as Silver);
    # rows carrying the injected negative-labour defect are excluded (Silver rejects them for that reason first)
    parts_total = maint["parts"].map(lambda ps: sum(p["quantity"] * p["unit_cost_mad"] for p in ps or []))
    expected_total = maint["labor_hours"] * maint["labor_rate_mad"] + parts_total
    priced = maint["labor_hours"] >= 0
    add(
        "maintenance total_cost == labor + parts (+-1 MAD)",
        int(((expected_total - maint["total_cost_mad"]).abs() > 1.0)[priced].sum()),
    )
    add("fk telemetry.vehicle_id -> vehicles", _fk(tel["vehicle_id"], veh["vehicle_id"]))
    add("telemetry missing vehicle_id (injected)", int(tel["vehicle_id"].isna().sum()), ti.get("missing_vehicle_id", 0))

    # business invariants
    add("no driver holds two vehicles at the same time", _overlaps(asg, "driver_id"))
    add("no vehicle has two primary drivers at the same time", _overlaps(asg, "vehicle_id"))
    qty = pd.to_numeric(fuel["quantity_l"].str.replace(",", ".", regex=False), errors="coerce")
    add("fuel negative quantities (injected)", int((qty < 0).sum()), fi.get("negative_quantity", 0))
    tank = fuel["vehicle_id"].map(veh.set_index("vehicle_id")["tank_capacity_l"].astype(float))
    add("fuel quantity > tank capacity (injected)", int((qty > tank * 1.05).sum()), fi.get("quantity_exceeds_tank", 0))
    ts = pd.to_datetime(fuel["transaction_datetime"], format="%Y-%m-%d %H:%M:%S", errors="coerce")
    add("fuel unparseable timestamps (injected)", int(ts.isna().sum()), fi.get("invalid_timestamp", 0))
    bad_gps = ~(
        tel["lat"].between(MOROCCO_BBOX["lat_min"], MOROCCO_BBOX["lat_max"])
        & tel["lon"].between(MOROCCO_BBOX["lon_min"], MOROCCO_BBOX["lon_max"])
    )
    add(
        "telemetry GPS outside Morocco (injected)",
        int(bad_gps.sum()),
        ti.get("invalid_gps_null_island", 0) + ti.get("invalid_gps_out_of_range", 0),
    )
    tel_dupes = int(tel.duplicated(subset=["vehicle_id", "event_ts", "lat", "lon"]).sum())
    add("telemetry duplicate pings (injected)", tel_dupes, ti.get("duplicate_ping", 0))

    # fuel must never be bought while the vehicle is in the workshop (clean rows only)
    clean = fuel[(fuel["vehicle_id"].isin(set(veh["vehicle_id"]))) & ts.notna()].assign(ts=ts)
    m = maint[maint["vehicle_id"].isin(set(veh["vehicle_id"]))].copy()
    m["o"] = pd.to_datetime(m["opened_at"])
    m["c"] = pd.to_datetime(m["closed_at"]).fillna(pd.Timestamp("2100-01-01"))
    m = m[m["c"] > m["o"]]
    j = clean[["vehicle_id", "ts"]].merge(m[["vehicle_id", "o", "c"]], on="vehicle_id")
    add("no refuelling during workshop downtime", int(((j["ts"] > j["o"]) & (j["ts"] < j["c"])).sum()))

    # fuel driver should be the assigned driver (1% planned substitutes are allowed)
    a = asg.assign(
        s=pd.to_datetime(asg["start_date"]), e=pd.to_datetime(asg["end_date"]).fillna(pd.Timestamp("2100-01-01"))
    )
    jj = clean[["transaction_id", "vehicle_id", "driver_id", "ts"]].merge(
        a[["vehicle_id", "driver_id", "s", "e"]], on="vehicle_id", suffixes=("", "_asg")
    )
    jj = jj[(jj["ts"].dt.normalize() >= jj["s"]) & (jj["ts"].dt.normalize() <= jj["e"])]
    mismatch_rate = float((jj["driver_id"] != jj["driver_id_asg"]).mean())
    results.append(
        CheckResult(
            "fuel driver == assigned driver (rate of substitutes)",
            round(mismatch_rate * 100, 2),
            0,
            "PASS" if mismatch_rate < 0.03 else "FAIL",
        )
    )
    return results


def summarise(data_dir: Path) -> dict[str, object]:
    manifest = json.loads((data_dir / "sources" / "_generation_manifest.json").read_text(encoding="utf-8"))
    results = validate_sources(data_dir)
    report = {
        "row_counts": manifest["row_counts"],
        "checks": [asdict(r) for r in results],
        "passed": all(r.status == "PASS" for r in results),
    }
    (data_dir / "sources" / "_source_validation.json").write_text(json.dumps(report, indent=2), encoding="utf-8")
    return report
