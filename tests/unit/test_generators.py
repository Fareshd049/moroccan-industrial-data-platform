"""Synthetic data generator: integrity, realism and reproducibility."""

from __future__ import annotations

import json
from pathlib import Path

import pandas as pd

from miop.generators.master_data import _largest_remainder
from miop.generators.reference import MOROCCO_BBOX, SITES
from miop.generators.settings import GeneratorConfig
from miop.generators.simulation import haversine_km
from miop.generators.validate import validate_sources
from miop.generators.writer import generate_all


def test_all_source_integrity_checks_pass(small_lake: Path) -> None:
    results = validate_sources(small_lake)
    failed = [r for r in results if r.status != "PASS"]
    assert not failed, failed


def test_expected_files_are_produced(small_lake: Path) -> None:
    raw = small_lake / "raw"
    assert {p.name for p in (raw / "master").iterdir()} == {
        "departments.csv",
        "locations.csv",
        "vehicles.csv",
        "drivers.csv",
    }
    assert list((raw / "fuel_card").glob("fuel_transactions_*.csv"))
    assert list((raw / "maintenance").glob("work_orders_*.json"))
    assert list((raw / "telemetry").glob("date=*/telemetry_*.jsonl.gz"))
    assert (small_lake / "sources" / "source_ops" / "operations.csv").exists()
    assert (small_lake / "sources" / "external" / "fuel_prices.csv").exists()


def test_generation_is_deterministic(small_lake: Path, tmp_path: Path) -> None:
    generate_all(GeneratorConfig.small(), tmp_path)
    for rel in (
        "raw/fuel_card/fuel_transactions_2026_01.csv",
        "sources/source_ops/operations.csv",
        "raw/master/vehicles.csv",
    ):
        assert (small_lake / rel).read_bytes() == (tmp_path / rel).read_bytes(), rel


def test_different_seed_changes_data(small_lake: Path, tmp_path: Path) -> None:
    generate_all(GeneratorConfig.small(seed=99), tmp_path)
    rel = "raw/master/vehicles.csv"
    assert (small_lake / rel).read_bytes() != (tmp_path / rel).read_bytes()


def test_clean_telemetry_inside_morocco(small_lake: Path) -> None:
    manifest = json.loads((small_lake / "sources" / "_generation_manifest.json").read_text())
    injected = manifest["injected_defects"]["telemetry"]
    expected_bad = injected.get("invalid_gps_null_island", 0) + injected.get("invalid_gps_out_of_range", 0)
    rows = []
    for p in (small_lake / "raw" / "telemetry").glob("date=*/*.jsonl.gz"):
        rows.append(pd.read_json(p, lines=True, compression="gzip"))
    tel = pd.concat(rows)
    lat = tel["position"].map(lambda p: p["lat"])
    lon = tel["position"].map(lambda p: p["lon"])
    inside = lat.between(MOROCCO_BBOX["lat_min"], MOROCCO_BBOX["lat_max"]) & lon.between(
        MOROCCO_BBOX["lon_min"], MOROCCO_BBOX["lon_max"]
    )
    assert (~inside).sum() == expected_bad


def test_fuel_amount_equals_quantity_times_price(small_lake: Path) -> None:
    fuel = pd.concat(pd.read_csv(p, dtype=str) for p in (small_lake / "raw" / "fuel_card").glob("*.csv"))
    q = pd.to_numeric(fuel["quantity_l"], errors="coerce")
    clean = fuel[q.notna() & (q > 0) & (q < 800)]
    expected = pd.to_numeric(clean["quantity_l"]) * pd.to_numeric(clean["unit_price_mad"])
    assert (abs(expected - pd.to_numeric(clean["amount_mad"])) <= 0.02).all()


def test_largest_remainder_sums_to_total() -> None:
    counts = _largest_remainder({"a": 0.26, "b": 0.22, "c": 0.52}, 101)
    assert sum(counts.values()) == 101


def test_haversine_casablanca_rabat() -> None:
    casa, rabat = SITES[0], next(s for s in SITES if s.city == "Rabat")
    assert 80 < haversine_km(casa.latitude, casa.longitude, rabat.latitude, rabat.longitude) < 95


def test_generation_is_byte_identical_across_runs(small_lake, tmp_path) -> None:
    """Same seed => same bytes (LF only, gzip mtime=0), so a regeneration is not a new delivery for ingestion."""
    import hashlib

    from miop.generators.settings import GeneratorConfig
    from miop.generators.writer import generate_all

    generate_all(GeneratorConfig.small(), tmp_path)

    def digests(root):
        return {
            p.relative_to(root).as_posix(): hashlib.sha256(p.read_bytes()).hexdigest()
            for p in sorted((root / "raw").rglob("*")) + sorted((root / "sources").rglob("*"))
            if p.is_file() and p.name != "_generation_manifest.json"
        }

    first, second = digests(small_lake), digests(tmp_path)
    assert first and first == second
    sample_csv = next((tmp_path / "raw" / "fuel_card").glob("*.csv")).read_bytes()
    assert b"\r" not in sample_csv
    gz = next((tmp_path / "raw" / "telemetry").rglob("*.gz")).read_bytes()
    assert gz[4:8] == b"\x00\x00\x00\x00"  # gzip header mtime
