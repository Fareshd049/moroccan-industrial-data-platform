"""End-to-end Spark pipeline on the small synthetic dataset: Bronze -> Silver -> Gold -> quality.

Marked ``spark``: needs Java 17 + PySpark (Airflow image or the CI ``spark`` job). No database is used:
the operational-DB Bronze tables are written from the seed CSVs in the same shape as
``row_to_json`` extraction produces.
"""

from __future__ import annotations

import dataclasses
import shutil
from pathlib import Path

import pandas as pd
import pytest
from fastapi.testclient import TestClient

pytestmark = pytest.mark.spark
pyspark = pytest.importorskip("pyspark")

from miop.common.config import LakePaths, get_settings  # noqa: E402
from miop.ingestion.api.rest_ingestion import API_DATASETS, RestClient, ingest_api_dataset  # noqa: E402
from miop.ingestion.database.postgres_ingestion import DB_DATASETS, SOURCE_SYSTEM  # noqa: E402
from miop.ingestion.files.datasets import FILE_DATASETS  # noqa: E402
from miop.ingestion.files.file_ingestion import ingest_file_dataset  # noqa: E402
from miop.ingestion.utils.bronze import BronzeWriter  # noqa: E402


def _bronze_from_seed_csv(settings) -> None:
    for ds in DB_DATASETS:
        df = pd.read_csv(settings.lake.sources / "source_ops" / f"{ds.name}.csv")
        payload = df.to_json(orient="records", lines=True).splitlines()
        out = pd.DataFrame({"raw_payload": payload, "_record_key": df[ds.primary_key].astype(str)})
        BronzeWriter(settings.lake.bronze, SOURCE_SYSTEM, ds.name).write(
            out,
            batch_id="test",
            source_name=ds.table,
            source_format="postgres",
            part_name="test-part0000",
            hash_columns=["raw_payload"],
        )


@pytest.fixture(scope="module")
def pipeline(small_lake: Path, tmp_path_factory: pytest.TempPathFactory):
    root = tmp_path_factory.mktemp("spark_lake")
    shutil.copytree(small_lake / "raw", root / "raw")
    shutil.copytree(small_lake / "sources", root / "sources")
    mp = pytest.MonkeyPatch()
    mp.setenv("MIOP_DATA_DIR", str(root))
    mp.setenv("PII_HASH_SALT", "test-salt")
    get_settings.cache_clear()
    settings = dataclasses.replace(get_settings(), lake=LakePaths(root=root), reports_dir=root / "reports")

    for ds in FILE_DATASETS:
        ingest_file_dataset(ds, settings, "test")
    from miop.source_api import app as source_api

    source_api._frames.cache_clear()
    client = RestClient("http://testserver", session=TestClient(source_api.app), backoff_s=0.0)
    for ds in API_DATASETS:
        ingest_api_dataset(ds, settings, "test", client=client)
    _bronze_from_seed_csv(settings)

    from miop.processing.gold.job import run_gold
    from miop.processing.silver.job import run_silver
    from miop.processing.spark_session import get_spark
    from miop.quality.report import run_quality

    spark = get_spark("miop-test")
    silver = run_silver(spark, settings)
    gold = run_gold(spark, settings)
    report = run_quality(spark, settings, run_id="test", enforce=False)
    yield {"spark": spark, "settings": settings, "silver": silver, "gold": gold, "report": report}
    mp.undo()
    get_settings.cache_clear()


def test_silver_quarantines_every_injected_fuel_defect(pipeline) -> None:
    import json

    manifest = json.loads((pipeline["settings"].lake.sources / "_generation_manifest.json").read_text())
    defects = manifest["injected_defects"]["fuel_transactions"]
    # recoverable defects (decimal comma, product label) and odometer typos must be KEPT, not rejected
    blocking = {
        "missing_vehicle_id",
        "negative_quantity",
        "invalid_timestamp",
        "unknown_vehicle_id",
        "quantity_exceeds_tank",
        "duplicate_transaction",
    }
    fuel = pipeline["silver"]["fuel_transactions"]
    assert fuel["rejected_rows"] == sum(defects[k] for k in blocking), fuel["reject_reasons"]
    assert fuel["valid_rows"] > 0


def test_gold_tables_are_populated_and_keys_unique(pipeline) -> None:
    from miop.processing.lake import read_table

    spark, settings = pipeline["spark"], pipeline["settings"]
    assert all(n > 0 for n in pipeline["gold"].values()), pipeline["gold"]
    fact = read_table(spark, "gold", "fact_fuel_transactions", settings)
    assert fact.count() == fact.select("transaction_id").distinct().count()
    assert fact.filter("quantity_l <= 0").count() == 0


def test_pii_is_not_present_in_silver_drivers(pipeline) -> None:
    from miop.processing.lake import read_table

    cols = set(read_table(pipeline["spark"], "silver", "drivers", pipeline["settings"]).columns)
    assert "cin" not in cols and "phone" not in cols and "birth_date" not in cols


def test_quality_report_has_no_blocking_failures(pipeline) -> None:
    report = pipeline["report"]
    blocking = [c["check_name"] for c in report["checks"] if c["status"] == "fail" and c["severity"] == "error"]
    assert blocking == [], blocking


def test_bronze_retention_and_vacuum_leave_silver_unchanged(pipeline) -> None:
    """A stale, superseded delivery is ignored by Silver; pruning it and vacuuming change nothing.

    Runs last in this module: it rewrites Silver (same content) and adds/removes Bronze parts.
    """
    from datetime import UTC, datetime, timedelta

    import pyarrow.parquet as pq

    from miop.maintenance.retention import run_bronze_retention
    from miop.maintenance.vacuum import run_vacuum
    from miop.processing.lake import read_table
    from miop.processing.silver.job import run_silver

    spark, settings = pipeline["spark"], pipeline["settings"]

    def business(name: str):
        df = read_table(spark, "silver", name, settings)
        return df.select([c for c in df.columns if not c.startswith("_")])

    before = business("fuel_transactions").cache()
    counts = {k: (v["valid_rows"], v["rejected_rows"]) for k, v in pipeline["silver"].items()}

    # an older delivery of an existing fuel file, with different (wrong) quantities
    root = settings.lake.bronze / "fuel_card_provider" / "fuel_transactions"
    current = pq.read_table(next(root.glob("ingestion_date=*/*.parquet"))).to_pandas()
    stale = current.drop(columns=[c for c in current.columns if c.startswith("_")]).astype(str)
    stale.iloc[:, -1] = "999999"
    stale_path, _ = BronzeWriter(settings.lake.bronze, "fuel_card_provider", "fuel_transactions").write(
        stale,
        batch_id="stale",
        source_name=current["_source_name"].iloc[0],
        source_format="csv",
        part_name="stale-delivery",
        ingested_at=datetime.now(UTC) - timedelta(days=90),
    )

    def assert_silver_unchanged() -> None:
        rerun = run_silver(spark, settings)
        assert {k: (v["valid_rows"], v["rejected_rows"]) for k, v in rerun.items()} == counts
        after = business("fuel_transactions")
        assert before.exceptAll(after).count() == 0 and after.exceptAll(before).count() == 0

    assert_silver_unchanged()  # newest delivery wins

    results = run_bronze_retention(settings, now=datetime.now(UTC))
    assert not stale_path.exists()
    assert sum(r.deleted_parts for r in results) == 1  # only the stale part
    assert_silver_unchanged()  # pruning is invisible to Silver

    vacuumed = run_vacuum(spark, settings, dry_run=True)
    assert vacuumed and all(v.files_listed is not None for v in vacuumed)
