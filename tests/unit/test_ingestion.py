"""Ingestion layer: Bronze metadata, idempotency, schema contracts, REST retries."""

from __future__ import annotations

import dataclasses
import json
import shutil
from pathlib import Path
from typing import Any

import pandas as pd
import pyarrow.parquet as pq
import pytest
from fastapi.testclient import TestClient

from miop.common.config import LakePaths, get_settings
from miop.ingestion.api.rest_ingestion import API_DATASETS_BY_NAME, RestClient, SourceApiError, ingest_api_dataset
from miop.ingestion.files.datasets import FILE_DATASETS_BY_NAME
from miop.ingestion.files.file_ingestion import ingest_file_dataset
from miop.ingestion.utils.bronze import META_COLUMNS, BronzeWriter, record_hashes
from miop.ingestion.utils.state import IngestionState


@pytest.fixture()
def lake(small_lake: Path, tmp_path: Path):
    """An isolated copy of the small lake + settings pointing at it."""
    root = tmp_path / "lake"
    shutil.copytree(small_lake / "raw", root / "raw")
    shutil.copytree(small_lake / "sources", root / "sources")
    return dataclasses.replace(get_settings(), lake=LakePaths(root=root))


def _bronze(settings, system: str, dataset: str) -> pd.DataFrame:
    files = sorted((settings.lake.bronze / system / dataset).glob("ingestion_date=*/*.parquet"))
    return pd.concat(pq.read_table(f).to_pandas() for f in files)


def test_csv_ingestion_adds_metadata_and_preserves_raw_text(lake) -> None:
    res = ingest_file_dataset(FILE_DATASETS_BY_NAME["fuel_transactions"], lake, "b1")
    assert res.status == "success"
    df = _bronze(lake, "fuel_card_provider", "fuel_transactions")
    assert set(META_COLUMNS) <= set(df.columns)
    assert len(df) == res.rows_ingested
    # raw values are kept as text, including recoverable formatting issues
    assert df["quantity_l"].map(type).eq(str).all()
    assert df["_record_hash"].str.len().eq(64).all()
    manifest = json.loads((lake.lake.sources / "_generation_manifest.json").read_text())
    assert res.duplicates_in_batch == manifest["injected_defects"]["fuel_transactions"]["duplicate_transaction"]


def test_file_ingestion_is_idempotent(lake) -> None:
    ds = FILE_DATASETS_BY_NAME["maintenance_work_orders"]
    first = ingest_file_dataset(ds, lake, "b1")
    second = ingest_file_dataset(ds, lake, "b2")
    assert first.rows_ingested > 0
    assert second.rows_ingested == 0 and second.status == "no_new_data"
    assert len(_bronze(lake, "cmms", ds.name)) == first.rows_ingested


def test_changed_file_is_reingested(lake) -> None:
    ds = FILE_DATASETS_BY_NAME["vehicles"]
    ingest_file_dataset(ds, lake, "b1")
    path = lake.lake.raw / "master" / "vehicles.csv"
    df = pd.read_csv(path, dtype=str, keep_default_na=False)
    df.loc[0, "status"] = "retired"
    df.to_csv(path, index=False)
    again = ingest_file_dataset(ds, lake, "b2")
    assert again.rows_ingested == len(df)
    # both snapshots are kept in Bronze (history); Silver selects the latest
    assert _bronze(lake, "erp", "vehicles")["_batch_id"].nunique() == 2


def test_schema_contract_violation_fails_only_that_file(lake) -> None:
    ds = FILE_DATASETS_BY_NAME["fuel_transactions"]
    bad = sorted((lake.lake.raw / "fuel_card").glob("*.csv"))[0]
    pd.read_csv(bad, dtype=str).drop(columns=["quantity_l"]).to_csv(bad, index=False)
    res = ingest_file_dataset(ds, lake, "b1")
    assert res.status == "partial"
    assert len(res.failed) == 1 and "missing columns" in res.failed[0].error
    # the failed file is not marked processed -> retried next run
    state = IngestionState(lake.lake.state, ds.name)
    assert state.processed_count == len(res.files) - 1


def test_jsonl_ingestion_keeps_exact_payload(lake) -> None:
    ds = FILE_DATASETS_BY_NAME["telemetry_pings"]
    ingest_file_dataset(ds, lake, "b1")
    df = _bronze(lake, "telematics", ds.name)
    sample = json.loads(df["raw_payload"].iloc[0])
    assert {"device_id", "vehicle_id", "event_ts", "position", "engine"} <= set(sample)
    assert df["_source_partition"].str.match(r"\d{4}-\d{2}-\d{2}").all()


def test_record_hash_is_order_sensitive_and_stable() -> None:
    a = pd.DataFrame({"x": ["1", "2"], "y": ["a", "b"]})
    assert record_hashes(a).tolist() == record_hashes(a.copy()).tolist()
    assert record_hashes(a).iloc[0] != record_hashes(a).iloc[1]


def test_bronze_rewrite_same_part_is_idempotent(tmp_path: Path) -> None:
    w = BronzeWriter(tmp_path, "sys", "ds")
    df = pd.DataFrame({"a": ["1", "1", "2"]})
    _, dups = w.write(df, batch_id="b1", source_name="s", source_format="csv", part_name="p1")
    w.write(df, batch_id="b2", source_name="s", source_format="csv", part_name="p1")
    files = list(tmp_path.rglob("*.parquet"))
    assert dups == 1 and len(files) == 1


# --- REST -------------------------------------------------------------------


class FlakySession:
    """Fails the first ``n_failures`` calls with HTTP 503, then delegates."""

    def __init__(self, inner: Any, n_failures: int) -> None:
        self.inner, self.remaining = inner, n_failures

    def get(self, url: str, params: dict | None = None, timeout: float = 0) -> Any:
        if self.remaining > 0:
            self.remaining -= 1

            class R:
                status_code, text = 503, "unavailable"

            return R()
        return self.inner.get(url, params=params)


@pytest.fixture()
def api_client(lake, monkeypatch):
    monkeypatch.setenv("MIOP_DATA_DIR", str(lake.lake.root))
    get_settings.cache_clear()
    from miop.source_api import app as app_module

    app_module._frames.cache_clear()
    yield TestClient(app_module.app)
    get_settings.cache_clear()
    app_module._frames.cache_clear()


def test_rest_ingestion_paginates_retries_and_sets_watermark(lake, api_client) -> None:
    ds = API_DATASETS_BY_NAME["weather_daily"]
    client = RestClient("http://testserver", session=FlakySession(api_client, 2), backoff_s=0.0)
    res = ingest_api_dataset(ds, lake, "b1", client=client)
    expected = len(pd.read_csv(lake.lake.sources / "external" / "weather_daily.csv"))
    assert res.status == "success" and res.rows_ingested == expected
    assert client.retries_performed == 2
    assert res.watermark_after == "2026-02-28"
    # incremental run only re-reads the boundary day (inclusive watermark)
    res2 = ingest_api_dataset(ds, lake, "b2", client=RestClient("http://testserver", session=api_client))
    assert res2.rows_ingested == 14


def test_rest_client_gives_up_after_max_retries(api_client) -> None:
    client = RestClient("http://testserver", session=FlakySession(api_client, 10), max_retries=2, backoff_s=0.0)
    with pytest.raises(SourceApiError):
        client.get_json("/v1/fuel-prices", {})


def test_source_api_validation_errors(api_client) -> None:
    assert api_client.get("/v1/fuel-prices", params={"fuel_type": "kerosene"}).status_code == 422
    r = api_client.get("/v1/weather/daily", params={"date_from": "2026-02-10", "date_to": "2026-02-01"})
    assert r.status_code == 422
