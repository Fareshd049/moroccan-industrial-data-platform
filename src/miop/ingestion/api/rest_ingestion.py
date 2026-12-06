"""Incremental REST ingestion with pagination, retries and watermarks.

Watermark semantics: the request filter is *inclusive* of the last watermark
(``effective_from=<last max>``). Re-reading the boundary records is cheap and
guarantees nothing published late on the boundary day is missed; the
resulting overlap is removed by the Silver MERGE on the business key.
"""

from __future__ import annotations

import json
import random
import time
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any, Protocol

import pandas as pd
import requests

from miop.common.config import Settings
from miop.common.logging import get_logger
from miop.ingestion.utils.bronze import BronzeWriter
from miop.ingestion.utils.models import FileOutcome, IngestionResult
from miop.ingestion.utils.state import IngestionState

log = get_logger(__name__)

RETRYABLE_STATUS = {429, 500, 502, 503, 504}


class HttpSession(Protocol):
    """Minimal interface shared by ``requests.Session`` and Starlette's TestClient."""

    def get(self, url: str, params: dict[str, Any] | None = ..., timeout: float = ...) -> Any: ...


class SourceApiError(RuntimeError):
    """Raised when the API keeps failing after all retries (or returns a non-retryable error)."""


class RestClient:
    def __init__(
        self,
        base_url: str,
        session: HttpSession | None = None,
        max_retries: int = 5,
        backoff_s: float = 0.5,
        timeout_s: float = 15.0,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self.session = session or requests.Session()
        self.max_retries = max_retries
        self.backoff_s = backoff_s
        self.timeout_s = timeout_s
        self.retries_performed = 0

    def get_json(self, path: str, params: dict[str, Any]) -> dict[str, Any]:
        url = f"{self.base_url}{path}"
        for attempt in range(self.max_retries + 1):
            try:
                resp = self.session.get(url, params=params, timeout=self.timeout_s)
                status = resp.status_code
                if status < 400:
                    return resp.json()
                if status not in RETRYABLE_STATUS:
                    raise SourceApiError(f"GET {path} -> HTTP {status}: {resp.text[:200]}")
                reason = f"HTTP {status}"
            except (requests.ConnectionError, requests.Timeout) as exc:
                reason = type(exc).__name__
            if attempt == self.max_retries:
                raise SourceApiError(f"GET {path} failed after {self.max_retries} retries ({reason})")
            # exponential back-off with full jitter
            delay = random.uniform(0, self.backoff_s * 2**attempt)
            self.retries_performed += 1
            log.warning(
                "retrying request",
                extra={"fields": {"path": path, "reason": reason, "attempt": attempt + 1, "sleep_s": round(delay, 2)}},
            )
            time.sleep(delay)
        raise AssertionError("unreachable")

    def paginate(self, path: str, params: dict[str, Any], page_size: int) -> Iterator[list[dict[str, Any]]]:
        page = 1
        while page:
            body = self.get_json(path, {**params, "page": page, "page_size": page_size})
            yield body["data"]
            page = body.get("next_page")


@dataclass(frozen=True)
class ApiDataset:
    name: str
    source_system: str
    path: str
    watermark_field: str  # field of the records that drives the incremental filter
    watermark_param: str  # query parameter receiving the last watermark
    key_fields: tuple[str, ...]
    page_size: int = 500


API_DATASETS: tuple[ApiDataset, ...] = (
    ApiDataset(
        "fuel_prices", "fuel_price_publisher", "/v1/fuel-prices", "effective_date", "effective_from", ("price_id",)
    ),
    ApiDataset(
        "weather_daily",
        "weather_provider",
        "/v1/weather/daily",
        "observation_date",
        "date_from",
        ("city", "observation_date"),
    ),
)
API_DATASETS_BY_NAME = {d.name: d for d in API_DATASETS}


def ingest_api_dataset(
    ds: ApiDataset, settings: Settings, batch_id: str, client: RestClient | None = None
) -> IngestionResult:
    client = client or RestClient(settings.external_api_url)
    state = IngestionState(settings.lake.state, ds.name)
    writer = BronzeWriter(settings.lake.bronze, ds.source_system, ds.name)
    watermark = state.get_watermark(ds.watermark_field)
    result = IngestionResult(
        dataset=ds.name, source_system=ds.source_system, batch_id=batch_id, watermark_before=watermark
    )
    params = {ds.watermark_param: watermark} if watermark else {}
    source_name = f"{ds.path}?{ds.watermark_param}={watermark or ''}"
    try:
        records: list[dict[str, Any]] = []
        for page in client.paginate(ds.path, params, ds.page_size):
            records.extend(page)
        if records:
            df = pd.DataFrame(
                {
                    "raw_payload": [json.dumps(r, ensure_ascii=False) for r in records],
                    "_record_key": ["|".join(str(r.get(k)) for k in ds.key_fields) for r in records],
                }
            )
            target, dups = writer.write(
                df,
                batch_id=batch_id,
                source_name=source_name,
                source_format="rest",
                part_name=batch_id,
                hash_columns=["raw_payload"],
            )
            new_wm = max(str(r[ds.watermark_field]) for r in records)
            state.set_watermark(ds.watermark_field, new_wm)
            state.save()  # watermark advances only after Bronze is durably written
            result.watermark_after = new_wm
            result.add(
                FileOutcome(
                    source=source_name,
                    status="ingested",
                    rows=len(df),
                    duplicates_in_batch=dups,
                    bronze_path=str(target),
                )
            )
        else:
            result.watermark_after = watermark
            result.add(FileOutcome(source=source_name, status="skipped_unchanged"))
    except Exception as exc:
        log.exception("api ingestion failed", extra={"fields": {"dataset": ds.name}})
        result.add(FileOutcome(source=source_name, status="failed", error=f"{type(exc).__name__}: {exc}"))
    if client.retries_performed:
        result.warnings.append(f"{client.retries_performed} transient failures retried")
    result.finished_at = datetime.now(UTC)
    log.info("api dataset ingested", extra={"fields": {k: v for k, v in result.to_dict().items() if k != "warnings"}})
    return result
