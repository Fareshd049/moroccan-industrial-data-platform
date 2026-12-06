"""Run ingestion jobs for one or more source kinds and persist a run log."""

from __future__ import annotations

import json
from collections.abc import Iterable
from datetime import UTC, datetime

from miop.common.config import Settings, get_settings
from miop.common.logging import get_logger
from miop.ingestion.utils.bronze import new_batch_id
from miop.ingestion.utils.models import IngestionResult
from miop.ingestion.utils.state import atomic_write_text

log = get_logger(__name__)
SOURCE_KINDS = ("files", "api", "db")


class IngestionFailedError(RuntimeError):
    """At least one dataset failed: the orchestrator should retry the task."""


def run_ingestion(
    kinds: Iterable[str] = SOURCE_KINDS,
    datasets: Iterable[str] | None = None,
    settings: Settings | None = None,
    raise_on_failure: bool = True,
) -> list[IngestionResult]:
    settings = settings or get_settings()
    wanted = set(datasets) if datasets else None
    results: list[IngestionResult] = []

    if "files" in kinds:
        from miop.ingestion.files.datasets import FILE_DATASETS
        from miop.ingestion.files.file_ingestion import ingest_file_dataset

        for ds in FILE_DATASETS:
            if wanted is None or ds.name in wanted:
                results.append(ingest_file_dataset(ds, settings, new_batch_id(ds.name)))
    if "api" in kinds:
        from miop.ingestion.api.rest_ingestion import API_DATASETS, ingest_api_dataset

        for ds in API_DATASETS:
            if wanted is None or ds.name in wanted:
                results.append(ingest_api_dataset(ds, settings, new_batch_id(ds.name)))
    if "db" in kinds:
        from miop.ingestion.database.postgres_ingestion import DB_DATASETS, ingest_table

        for ds in DB_DATASETS:
            if wanted is None or ds.name in wanted:
                results.append(ingest_table(ds, settings, new_batch_id(ds.name)))

    run_log = {
        "run_at": datetime.now(UTC).isoformat(),
        "kinds": list(kinds),
        "results": [r.to_dict() for r in results],
    }
    atomic_write_text(
        settings.lake.state / "runs" / f"ingestion_{datetime.now(UTC):%Y%m%dT%H%M%S%f}.json",
        json.dumps(run_log, indent=1, default=str),
    )
    failed = [r for r in results if r.status in {"failed", "partial"}]
    if failed and raise_on_failure:
        raise IngestionFailedError("ingestion failed for: " + ", ".join(f"{r.dataset}({r.status})" for r in failed))
    return results
