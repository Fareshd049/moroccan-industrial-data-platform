"""Incremental, idempotent ingestion of landing-zone files into Bronze."""

from __future__ import annotations

import gzip
import json
from datetime import UTC, datetime
from pathlib import Path

import pandas as pd

from miop.common.config import Settings
from miop.common.logging import get_logger
from miop.ingestion.files.datasets import FileDataset
from miop.ingestion.utils.bronze import BronzeWriter
from miop.ingestion.utils.models import FileOutcome, IngestionResult
from miop.ingestion.utils.state import IngestionState, file_sha256

log = get_logger(__name__)


class SchemaContractError(ValueError):
    """A source file does not honour its schema contract."""


def read_source_file(ds: FileDataset, path: Path) -> tuple[pd.DataFrame, list[str]]:
    """Read one file into a raw DataFrame (no type conversion). Returns (df, warnings)."""
    warnings: list[str] = []
    if ds.fmt == "csv":
        # dtype=str + keep_default_na=False preserves the exact source text ("" stays "")
        df = pd.read_csv(path, dtype=str, keep_default_na=False, encoding="utf-8")
        missing = [c for c in ds.expected_columns if c not in df.columns]
        if missing:
            raise SchemaContractError(f"{path.name}: missing columns {missing}")
        extra = [c for c in df.columns if c not in ds.expected_columns]
        if extra:
            warnings.append(f"{path.name}: unexpected columns kept {extra}")
        return df, warnings

    if ds.fmt == "json_document":
        doc = json.loads(path.read_text(encoding="utf-8"))
        if not isinstance(doc, dict) or not isinstance(doc.get(ds.record_path), list):
            raise SchemaContractError(f"{path.name}: expected an object with a '{ds.record_path}' array")
        records = doc[ds.record_path]
        return pd.DataFrame(
            {
                "raw_payload": [json.dumps(r, ensure_ascii=False) for r in records],
                "_record_key": [str(r.get(ds.key_field)) if isinstance(r, dict) else None for r in records],
            }
        ), warnings

    if ds.fmt == "jsonl_gz":
        with gzip.open(path, "rt", encoding="utf-8") as fh:
            lines = [line.rstrip("\n") for line in fh if line.strip()]
        partition = next((p.split("=", 1)[1] for p in path.parts if p.startswith("date=")), None)
        return pd.DataFrame({"raw_payload": lines, "_source_partition": partition}), warnings

    raise ValueError(f"unsupported format {ds.fmt}")


def ingest_file_dataset(ds: FileDataset, settings: Settings, batch_id: str) -> IngestionResult:
    """Ingest every new or changed file of ``ds`` into Bronze."""
    raw_root = settings.lake.raw
    state = IngestionState(settings.lake.state, ds.name)
    writer = BronzeWriter(settings.lake.bronze, ds.source_system, ds.name)
    result = IngestionResult(dataset=ds.name, source_system=ds.source_system, batch_id=batch_id)

    files = sorted(raw_root.glob(ds.pattern))
    if not files:
        result.warnings.append(f"no file matches {ds.pattern}")
        log.warning("no source files", extra={"fields": {"dataset": ds.name, "pattern": ds.pattern}})

    for path in files:
        key = path.relative_to(raw_root).as_posix()
        checksum = file_sha256(path)
        if state.is_processed(key, checksum):
            result.add(FileOutcome(source=key, status="skipped_unchanged"))
            continue
        try:
            df, warnings = read_source_file(ds, path)
            result.warnings += warnings
            ingested_at = datetime.now(UTC)
            part = f"{path.name.split('.')[0]}-{checksum[:12]}"
            target, dups = writer.write(
                df,
                batch_id=batch_id,
                source_name=key,
                source_format=ds.fmt,
                part_name=part,
                ingested_at=ingested_at,
                hash_columns=["raw_payload"] if "raw_payload" in df.columns else None,
            )
            state.mark_processed(
                key,
                checksum,
                rows=len(df),
                batch_id=batch_id,
                bronze_path=str(target.relative_to(settings.lake.root)),
                ingested_at=ingested_at.isoformat(),
            )
            state.save()  # durable progress after every file
            result.add(
                FileOutcome(
                    source=key, status="ingested", rows=len(df), duplicates_in_batch=dups, bronze_path=str(target)
                )
            )
        except Exception as exc:  # one bad file must not block the others
            log.exception("file ingestion failed", extra={"fields": {"dataset": ds.name, "file": key}})
            result.add(FileOutcome(source=key, status="failed", error=f"{type(exc).__name__}: {exc}"))

    result.finished_at = datetime.now(UTC)
    log.info(
        "file dataset ingested",
        extra={"fields": {k: v for k, v in result.to_dict().items() if k not in {"warnings"}}},
    )
    return result
