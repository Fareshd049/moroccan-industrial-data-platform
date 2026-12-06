"""Result objects returned by every ingestion job."""

from __future__ import annotations

from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime
from typing import Any


@dataclass
class FileOutcome:
    source: str
    status: str  # ingested | skipped_unchanged | failed
    rows: int = 0
    duplicates_in_batch: int = 0
    bronze_path: str | None = None
    error: str | None = None


@dataclass
class IngestionResult:
    dataset: str
    source_system: str
    batch_id: str
    started_at: datetime = field(default_factory=lambda: datetime.now(UTC))
    finished_at: datetime | None = None
    rows_ingested: int = 0
    duplicates_in_batch: int = 0
    files: list[FileOutcome] = field(default_factory=list)
    watermark_before: str | None = None
    watermark_after: str | None = None
    warnings: list[str] = field(default_factory=list)

    @property
    def failed(self) -> list[FileOutcome]:
        return [f for f in self.files if f.status == "failed"]

    @property
    def status(self) -> str:
        if self.failed:
            return "failed" if len(self.failed) == len(self.files) else "partial"
        return "success" if self.rows_ingested else "no_new_data"

    def add(self, outcome: FileOutcome) -> None:
        self.files.append(outcome)
        if outcome.status == "ingested":
            self.rows_ingested += outcome.rows
            self.duplicates_in_batch += outcome.duplicates_in_batch

    def to_dict(self) -> dict[str, Any]:
        d = asdict(self)
        d["status"] = self.status
        d["started_at"] = self.started_at.isoformat()
        d["finished_at"] = self.finished_at.isoformat() if self.finished_at else None
        d["files_ingested"] = sum(f.status == "ingested" for f in self.files)
        d["files_skipped"] = sum(f.status == "skipped_unchanged" for f in self.files)
        d["files_failed"] = len(self.failed)
        d.pop("files")
        return d
