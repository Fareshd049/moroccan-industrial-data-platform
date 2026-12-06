"""Persistent ingestion state: processed-file manifest and incremental watermarks.

Stored as one JSON document per dataset under ``data/_state/ingestion``. Writes
are atomic (temp file + ``os.replace``), so a crash never leaves a corrupt
state file behind. The manifest is what makes file ingestion idempotent.
"""

from __future__ import annotations

import hashlib
import json
import os
import tempfile
from pathlib import Path
from typing import Any


def file_sha256(path: Path, chunk_size: int = 1 << 20) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        while chunk := fh.read(chunk_size):
            h.update(chunk)
    return h.hexdigest()


def atomic_write_text(path: Path, text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp = tempfile.mkstemp(dir=path.parent, prefix=f".{path.name}.", suffix=".tmp")
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            fh.write(text)
        # mkstemp creates 0600; outputs are read by other services (API container runs as another uid)
        os.chmod(tmp, 0o644)
        os.replace(tmp, path)
    except BaseException:
        Path(tmp).unlink(missing_ok=True)
        raise


class IngestionState:
    """Manifest of ingested sources + watermarks for one dataset."""

    def __init__(self, state_dir: Path, dataset: str) -> None:
        self.path = state_dir / "ingestion" / f"{dataset}.json"
        self._doc: dict[str, Any] = {"files": {}, "watermarks": {}}
        if self.path.exists():
            self._doc = json.loads(self.path.read_text(encoding="utf-8"))

    # --- file manifest ------------------------------------------------------
    def is_processed(self, source_key: str, checksum: str) -> bool:
        entry = self._doc["files"].get(source_key)
        return bool(entry and entry.get("sha256") == checksum)

    def mark_processed(self, source_key: str, checksum: str, **info: Any) -> None:
        self._doc["files"][source_key] = {"sha256": checksum, **info}

    @property
    def processed_count(self) -> int:
        return len(self._doc["files"])

    # --- watermarks ---------------------------------------------------------
    def get_watermark(self, key: str) -> str | None:
        return self._doc["watermarks"].get(key)

    def set_watermark(self, key: str, value: str) -> None:
        self._doc["watermarks"][key] = value

    def save(self) -> None:
        atomic_write_text(self.path, json.dumps(self._doc, indent=1, sort_keys=True, default=str))
