"""Structured (JSON) logging on top of the standard library.

Usage::

    from miop.common.logging import get_logger
    log = get_logger(__name__)
    log.info("batch ingested", extra={"fields": {"dataset": "fuel", "rows": 1200}})

Each record is emitted as one JSON object per line, which is what log
aggregators (Azure Monitor / Log Analytics, ELK, Loki) expect.
"""

from __future__ import annotations

import json
import logging
import sys
from datetime import UTC, datetime
from typing import Any

_CONFIGURED = False


class JsonFormatter(logging.Formatter):
    """Render log records as single-line JSON documents."""

    def format(self, record: logging.LogRecord) -> str:
        payload: dict[str, Any] = {
            "ts": datetime.fromtimestamp(record.created, tz=UTC).isoformat(timespec="milliseconds"),
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
        }
        fields = getattr(record, "fields", None)
        if isinstance(fields, dict):
            payload.update(fields)
        if record.exc_info:
            payload["exception"] = self.formatException(record.exc_info)
        return json.dumps(payload, default=str, ensure_ascii=False)


class ConsoleFormatter(logging.Formatter):
    """Human-friendly formatter for interactive use (LOG_FORMAT=console)."""

    def format(self, record: logging.LogRecord) -> str:
        base = f"{self.formatTime(record, '%H:%M:%S')} {record.levelname:<7} {record.name}: "
        base += record.getMessage()
        fields = getattr(record, "fields", None)
        if isinstance(fields, dict) and fields:
            base += " | " + " ".join(f"{k}={v}" for k, v in fields.items())
        if record.exc_info:
            base += "\n" + self.formatException(record.exc_info)
        return base


def configure_logging(level: str = "INFO", fmt: str = "json") -> None:
    """Configure the root logger once (idempotent), unless the host process already did.

    When a host has configured logging (Airflow task process, pytest, uvicorn...), its handlers are kept and
    ``miop`` records simply propagate to them. Replacing them is unsafe: inside an Airflow Python task,
    ``sys.stdout`` is redirected *into* the task logger, so a root handler writing to stdout feeds every
    record back into logging - an endless loop (observed: task killed with SIGKILL, no output).
    The ``python -m miop`` CLI starts with no root handler, so it gets the JSON/console handler below.
    """
    global _CONFIGURED  # noqa: PLW0603 - module-level guard is intentional
    if _CONFIGURED:
        return
    _CONFIGURED = True
    root = logging.getLogger()
    for noisy in ("py4j", "urllib3", "botocore"):
        logging.getLogger(noisy).setLevel(logging.WARNING)
    if root.handlers:
        return
    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(JsonFormatter() if fmt == "json" else ConsoleFormatter())
    root.addHandler(handler)
    root.setLevel(level.upper())


def get_logger(name: str) -> logging.Logger:
    """Return a logger, configuring logging from settings on first use."""
    if not _CONFIGURED:
        from miop.common.config import get_settings  # local import avoids a cycle

        settings = get_settings()
        configure_logging(settings.log_level, settings.log_format)
    return logging.getLogger(name)
