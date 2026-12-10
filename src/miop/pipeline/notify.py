"""Pipeline completion / failure notification and audit trail.

* Always: structured log line + JSON file in ``quality/reports/notifications``.
* Always (best effort): one row in ``audit.pipeline_runs``.
* Optionally: POST to ``NOTIFY_WEBHOOK_URL`` (Slack / Teams incoming webhook).
"""

from __future__ import annotations

import json
import os
from datetime import UTC, datetime
from typing import Any

import requests

from miop.common.config import Settings, get_settings
from miop.common.db import pg_connection
from miop.common.logging import get_logger
from miop.ingestion.utils.state import atomic_write_text

log = get_logger(__name__)


def record_run(
    settings: Settings,
    run_id: str,
    pipeline: str,
    step: str,
    status: str,
    started_at: datetime | None,
    details: dict[str, Any],
) -> None:
    try:
        with pg_connection(settings.warehouse) as conn, conn.cursor() as cur:
            cur.execute(
                "INSERT INTO audit.pipeline_runs (run_id, pipeline, step, status, started_at, finished_at, details) "
                "VALUES (%s, %s, %s, %s, %s, now(), %s::jsonb) "
                "ON CONFLICT (run_id) DO UPDATE SET status = EXCLUDED.status, finished_at = now(), "
                "details = EXCLUDED.details",
                (run_id, pipeline, step, status, started_at or datetime.now(UTC), json.dumps(details, default=str)),
            )
    except Exception:
        log.exception("could not write audit.pipeline_runs", extra={"fields": {"run_id": run_id}})


def notify(settings: Settings, title: str, status: str, details: dict[str, Any]) -> dict[str, Any]:
    message = {"title": title, "status": status, "at": datetime.now(UTC).isoformat(), "details": details}
    log.info("pipeline notification", extra={"fields": message})
    folder = settings.reports_dir / "notifications"
    atomic_write_text(
        folder / f"{datetime.now(UTC):%Y%m%dT%H%M%S}_{status}.json", json.dumps(message, indent=1, default=str)
    )
    webhook = os.getenv("NOTIFY_WEBHOOK_URL")
    if webhook:
        try:
            requests.post(
                webhook, json={"text": f"[{status.upper()}] {title}\n{json.dumps(details, default=str)}"}, timeout=10
            )
        except requests.RequestException:
            log.exception("webhook notification failed")
    return message


def task_failure(context: dict[str, Any]) -> None:
    """Airflow ``on_failure_callback`` body: notification + ``audit.pipeline_runs`` row (never raises)."""
    ti = context["task_instance"]
    settings = get_settings()
    details = {
        "dag": ti.dag_id,
        "task": ti.task_id,
        "try": ti.try_number,
        "run_id": context["run_id"],
        "exception": str(context.get("exception"))[:500],
        "log_url": ti.log_url,
    }
    notify(settings, f"MIOP {ti.dag_id} FAILED at {ti.task_id}", "failed", details)
    record_run(
        settings,
        f"{context['run_id']}::{ti.task_id}",
        ti.dag_id,
        ti.task_id,
        "failed",
        context["dag_run"].start_date,
        details,
    )
