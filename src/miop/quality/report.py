"""Run the quality suite, publish the report (JSON + Markdown) and enforce the gate."""

from __future__ import annotations

import json
from datetime import UTC, datetime
from pathlib import Path

from pyspark.sql import SparkSession

from miop.common.config import Settings, get_settings
from miop.common.db import pg_connection
from miop.common.logging import get_logger
from miop.ingestion.utils.state import atomic_write_text
from miop.quality.checks import CheckResult, QualitySuite

log = get_logger(__name__)


class DataQualityGateError(RuntimeError):
    """At least one error-severity check failed."""


def _load_json(path: Path) -> dict:
    return json.loads(path.read_text(encoding="utf-8")) if path.exists() else {}


def build_report(results: list[CheckResult], run_id: str, silver_metrics: dict) -> dict[str, object]:
    errors = [r for r in results if r.status == "fail" and r.severity == "error"]
    warnings = [r for r in results if r.status == "fail" and r.severity == "warn"]
    return {
        "run_id": run_id,
        "generated_at": datetime.now(UTC).isoformat(),
        "status": "failed" if errors else ("passed_with_warnings" if warnings else "passed"),
        "summary": {
            "checks": len(results),
            "passed": sum(r.status == "pass" for r in results),
            "failed_errors": len(errors),
            "failed_warnings": len(warnings),
        },
        "quarantine": {
            ds: {"input": m["input_rows"], "rejected": m["rejected_rows"], "reasons": m.get("reject_reasons", {})}
            for ds, m in silver_metrics.items()
        },
        "checks": [r.to_dict() for r in results],
    }


def render_markdown(report: dict) -> str:
    s = report["summary"]
    lines = [
        "# Data Quality Report",
        "",
        f"- **Run**: `{report['run_id']}`  ",
        f"- **Generated**: {report['generated_at']}  ",
        f"- **Status**: **{report['status'].upper()}** - {s['passed']}/{s['checks']} checks passed, "
        f"{s['failed_errors']} blocking failure(s), {s['failed_warnings']} warning(s)",
        "",
        "## Checks",
        "",
        "| Status | Severity | Check | Observed | Threshold | Details |",
        "|---|---|---|---|---|---|",
    ]
    for c in report["checks"]:
        icon = "PASS" if c["status"] == "pass" else ("FAIL" if c["severity"] == "error" else "WARN")
        lines.append(
            f"| {icon} | {c['severity']} | `{c['check_name']}` | {c['observed']} | {c['threshold']} | "
            f"{str(c['details'])[:120]} |"
        )
    lines += ["", "## Quarantine (Silver)", "", "| Dataset | Input | Rejected | Reasons |", "|---|---|---|---|"]
    for ds, q in report["quarantine"].items():
        reasons = ", ".join(f"{k}: {v}" for k, v in q["reasons"].items()) or "-"
        lines.append(f"| {ds} | {q['input']} | {q['rejected']} | {reasons} |")
    return "\n".join(lines) + "\n"


def persist_to_warehouse(report: dict, settings: Settings) -> None:
    """Store results in audit.data_quality_results (idempotent per run_id)."""
    with pg_connection(settings.warehouse) as conn, conn.cursor() as cur:
        cur.execute("DELETE FROM audit.data_quality_results WHERE run_id = %s", (report["run_id"],))
        for c in report["checks"]:
            cur.execute(
                "INSERT INTO audit.data_quality_results "
                "(run_id, check_name, layer, dataset, severity, status, observed, threshold, details) "
                "VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)",
                (
                    report["run_id"],
                    c["check_name"],
                    c["layer"],
                    c["dataset"],
                    c["severity"],
                    c["status"],
                    c["observed"],
                    c["threshold"],
                    c["details"],
                ),
            )


def run_quality(
    spark: SparkSession | None = None,
    settings: Settings | None = None,
    run_id: str | None = None,
    persist: bool = False,
    enforce: bool = True,
) -> dict[str, object]:
    from miop.processing.spark_session import get_spark

    settings = settings or get_settings()
    spark = spark or get_spark("miop-quality")
    run_id = run_id or f"dq-{datetime.now(UTC):%Y%m%dT%H%M%S}"
    silver_metrics = _load_json(settings.lake.state / "runs" / "silver_metrics.json").get("tables", {})
    manifest = _load_json(settings.lake.sources / "_generation_manifest.json")

    suite = QualitySuite(spark, settings)
    suite.schema_contracts()
    suite.silver_rules()
    suite.gold_rules()
    suite.quarantine_rates(silver_metrics)
    if manifest:
        suite.detection_completeness(manifest, silver_metrics)
        suite.fraud_detection(manifest)

    report = build_report(suite.results, run_id, silver_metrics)
    reports = settings.reports_dir
    atomic_write_text(reports / f"quality_report_{run_id}.json", json.dumps(report, indent=1))
    atomic_write_text(reports / "quality_report_latest.json", json.dumps(report, indent=1))
    atomic_write_text(reports / "quality_report_latest.md", render_markdown(report))
    if persist:
        persist_to_warehouse(report, settings)
    log.info(
        "quality report written", extra={"fields": {"run_id": run_id, "status": report["status"], **report["summary"]}}
    )
    if enforce and report["status"] == "failed":
        failed = [c["check_name"] for c in report["checks"] if c["status"] == "fail" and c["severity"] == "error"]
        raise DataQualityGateError(f"quality gate failed: {failed}")
    return report
