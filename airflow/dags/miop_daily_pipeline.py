"""
### Moroccan Industrial Operations - daily lakehouse pipeline

`sources -> Bronze -> Silver -> Gold -> quality gate -> warehouse -> dbt -> report -> notify`

| Step | Implementation | Idempotency |
|---|---|---|
| Source pre-flight | `miop check-sources` | read-only |
| Bronze ingestion (files / REST / Postgres, in parallel) | `miop ingest` | checksum manifest & watermarks |
| Bronze validation | ingestion run logs | read-only |
| Silver (PySpark + Delta) | `miop silver` | full rebuild, ACID overwrite |
| Gold star schema & KPIs (PySpark) | `miop gold` | full rebuild |
| **Quality gate** | `miop quality` | blocks publication on error |
| Warehouse load | `miop load-warehouse` | single-transaction upsert |
| dbt build (models + 100+ tests) | `dbt build` | incremental delete+insert |
| Quality report persisted | `miop quality --persist --no-enforce` | delete+insert per run_id |

Retries with exponential back-off on every task; failures trigger a notification
and an `audit.pipeline_runs` entry.
"""

from __future__ import annotations

from datetime import timedelta

import pendulum
from airflow.decorators import dag, task
from airflow.operators.bash import BashOperator
from airflow.utils.task_group import TaskGroup

MIOP = "cd /opt/platform && python -m miop"
DBT = "cd /opt/platform/dbt && $DBT_BIN"
LOCAL_TZ = pendulum.timezone("Africa/Casablanca")


def _on_failure(context) -> None:
    """Failure callback: notification + audit row (never raises)."""
    from miop.common.config import get_settings
    from miop.pipeline.notify import notify, record_run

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
    notify(settings, f"MIOP pipeline FAILED at {ti.task_id}", "failed", details)
    record_run(
        settings,
        f"{context['run_id']}::{ti.task_id}",
        ti.dag_id,
        ti.task_id,
        "failed",
        context["dag_run"].start_date,
        details,
    )


default_args = {
    "owner": "data-engineering",
    "retries": 2,
    "retry_delay": timedelta(minutes=1),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=10),
    "execution_timeout": timedelta(minutes=45),
    "on_failure_callback": _on_failure,
}


@dag(
    dag_id="miop_daily_pipeline",
    description="Sources -> Bronze -> Silver -> Gold -> quality gate -> warehouse -> dbt",
    schedule="0 2 * * *",  # 02:00 Casablanca time, after the nightly source exports
    start_date=pendulum.datetime(2026, 12, 1, tz=LOCAL_TZ),
    catchup=False,
    max_active_runs=1,  # never two runs writing the lake concurrently
    default_args=default_args,
    tags=["miop", "lakehouse", "spark", "dbt"],
    doc_md=__doc__,
)
def miop_daily_pipeline():
    check_sources = BashOperator(
        task_id="check_source_availability",
        bash_command=f"{MIOP} check-sources",
        retries=3,
        execution_timeout=timedelta(minutes=5),
    )

    with TaskGroup("bronze_ingestion", tooltip="Extract every source into the Bronze layer") as bronze:
        for kind in ("files", "api", "db"):
            BashOperator(
                task_id=f"extract_{kind}",
                bash_command=f"{MIOP} ingest --source {kind}",
                execution_timeout=timedelta(minutes=20),
            )

    @task(task_id="validate_bronze")
    def validate_bronze() -> dict:
        """Fail if the latest ingestion runs reported failures; return what was ingested."""
        import json

        from miop.common.config import get_settings

        runs_dir = get_settings().lake.state / "runs"
        latest = sorted(runs_dir.glob("ingestion_*.json"))[-3:]
        summary: dict[str, dict] = {}
        for path in latest:
            for r in json.loads(path.read_text())["results"]:
                summary[r["dataset"]] = {"status": r["status"], "rows": r["rows_ingested"]}
        bad = {k: v for k, v in summary.items() if v["status"] in {"failed", "partial"}}
        if bad:
            raise ValueError(f"Bronze ingestion failures: {bad}")
        return summary

    silver = BashOperator(task_id="silver_transform", bash_command=f"{MIOP} silver")
    gold = BashOperator(task_id="gold_transform", bash_command=f"{MIOP} gold")
    quality_gate = BashOperator(
        task_id="quality_gate",
        bash_command=f"{MIOP} quality --run-id 'gate-{{{{ run_id | replace(':', '') | replace('+', '') }}}}'",
        retries=0,  # a data problem does not fix itself by retrying
    )
    load = BashOperator(task_id="load_warehouse", bash_command=f"{MIOP} load-warehouse")
    dbt_build = BashOperator(
        task_id="dbt_build",
        bash_command=f"{DBT} build --profiles-dir /opt/platform/dbt --project-dir /opt/platform/dbt",
        retries=1,
    )
    publish_report = BashOperator(
        task_id="publish_quality_report",
        bash_command=f"{MIOP} quality --persist --no-enforce "
        '--run-id \'final-{{ run_id | replace(":", "") | replace("+", "") }}\'',
    )

    @task(task_id="notify_completion")
    def notify_completion(bronze_summary: dict, **context) -> None:
        import json

        from miop.common.config import get_settings
        from miop.pipeline.notify import notify, record_run

        s = get_settings()
        report = json.loads((s.reports_dir / "quality_report_latest.json").read_text())
        gold_metrics = json.loads((s.lake.state / "runs" / "gold_metrics.json").read_text())
        details = {
            "bronze": bronze_summary,
            "gold_tables": gold_metrics["tables"],
            "quality": {"status": report["status"], **report["summary"]},
        }
        notify(s, "MIOP pipeline completed", "success", details)
        record_run(
            s, context["run_id"], "miop_daily_pipeline", "all", "success", context["dag_run"].start_date, details
        )

    bronze_summary = validate_bronze()
    check_sources >> bronze >> bronze_summary >> silver >> gold >> quality_gate >> load >> dbt_build
    dbt_build >> publish_report >> notify_completion(bronze_summary)


miop_daily_pipeline()
