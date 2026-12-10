"""
### Moroccan Industrial Operations - weekly lake maintenance

`bronze_retention -> delta_vacuum`

| Step | Implementation | What it removes |
|---|---|---|
| Bronze retention | `miop retention` | file-source Bronze parts superseded by a newer delivery of the same file and older than `BRONZE_RETENTION_DAYS` |
| Delta VACUUM | `miop vacuum` | Silver/Gold data files no longer referenced by the Delta log and older than `DELTA_VACUUM_RETENTION_HOURS` |

Silver keeps only the newest delivery of each source file, so pruning superseded
Bronze parts does not change Silver. Incremental sources (Postgres CDC, REST API)
are never pruned. Runs Sunday 05:00 Casablanca time, well after the daily run.
"""

from __future__ import annotations

from datetime import timedelta

import pendulum
from airflow.decorators import dag
from airflow.operators.bash import BashOperator

MIOP = "cd /opt/platform && python -m miop"
LOCAL_TZ = pendulum.timezone("Africa/Casablanca")


def _on_failure(context) -> None:
    from miop.pipeline.notify import task_failure

    task_failure(context)


default_args = {
    "owner": "data-engineering",
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
    "execution_timeout": timedelta(minutes=60),
    "on_failure_callback": _on_failure,
}


@dag(
    dag_id="miop_lake_maintenance",
    description="Bronze retention for superseded file deliveries, then Delta VACUUM",
    schedule="0 5 * * 0",  # Sunday 05:00 Casablanca time
    start_date=pendulum.datetime(2026, 12, 1, tz=LOCAL_TZ),
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    tags=["miop", "maintenance"],
    doc_md=__doc__,
)
def miop_lake_maintenance():
    retention = BashOperator(task_id="bronze_retention", bash_command=f"{MIOP} retention")
    vacuum = BashOperator(task_id="delta_vacuum", bash_command=f"{MIOP} vacuum")
    retention >> vacuum


miop_lake_maintenance()
