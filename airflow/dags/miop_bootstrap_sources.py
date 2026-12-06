"""
### Bootstrap the simulated source systems (manual trigger)

1. Generate the synthetic source data (skipped if it already exists, unless `regenerate=true`).
2. Seed the operational PostgreSQL schema `source_ops` up to `until` (YYYY-MM-DD, empty = everything).
3. Validate source integrity (PK / FK / invariants).

Replaying history: trigger with `until=2026-10-31`, run the daily pipeline, then trigger again
with an empty `until` - the next pipeline run extracts **only the new rows** (watermark).
"""

from __future__ import annotations

from datetime import timedelta

import pendulum
from airflow.decorators import dag
from airflow.models.param import Param
from airflow.operators.bash import BashOperator

MIOP = "cd /opt/platform && python -m miop"


@dag(
    dag_id="miop_bootstrap_sources",
    schedule=None,
    start_date=pendulum.datetime(2026, 12, 1, tz="Africa/Casablanca"),
    catchup=False,
    max_active_runs=1,
    default_args={"owner": "data-engineering", "retries": 1, "retry_delay": timedelta(minutes=1)},
    params={
        "regenerate": Param(False, type="boolean", description="regenerate synthetic data even if present"),
        "until": Param("", type="string", description="seed operations created up to this date (YYYY-MM-DD)"),
    },
    tags=["miop", "bootstrap"],
    doc_md=__doc__,
)
def miop_bootstrap_sources():
    generate = BashOperator(
        task_id="generate_source_data",
        bash_command=(
            "if [ '{{ params.regenerate }}' = 'True' ] || [ ! -f /opt/platform/data/sources/_generation_manifest.json ]; "
            f"then {MIOP} generate; else echo 'source data already present - skipping'; fi"
        ),
        execution_timeout=timedelta(minutes=20),
    )
    seed = BashOperator(
        task_id="seed_source_db",
        bash_command=f"{MIOP} seed-source-db " "{% if params.until %}--until {{ params.until }}{% endif %}",
    )
    validate = BashOperator(task_id="validate_sources", bash_command=f"{MIOP} validate-sources")
    generate >> seed >> validate


miop_bootstrap_sources()
