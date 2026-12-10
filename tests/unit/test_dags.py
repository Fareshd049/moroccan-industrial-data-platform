"""Airflow DAG integrity (runs where Airflow is installed: the Airflow image / CI)."""

from __future__ import annotations

from itertools import pairwise
from pathlib import Path

import pytest

airflow = pytest.importorskip("airflow.models", reason="Airflow is only installed in the Airflow image / CI job")

DAGS_DIR = Path(__file__).resolve().parents[2] / "airflow" / "dags"


@pytest.fixture(scope="module")
def dagbag():
    from airflow.models import DagBag

    return DagBag(dag_folder=str(DAGS_DIR), include_examples=False)


def test_no_import_errors(dagbag) -> None:
    assert dagbag.import_errors == {}


def test_daily_pipeline_structure(dagbag) -> None:
    dag = dagbag.get_dag("miop_daily_pipeline")
    assert dag is not None and dag.max_active_runs == 1 and not dag.catchup
    order = [
        "check_source_availability",
        "validate_bronze",
        "silver_transform",
        "gold_transform",
        "quality_gate",
        "load_warehouse",
        "dbt_build",
        "publish_quality_report",
        "notify_completion",
    ]
    for upstream, downstream in pairwise(order):
        assert downstream in dag.get_task(upstream).get_direct_relative_ids(upstream=False) or downstream in {
            t.task_id for t in dag.get_task(upstream).get_flat_relatives(upstream=False)
        }
    for t in dag.tasks:
        assert t.retries is not None and t.execution_timeout is not None


def test_bronze_extractions_run_in_parallel(dagbag) -> None:
    dag = dagbag.get_dag("miop_daily_pipeline")
    extracts = [t for t in dag.tasks if t.task_id.startswith("bronze_ingestion.extract_")]
    assert len(extracts) == 3
    for t in extracts:
        assert t.upstream_task_ids == {"check_source_availability"}


def test_lake_maintenance_structure(dagbag) -> None:
    dag = dagbag.get_dag("miop_lake_maintenance")
    assert dag is not None and dag.max_active_runs == 1 and not dag.catchup
    assert dag.get_task("bronze_retention").downstream_task_ids == {"delta_vacuum"}
    for t in dag.tasks:
        assert t.retries is not None and t.execution_timeout is not None
