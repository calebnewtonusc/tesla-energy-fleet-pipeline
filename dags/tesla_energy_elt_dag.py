"""Airflow DAG orchestrating the Tesla Energy fleet ELT pipeline.

Flow: generate (ingest) -> load bronze -> DQ gate -> silver -> DQ gate -> gold.
Data-quality checks are grouped in TaskGroups and act as hard gates: a failing
check raises and stops the downstream transform. Tasks retry with exponential
backoff, and an on_failure_callback represents the failed-DAG alert hook that
would page the Energy operations on-call in production.

The same DAG scales from a small local sample to the full 100M-row Spark run;
only the generation row count changes. Spark jobs are invoked through the
project's shared virtual environment via BashOperator so the DAG stays free of
heavy imports at parse time.

When a task exhausts its retries the on_failure_callback fires the DAG-failure
alert. Operational response for every failure class is documented in the
runbooks/ directory (missing-telemetry, duplicate-events, stale-device-reports,
sensor-outliers, schema-drift, abnormal-site-downtime, dag-failure).
"""

from __future__ import annotations

import os
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from airflow.utils.task_group import TaskGroup

# Project root and interpreter are configurable via environment so the DAG runs
# unchanged on a laptop or a scheduler host.
PROJECT_ROOT = os.environ.get(
    "TESLA_ENERGY_PROJECT_ROOT",
    "/Users/joelnewton/Desktop/DE-Portfolio/tesla-energy-fleet-pipeline",
)
PYTHON_BIN = os.environ.get(
    "TESLA_ENERGY_PYTHON",
    "/Users/joelnewton/Desktop/Data Engineering/.venv/bin/python",
)
# Row count is small by default for orchestration smoke runs; the full 100M run
# is triggered by overriding this variable.
GENERATE_ROWS = os.environ.get("TESLA_ENERGY_ROWS", "500000")


def alert_on_failure(context: dict) -> None:
    """Failed-DAG alert hook.

    In production this would post to PagerDuty or the Energy operations Slack.
    Here it emits a structured log line that a monitoring sink can scrape.
    """
    task_instance = context.get("task_instance")
    dag_id = context.get("dag").dag_id if context.get("dag") else "unknown"
    task_id = task_instance.task_id if task_instance else "unknown"
    execution_date = context.get("logical_date") or context.get("execution_date")
    print(
        "DATA_PIPELINE_ALERT "
        f"dag_id={dag_id} task_id={task_id} execution_date={execution_date} "
        "status=FAILED severity=high"
    )


default_args = {
    "owner": "energy-data-eng",
    "retries": 3,
    "retry_delay": timedelta(minutes=1),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=10),
    "on_failure_callback": alert_on_failure,
}


def _spark_cmd(module_stage: str) -> str:
    """Build a bash command running one pipeline stage via the project venv."""
    return (
        f'cd "{PROJECT_ROOT}" && '
        f'"{PYTHON_BIN}" -m src.elt.pipeline {module_stage}'
    )


with DAG(
    dag_id="tesla_energy_elt",
    description="Airflow + Spark ELT over Tesla Energy fleet telemetry with DQ gates",
    default_args=default_args,
    schedule="0 * * * *",
    start_date=datetime(2025, 6, 1),
    catchup=False,
    max_active_runs=1,
    tags=["tesla-energy", "spark", "elt", "data-quality"],
) as dag:

    generate = BashOperator(
        task_id="generate_telemetry",
        bash_command=(
            f'cd "{PROJECT_ROOT}" && '
            f'"{PYTHON_BIN}" scripts/generate_telemetry.py --rows {GENERATE_ROWS}'
        ),
    )

    load_bronze = BashOperator(
        task_id="load_bronze",
        bash_command=_spark_cmd("bronze"),
    )

    with TaskGroup(group_id="bronze_data_quality") as bronze_dq:
        PythonOperator(
            task_id="run_bronze_dq_gate",
            python_callable=lambda: __import__(
                "src.elt.pipeline", fromlist=["run_bronze_dq"]
            ).run_bronze_dq(),
        )

    build_silver = BashOperator(
        task_id="build_silver",
        bash_command=_spark_cmd("silver"),
    )

    with TaskGroup(group_id="silver_data_quality") as silver_dq:
        PythonOperator(
            task_id="run_silver_dq_gate",
            python_callable=lambda: __import__(
                "src.elt.pipeline", fromlist=["run_gold_dq"]
            ).run_gold_dq(),
        )

    build_gold = BashOperator(
        task_id="build_gold",
        bash_command=_spark_cmd("gold"),
    )

    generate >> load_bronze >> bronze_dq >> build_silver >> silver_dq >> build_gold
