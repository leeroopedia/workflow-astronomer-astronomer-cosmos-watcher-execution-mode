"""
Watcher Execution Mode - DbtTaskGroup Example

Demonstrates embedding a Watcher-mode dbt execution as a TaskGroup within
a larger Airflow DAG. This allows mixing dbt tasks with non-dbt tasks
(e.g., data quality checks, notifications) in a single pipeline.

The dbt TaskGroup uses the producer-consumer pattern: one producer task
runs ``dbt build``, and per-model consumer sensors report status.

Usage:
    Place this file in your Airflow dags/ directory. Update the
    configuration values below to match your environment.
"""

from __future__ import annotations

from datetime import datetime, timedelta
from pathlib import Path

from airflow.decorators import dag
from airflow.operators.empty import EmptyOperator

from cosmos import DbtTaskGroup, ProfileConfig, ProjectConfig, RenderConfig
from cosmos.config import ExecutionConfig
from cosmos.constants import ExecutionMode, InvocationMode
from cosmos.profiles.postgres.user_pass import PostgresUserPasswordProfileMapping

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------

DBT_PROJECT_PATH = Path("/usr/local/airflow/dags/dbt/my_project")
AIRFLOW_CONN_ID = "airflow_db"

profile_config = ProfileConfig(
    profile_name="default",
    target_name="dev",
    profile_mapping=PostgresUserPasswordProfileMapping(conn_id=AIRFLOW_CONN_ID),
)

operator_args = {
    "install_deps": True,
    "deferrable": True,
    "execution_timeout": timedelta(hours=1),
}

# ---------------------------------------------------------------------------
# DAG Definition
# ---------------------------------------------------------------------------


@dag(
    dag_id="watcher_taskgroup_dag",
    start_date=datetime(2024, 1, 1),
    schedule="@daily",
    catchup=False,
    tags=["dbt", "cosmos", "watcher", "taskgroup"],
)
def watcher_taskgroup_pipeline():
    """Pipeline with pre-processing, dbt execution, and post-processing."""

    pre_dbt = EmptyOperator(task_id="pre_dbt_checks")

    dbt_group = DbtTaskGroup(
        group_id="dbt_watcher_group",
        project_config=ProjectConfig(dbt_project_path=DBT_PROJECT_PATH),
        profile_config=profile_config,
        execution_config=ExecutionConfig(
            execution_mode=ExecutionMode.WATCHER,
            invocation_mode=InvocationMode.DBT_RUNNER,
        ),
        render_config=RenderConfig(),
        operator_args=operator_args,
    )

    post_dbt = EmptyOperator(task_id="post_dbt_notifications")

    pre_dbt >> dbt_group >> post_dbt


watcher_taskgroup_pipeline()
