"""
Watcher Execution Mode - DbtDag Example

Demonstrates running a dbt project using Cosmos's Watcher execution mode
with a DbtDag. The producer task runs a single ``dbt build`` while consumer
sensors monitor individual model completion via XCom.

This is the simplest way to use Watcher mode: a single DAG that renders
the entire dbt project with per-model visibility in the Airflow UI.

Usage:
    Place this file in your Airflow dags/ directory. Update the
    configuration values below to match your environment.
"""

from __future__ import annotations

from datetime import datetime, timedelta
from pathlib import Path

from cosmos import DbtDag, ProfileConfig, ProjectConfig, RenderConfig
from cosmos.config import ExecutionConfig
from cosmos.constants import ExecutionMode, InvocationMode
from cosmos.profiles.postgres.user_pass import PostgresUserPasswordProfileMapping

# ---------------------------------------------------------------------------
# Configuration - Update these values for your environment
# ---------------------------------------------------------------------------

# Path to the dbt project on the Airflow worker
DBT_PROJECT_PATH = Path("/usr/local/airflow/dags/dbt/my_project")

# Airflow connection ID for the target database
AIRFLOW_CONN_ID = "airflow_db"

# Profile mapping: maps the Airflow connection to a dbt profile
profile_config = ProfileConfig(
    profile_name="default",
    target_name="dev",
    profile_mapping=PostgresUserPasswordProfileMapping(conn_id=AIRFLOW_CONN_ID),
)

# Operator arguments shared across producer and consumer tasks
operator_args = {
    "install_deps": True,
    "deferrable": True,  # Consumer sensors defer to triggerer (recommended)
    "execution_timeout": timedelta(hours=1),
}

# ---------------------------------------------------------------------------
# DAG Definition
# ---------------------------------------------------------------------------

watcher_dag = DbtDag(
    # Airflow DAG settings
    dag_id="watcher_dbt_dag",
    start_date=datetime(2024, 1, 1),
    schedule="@daily",
    catchup=False,
    max_active_runs=1,
    tags=["dbt", "cosmos", "watcher"],
    # Cosmos configuration
    project_config=ProjectConfig(dbt_project_path=DBT_PROJECT_PATH),
    profile_config=profile_config,
    execution_config=ExecutionConfig(
        execution_mode=ExecutionMode.WATCHER,
        invocation_mode=InvocationMode.DBT_RUNNER,  # Real-time events
    ),
    render_config=RenderConfig(
        # Optionally filter models:
        # select=["path:models/staging"],
        # exclude=["tag:deprecated"],
    ),
    operator_args=operator_args,
)
