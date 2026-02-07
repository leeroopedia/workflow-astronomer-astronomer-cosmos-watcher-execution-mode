"""
Watcher Execution Mode - Synchronous (non-deferrable) Example

Demonstrates Watcher mode with synchronous polling instead of async
deferral. Consumer sensors hold a worker slot and poll XCom at regular
intervals. This is simpler to debug but less resource-efficient.

Use this mode when:
- The Airflow triggerer is not configured
- You prefer simpler debugging over scalability
- The dbt project is small enough that holding worker slots is acceptable

Usage:
    Place this file in your Airflow dags/ directory.
"""

from __future__ import annotations

from datetime import datetime, timedelta
from pathlib import Path

from cosmos import DbtDag, ProfileConfig, ProjectConfig, RenderConfig
from cosmos.config import ExecutionConfig
from cosmos.constants import ExecutionMode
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

# Key difference: deferrable=False for synchronous polling
operator_args = {
    "install_deps": True,
    "deferrable": False,  # Synchronous mode - holds worker slot
    "execution_timeout": timedelta(hours=1),
    "poke_interval": 10,  # Seconds between XCom polls
    "timeout": 3600,  # Max wait time in seconds
}

# ---------------------------------------------------------------------------
# DAG Definition
# ---------------------------------------------------------------------------

watcher_sync_dag = DbtDag(
    dag_id="watcher_synchronous_dag",
    start_date=datetime(2024, 1, 1),
    schedule="@daily",
    catchup=False,
    tags=["dbt", "cosmos", "watcher", "synchronous"],
    project_config=ProjectConfig(dbt_project_path=DBT_PROJECT_PATH),
    profile_config=profile_config,
    execution_config=ExecutionConfig(
        execution_mode=ExecutionMode.WATCHER,
        # Subprocess mode: reads run_results.json after dbt exits
        # invocation_mode=InvocationMode.SUBPROCESS,
    ),
    render_config=RenderConfig(
        exclude=["tag:deprecated"],
    ),
    operator_args=operator_args,
)
