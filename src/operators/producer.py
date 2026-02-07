"""
Producer operator for Watcher execution mode.

The producer runs a single `dbt build` covering the entire selection and
streams per-model completion status to XCom. Consumer sensors then poll
these XCom values for their individual model's result.

Two invocation modes are supported:

- **DBT_RUNNER** (recommended): Patches dbtRunner to receive structured
  events in real-time. Each NodeFinished event is immediately pushed to
  XCom as a zlib-compressed, base64-encoded JSON payload under the key
  ``nodefinished_<unique_id>``.

- **SUBPROCESS** (fallback): Runs dbt as a subprocess. After the process
  exits, reads ``target/run_results.json`` and publishes the full mapping
  under the XCom key ``run_results``.

Usage:
    The producer is created automatically by Cosmos when you set
    ``ExecutionMode.WATCHER``. You do not instantiate it directly.
    It appears as the ``run_dbt_build`` task in the Airflow DAG.

Example:
    # Cosmos creates this internally via build_airflow_graph():
    # producer_task = DbtProducerWatcherOperator(
    #     task_id="run_dbt_build",
    #     project_dir="/path/to/dbt/project",
    #     ...
    # )
"""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING, Any

logger = logging.getLogger(__name__)

if TYPE_CHECKING:
    pass


def get_producer_operator_class() -> type:
    """
    Import and return the DbtProducerWatcherOperator class from Cosmos.

    Returns:
        The DbtProducerWatcherOperator class.

    Raises:
        ImportError: If astronomer-cosmos >= 1.11 is not installed.
    """
    try:
        from cosmos.operators.watcher import DbtProducerWatcherOperator

        return DbtProducerWatcherOperator
    except ImportError as e:
        raise ImportError(
            "DbtProducerWatcherOperator requires astronomer-cosmos >= 1.11.0. "
            "Install it with: pip install 'astronomer-cosmos>=1.11.0'"
        ) from e


def describe_producer_behavior() -> dict[str, Any]:
    """
    Return a summary of the producer operator's runtime behavior.

    Useful for documentation and debugging. Describes the XCom keys
    produced, the invocation modes, and the retry policy.

    Returns:
        Dictionary with keys: xcom_keys, invocation_modes, retry_policy,
        task_id, and description.
    """
    return {
        "task_id": "run_dbt_build",
        "description": (
            "Runs a single 'dbt build' for all selected models. "
            "Streams per-model completion status to XCom in real-time "
            "(DBT_RUNNER mode) or publishes batch results after completion "
            "(SUBPROCESS mode)."
        ),
        "xcom_keys": {
            "dbt_startup_events": "List of dbt startup metadata events (DBT_RUNNER only)",
            "nodefinished_<unique_id>": (
                "Per-model completion event, zlib+base64 encoded (DBT_RUNNER only)"
            ),
            "run_results": (
                "Full run results mapping for all models (SUBPROCESS only)"
            ),
        },
        "invocation_modes": {
            "dbt_runner": "Real-time events via dbtRunner (recommended)",
            "subprocess": "Batch results via run_results.json after dbt exits",
        },
        "retry_policy": {
            "retries": 0,
            "note": (
                "Producer retries are disabled. Model-level retries are handled "
                "by individual consumer sensors, which fall back to non-watcher "
                "LOCAL mode on retry attempts."
            ),
        },
    }
