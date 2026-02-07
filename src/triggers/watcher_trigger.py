"""
WatcherTrigger for async consumer sensor deferral.

When a consumer sensor operates in deferrable mode (the default), it
defers to a ``WatcherTrigger`` instance running in the Airflow triggerer
process. The trigger asynchronously polls XCom for the model's completion
status, freeing the worker slot.

The trigger supports both Airflow 2 and Airflow 3 XCom APIs.

XCom data format:
    - **Event mode (DBT_RUNNER)**: The trigger reads from the XCom key
      ``nodefinished_<unique_id>``, decodes the base64 string,
      decompresses the zlib payload, and parses the JSON to extract
      ``data.run_result.status``.

    - **Run results mode (SUBPROCESS)**: The trigger reads from the
      XCom key ``<unique_id>_status`` which contains the status string
      directly.

Usage:
    The WatcherTrigger is instantiated automatically by the consumer
    sensor when it defers. You do not need to create it directly.

Example:
    # This happens internally in BaseConsumerSensor.execute():
    # self.defer(
    #     trigger=WatcherTrigger(
    #         model_unique_id="model.my_project.customers",
    #         producer_task_id="run_dbt_build",
    #         dag_id=self.dag_id,
    #         run_id=context["run_id"],
    #         map_index=None,
    #         use_event=True,
    #         poke_interval=5.0,
    #     ),
    #     method_name="execute_complete",
    # )
"""

from __future__ import annotations

import logging
from typing import Any

logger = logging.getLogger(__name__)


def get_watcher_trigger_class() -> type:
    """
    Import and return the WatcherTrigger class from Cosmos.

    Returns:
        The WatcherTrigger class.

    Raises:
        ImportError: If astronomer-cosmos >= 1.11 is not installed.
    """
    try:
        from cosmos.operators._watcher.triggerer import WatcherTrigger

        return WatcherTrigger
    except ImportError as e:
        raise ImportError(
            "WatcherTrigger requires astronomer-cosmos >= 1.11.0. "
            "Install it with: pip install 'astronomer-cosmos>=1.11.0'"
        ) from e


def describe_trigger_behavior() -> dict[str, Any]:
    """
    Return a description of the WatcherTrigger's async behavior.

    Returns:
        Dictionary describing polling modes, XCom format, and resolution.
    """
    return {
        "description": (
            "Async trigger running in the Airflow triggerer process. "
            "Polls XCom for a single model's completion status from the "
            "producer task."
        ),
        "parameters": {
            "model_unique_id": "Unique identifier for the dbt model (e.g., 'model.my_project.customers')",
            "producer_task_id": "Task ID of the producer (default: 'run_dbt_build')",
            "dag_id": "DAG ID for XCom queries",
            "run_id": "Run ID for XCom queries",
            "map_index": "Map index for dynamically mapped tasks (optional)",
            "use_event": "True for event-based (DBT_RUNNER), False for run_results-based",
            "poke_interval": "Seconds between XCom polls (default: 5.0)",
        },
        "xcom_format": {
            "event_mode": "base64(zlib(json)) under key 'nodefinished_<uid>'",
            "run_results_mode": "Status string under key '<uid>_status'",
        },
        "resolution": {
            "success": "Model completed successfully - yields TriggerEvent with status='success'",
            "failure": "Model failed - yields TriggerEvent with status='failed'",
            "producer_failed": "Producer task failed - yields TriggerEvent with reason",
            "not_run": "Model was skipped - yields TriggerEvent with status='not_run'",
        },
    }
