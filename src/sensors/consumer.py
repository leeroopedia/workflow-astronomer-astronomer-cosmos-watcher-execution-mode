"""
Consumer sensor for Watcher execution mode.

Each consumer sensor monitors XCom for the completion status of a single
dbt model. When the producer finishes executing a model, it pushes the
result to XCom. The consumer sensor detects this and resolves to success
or failure accordingly.

Two polling strategies are supported:

- **Deferrable (default)**: The sensor defers to the Airflow triggerer
  process via ``WatcherTrigger``. This frees the worker slot while waiting,
  making it resource-efficient for large dbt projects with many models.

- **Synchronous**: The sensor occupies a worker slot and polls XCom at
  regular intervals. Simpler but less scalable.

Retry behavior:
    On the first attempt, the consumer polls XCom for the producer's result.
    On subsequent attempts (retries), the consumer falls back to running
    the individual model in LOCAL execution mode with model-specific
    ``--select`` targeting. This allows model-level retries without
    re-running the entire dbt build.

Usage:
    Consumer sensors are created automatically by Cosmos when you set
    ``ExecutionMode.WATCHER``. Each dbt model in the graph gets its own
    consumer sensor task. You do not instantiate them directly.
"""

from __future__ import annotations

import logging
from typing import Any

logger = logging.getLogger(__name__)


def get_consumer_sensor_class() -> type:
    """
    Import and return the DbtConsumerWatcherSensor class from Cosmos.

    Returns:
        The DbtConsumerWatcherSensor class.

    Raises:
        ImportError: If astronomer-cosmos >= 1.11 is not installed.
    """
    try:
        from cosmos.operators.watcher import DbtConsumerWatcherSensor

        return DbtConsumerWatcherSensor
    except ImportError as e:
        raise ImportError(
            "DbtConsumerWatcherSensor requires astronomer-cosmos >= 1.11.0. "
            "Install it with: pip install 'astronomer-cosmos>=1.11.0'"
        ) from e


def describe_consumer_behavior() -> dict[str, Any]:
    """
    Return a summary of the consumer sensor's runtime behavior.

    Useful for documentation and debugging.

    Returns:
        Dictionary describing the consumer's polling, deferral,
        retry, and timeout behavior.
    """
    return {
        "description": (
            "Monitors XCom for a single model's completion status from the "
            "producer task. Supports both deferrable (async) and synchronous "
            "polling modes."
        ),
        "polling": {
            "deferrable_mode": (
                "Defers to WatcherTrigger in the Airflow triggerer process. "
                "Frees the worker slot while waiting."
            ),
            "synchronous_mode": (
                "Polls XCom at poke_interval seconds. Holds a worker slot."
            ),
        },
        "defaults": {
            "deferrable": True,
            "poke_interval": 10,
            "timeout": 3600,
            "execution_timeout": "1 hour",
            "producer_task_id": "run_dbt_build",
        },
        "retry_behavior": (
            "On retry, falls back to LOCAL execution mode with --select "
            "targeting only the failed model. This avoids re-running the "
            "entire dbt build."
        ),
        "trigger_rule": (
            "Root consumer tasks use trigger_rule='always' so they can "
            "start polling while the producer is still running."
        ),
    }
