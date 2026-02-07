#!/usr/bin/env python3
"""
Run a Watcher-mode dbt DAG using Cosmos configuration.

Loads configuration from a YAML file and builds a DbtDag with
ExecutionMode.WATCHER. This script demonstrates the programmatic
setup of all Cosmos configuration objects.

Usage:
    python scripts/run_watcher_dag.py --config config/default.yaml
    python scripts/run_watcher_dag.py --config config/default.yaml --dry-run
    python scripts/run_watcher_dag.py --help
"""

from __future__ import annotations

import argparse
import logging
import sys
from pathlib import Path

# Ensure project root is on the path
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger(__name__)


def build_dag_from_config(config_path: str) -> object:
    """
    Build a DbtDag from a YAML configuration file.

    Args:
        config_path: Path to the YAML configuration file.

    Returns:
        A DbtDag instance configured for Watcher execution mode.
    """
    from datetime import datetime

    from cosmos import DbtDag

    from src.config.loader import load_config

    config = load_config(config_path)

    dag = DbtDag(
        dag_id=config.dag.dag_id,
        start_date=datetime(2024, 1, 1),
        schedule=config.dag.schedule,
        catchup=config.dag.catchup,
        max_active_runs=config.dag.max_active_runs,
        tags=config.dag.tags,
        project_config=config.build_project_config(),
        profile_config=config.build_profile_config(),
        execution_config=config.build_execution_config(),
        render_config=config.build_render_config(),
        operator_args=config.build_operator_args(),
    )

    return dag


def print_dag_structure(config_path: str) -> None:
    """
    Print the configuration that would be used without building the DAG.

    Args:
        config_path: Path to the YAML configuration file.
    """
    from src.config.loader import load_config

    config = load_config(config_path)

    print("\n=== Watcher Execution Mode Configuration ===\n")
    print(f"  DAG ID:           {config.dag.dag_id}")
    print(f"  Schedule:         {config.dag.schedule}")
    print(f"  Execution Mode:   {config.execution.execution_mode}")
    print(f"  Invocation Mode:  {config.execution.invocation_mode}")
    print(f"  dbt Project:      {config.project.dbt_project_path}")
    print(f"  Profile:          {config.profile.profile_name}/{config.profile.target_name}")
    print(f"  Connection ID:    {config.profile.conn_id}")
    print(f"  Deferrable:       {config.operator.deferrable}")
    print(f"  Poke Interval:    {config.operator.poke_interval}s")
    print(f"  Timeout:          {config.operator.timeout}s")
    print(f"  Select:           {config.render.select or '(all models)'}")
    print(f"  Exclude:          {config.render.exclude or '(none)'}")
    print(f"  Test Behavior:    {config.render.test_behavior}")
    print(f"  Load Method:      {config.render.load_method}")

    print("\n=== DAG Structure (Watcher Pattern) ===\n")
    print("  [run_dbt_build]          <- Producer: single dbt build")
    print("       |")
    print("       +-- [model_1]       <- Consumer: polls XCom for model_1 status")
    print("       +-- [model_2]       <- Consumer: polls XCom for model_2 status")
    print("       +-- [model_3]       <- Consumer: polls XCom for model_3 status")
    print("       +-- [test_1]        <- Consumer: polls XCom for test_1 status")
    print("       +-- ...")
    print()
    print("  Producer runs once. Consumers watch for their model's result.")
    print("  If deferrable=True, consumers use the Airflow triggerer (async).")
    print()


def main() -> None:
    parser = argparse.ArgumentParser(
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument(
        "--config",
        type=str,
        default="config/default.yaml",
        help="Path to the YAML configuration file (default: config/default.yaml)",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Print the configuration without building the DAG",
    )
    args = parser.parse_args()

    if args.dry_run:
        logger.info("Dry run: printing configuration from %s", args.config)
        print_dag_structure(args.config)
        return

    logger.info("Building Watcher DAG from %s", args.config)
    dag = build_dag_from_config(args.config)
    logger.info("DAG '%s' built successfully with Watcher execution mode", getattr(dag, "dag_id", "unknown"))
    logger.info("Deploy this DAG to your Airflow dags/ directory to run it.")


if __name__ == "__main__":
    main()
