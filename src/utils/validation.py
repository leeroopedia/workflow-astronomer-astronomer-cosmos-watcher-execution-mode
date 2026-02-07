"""
Validation utilities for Watcher execution mode configuration.

Provides pre-flight checks to verify that all prerequisites are met
before attempting to run a Watcher mode DAG. Catches common
misconfigurations early with actionable error messages.

Usage:
    from src.utils.validation import validate_environment, validate_config

    validate_environment()
    validate_config("config/default.yaml")
"""

from __future__ import annotations

import importlib
import logging
import shutil
from pathlib import Path
from typing import Any

logger = logging.getLogger(__name__)


class ValidationError(Exception):
    """Raised when a validation check fails."""


def validate_cosmos_version(min_version: str = "1.11.0") -> dict[str, Any]:
    """
    Check that astronomer-cosmos is installed at the required version.

    Args:
        min_version: Minimum required version string.

    Returns:
        Dictionary with installed_version and meets_requirement.

    Raises:
        ValidationError: If cosmos is not installed or version is too old.
    """
    try:
        import cosmos

        installed = getattr(cosmos, "__version__", "unknown")
    except ImportError:
        raise ValidationError(
            f"astronomer-cosmos is not installed. "
            f"Install it with: pip install 'astronomer-cosmos>={min_version}'"
        )

    if installed == "unknown":
        logger.warning(
            "Could not determine astronomer-cosmos version. "
            "Watcher mode requires >= %s.",
            min_version,
        )
        return {"installed_version": installed, "meets_requirement": None}

    from packaging.version import Version

    if Version(installed) < Version(min_version):
        raise ValidationError(
            f"astronomer-cosmos {installed} is installed but Watcher mode "
            f"requires >= {min_version}. Upgrade with: "
            f"pip install 'astronomer-cosmos>={min_version}'"
        )

    logger.info("astronomer-cosmos %s meets minimum requirement %s", installed, min_version)
    return {"installed_version": installed, "meets_requirement": True}


def validate_dbt_installation() -> dict[str, Any]:
    """
    Check that dbt is available in the environment.

    Returns:
        Dictionary with dbt_path and dbt_found.

    Raises:
        ValidationError: If dbt CLI is not found.
    """
    dbt_path = shutil.which("dbt")
    if dbt_path is None:
        raise ValidationError(
            "dbt CLI not found on PATH. Install a dbt adapter, e.g.: "
            "pip install dbt-postgres"
        )

    logger.info("dbt found at %s", dbt_path)
    return {"dbt_path": dbt_path, "dbt_found": True}


def validate_dbt_runner_available() -> bool:
    """
    Check whether the dbt Runner API (in-process) is available.

    The DBT_RUNNER invocation mode requires dbt.cli.main.dbtRunner.
    This is available in dbt-core >= 1.5.0.

    Returns:
        True if dbtRunner is importable, False otherwise.
    """
    try:
        importlib.import_module("dbt.cli.main")
        logger.info("dbt Runner API (dbt.cli.main.dbtRunner) is available")
        return True
    except ImportError:
        logger.warning(
            "dbt Runner API not available. InvocationMode.DBT_RUNNER "
            "will not work. Use InvocationMode.SUBPROCESS instead."
        )
        return False


def validate_project_path(project_path: str | Path) -> dict[str, Any]:
    """
    Validate that a dbt project directory exists and contains expected files.

    Args:
        project_path: Path to the dbt project.

    Returns:
        Dictionary with path, exists, has_dbt_project_yml, and has_models.

    Raises:
        ValidationError: If the path does not exist or has no dbt_project.yml.
    """
    project_path = Path(project_path)

    if not project_path.exists():
        raise ValidationError(f"dbt project path does not exist: {project_path}")

    has_project_yml = (project_path / "dbt_project.yml").exists()
    has_models = (project_path / "models").exists()

    if not has_project_yml:
        raise ValidationError(
            f"No dbt_project.yml found in {project_path}. "
            "Ensure the path points to a valid dbt project root."
        )

    result = {
        "path": str(project_path),
        "exists": True,
        "has_dbt_project_yml": has_project_yml,
        "has_models": has_models,
    }

    if not has_models:
        logger.warning("No 'models/' directory found in %s", project_path)

    return result


def validate_config(config_path: str | Path) -> dict[str, Any]:
    """
    Validate a configuration file can be loaded and has valid settings.

    Args:
        config_path: Path to the YAML configuration file.

    Returns:
        Dictionary with config_path, valid, and execution_mode.

    Raises:
        ValidationError: If the config is invalid.
    """
    from src.config.loader import load_config

    config = load_config(config_path)

    if config.execution.execution_mode != "watcher":
        raise ValidationError(
            f"execution_mode is '{config.execution.execution_mode}' but must be "
            "'watcher' for this workflow. Update config/default.yaml."
        )

    if config.execution.invocation_mode not in ("dbt_runner", "subprocess"):
        raise ValidationError(
            f"invocation_mode '{config.execution.invocation_mode}' is not valid. "
            "Must be 'dbt_runner' or 'subprocess'."
        )

    return {
        "config_path": str(config_path),
        "valid": True,
        "execution_mode": config.execution.execution_mode,
    }


def validate_environment(config_path: str | Path = "config/default.yaml") -> dict[str, list[str]]:
    """
    Run all validation checks and report results.

    Args:
        config_path: Path to the configuration file.

    Returns:
        Dictionary with 'passed' and 'warnings' lists.
    """
    passed: list[str] = []
    warnings: list[str] = []

    # Check dbt
    try:
        validate_dbt_installation()
        passed.append("dbt CLI found")
    except ValidationError as e:
        warnings.append(str(e))

    # Check dbt Runner
    if validate_dbt_runner_available():
        passed.append("dbt Runner API available")
    else:
        warnings.append("dbt Runner API not available (DBT_RUNNER mode won't work)")

    # Check cosmos
    try:
        validate_cosmos_version()
        passed.append("astronomer-cosmos version OK")
    except (ValidationError, ImportError) as e:
        warnings.append(str(e))

    # Check config
    try:
        validate_config(config_path)
        passed.append("Configuration valid")
    except (ValidationError, FileNotFoundError) as e:
        warnings.append(str(e))

    return {"passed": passed, "warnings": warnings}
