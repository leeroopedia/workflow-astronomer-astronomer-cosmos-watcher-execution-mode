"""Tests for the configuration loader."""

from __future__ import annotations

import tempfile
from pathlib import Path

import pytest
import yaml

from src.config.loader import (
    DagSettings,
    ExecutionSettings,
    OperatorSettings,
    ProfileSettings,
    ProjectSettings,
    RenderSettings,
    WatcherConfig,
    load_config,
)


@pytest.fixture
def sample_config_path(tmp_path: Path) -> Path:
    """Create a temporary config file for testing."""
    config = {
        "dag": {
            "dag_id": "test_watcher_dag",
            "schedule": "@hourly",
            "catchup": False,
        },
        "project": {
            "dbt_project_path": "/tmp/test_project",
        },
        "profile": {
            "profile_name": "test_profile",
            "target_name": "test",
            "conn_id": "test_conn",
        },
        "execution": {
            "execution_mode": "watcher",
            "invocation_mode": "dbt_runner",
        },
        "render": {
            "select": ["path:models/staging"],
            "exclude": ["tag:deprecated"],
        },
        "operator": {
            "deferrable": True,
            "poke_interval": 5,
        },
    }
    config_path = tmp_path / "test_config.yaml"
    with open(config_path, "w") as f:
        yaml.dump(config, f)
    return config_path


def test_load_config(sample_config_path: Path) -> None:
    """Test loading a valid configuration file."""
    config = load_config(sample_config_path)

    assert config.dag.dag_id == "test_watcher_dag"
    assert config.dag.schedule == "@hourly"
    assert config.project.dbt_project_path == "/tmp/test_project"
    assert config.profile.profile_name == "test_profile"
    assert config.execution.execution_mode == "watcher"
    assert config.execution.invocation_mode == "dbt_runner"
    assert config.render.select == ["path:models/staging"]
    assert config.render.exclude == ["tag:deprecated"]
    assert config.operator.deferrable is True
    assert config.operator.poke_interval == 5


def test_load_config_file_not_found() -> None:
    """Test loading a nonexistent config raises FileNotFoundError."""
    with pytest.raises(FileNotFoundError, match="Configuration file not found"):
        load_config("/nonexistent/path/config.yaml")


def test_load_config_defaults(tmp_path: Path) -> None:
    """Test that missing sections use defaults."""
    config_path = tmp_path / "minimal.yaml"
    with open(config_path, "w") as f:
        yaml.dump({}, f)

    config = load_config(config_path)

    assert config.dag.dag_id == "watcher_dbt_dag"
    assert config.execution.execution_mode == "watcher"
    assert config.operator.deferrable is True


def test_watcher_config_build_operator_args() -> None:
    """Test building operator_args from config."""
    config = WatcherConfig(
        operator=OperatorSettings(
            install_deps=True,
            deferrable=True,
            execution_timeout_seconds=7200,
            poke_interval=15,
            timeout=1800,
        )
    )
    args = config.build_operator_args()

    assert args["install_deps"] is True
    assert args["deferrable"] is True
    assert args["poke_interval"] == 15
    assert args["timeout"] == 1800
    assert args["execution_timeout"].total_seconds() == 7200


def test_dag_settings_defaults() -> None:
    """Test DagSettings default values."""
    settings = DagSettings()
    assert settings.dag_id == "watcher_dbt_dag"
    assert settings.schedule == "@daily"
    assert settings.catchup is False


def test_execution_settings_defaults() -> None:
    """Test ExecutionSettings default values."""
    settings = ExecutionSettings()
    assert settings.execution_mode == "watcher"
    assert settings.invocation_mode == "dbt_runner"
