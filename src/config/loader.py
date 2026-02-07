"""
Configuration loader for Watcher execution mode.

Reads a YAML configuration file and produces Cosmos configuration objects
(ProjectConfig, ProfileConfig, ExecutionConfig, RenderConfig) ready for
use with DbtDag or DbtTaskGroup.

Usage:
    from src.config.loader import load_config

    config = load_config("config/default.yaml")
    project_config = config.build_project_config()
    execution_config = config.build_execution_config()
"""

from __future__ import annotations

import logging
from dataclasses import dataclass, field
from datetime import timedelta
from pathlib import Path
from typing import Any

import yaml

logger = logging.getLogger(__name__)


@dataclass
class DagSettings:
    """Airflow DAG-level settings."""

    dag_id: str = "watcher_dbt_dag"
    schedule: str | None = "@daily"
    catchup: bool = False
    max_active_runs: int = 1
    tags: list[str] = field(default_factory=lambda: ["dbt", "cosmos", "watcher"])


@dataclass
class ProjectSettings:
    """dbt project path and variable settings."""

    dbt_project_path: str = "/usr/local/airflow/dags/dbt/my_project"
    manifest_path: str | None = None
    env_vars: dict[str, str] = field(default_factory=dict)
    dbt_vars: dict[str, str] = field(default_factory=dict)
    partial_parse: bool = True


@dataclass
class ProfileSettings:
    """dbt profile and connection settings."""

    profile_name: str = "default"
    target_name: str = "dev"
    conn_id: str | None = "airflow_db"
    profiles_yml_filepath: str | None = None


@dataclass
class ExecutionSettings:
    """Execution mode and invocation settings."""

    execution_mode: str = "watcher"
    invocation_mode: str = "dbt_runner"
    dbt_executable_path: str = "dbt"


@dataclass
class RenderSettings:
    """Node selection and rendering settings."""

    select: list[str] = field(default_factory=list)
    exclude: list[str] = field(default_factory=list)
    load_method: str = "automatic"
    test_behavior: str = "after_each"


@dataclass
class OperatorSettings:
    """Operator arguments for producer and consumer tasks."""

    install_deps: bool = True
    deferrable: bool = True
    execution_timeout_seconds: int = 3600
    poke_interval: int = 10
    timeout: int = 3600


@dataclass
class WatcherConfig:
    """
    Top-level configuration container for Watcher execution mode.

    Holds all settings required to build a DbtDag or DbtTaskGroup
    with ExecutionMode.WATCHER.
    """

    dag: DagSettings = field(default_factory=DagSettings)
    project: ProjectSettings = field(default_factory=ProjectSettings)
    profile: ProfileSettings = field(default_factory=ProfileSettings)
    execution: ExecutionSettings = field(default_factory=ExecutionSettings)
    render: RenderSettings = field(default_factory=RenderSettings)
    operator: OperatorSettings = field(default_factory=OperatorSettings)

    def build_project_config(self) -> Any:
        """
        Build a Cosmos ProjectConfig from the loaded settings.

        Returns:
            cosmos.config.ProjectConfig instance.
        """
        from cosmos.config import ProjectConfig

        kwargs: dict[str, Any] = {
            "dbt_project_path": self.project.dbt_project_path,
            "partial_parse": self.project.partial_parse,
        }
        if self.project.manifest_path:
            kwargs["manifest_path"] = self.project.manifest_path
        if self.project.env_vars:
            kwargs["env_vars"] = self.project.env_vars
        if self.project.dbt_vars:
            kwargs["dbt_vars"] = self.project.dbt_vars

        return ProjectConfig(**kwargs)

    def build_profile_config(self) -> Any:
        """
        Build a Cosmos ProfileConfig from the loaded settings.

        If conn_id is provided, uses automatic profile mapping via
        PostgresUserPasswordProfileMapping. If profiles_yml_filepath
        is set, uses a static profiles.yml file instead.

        Returns:
            cosmos.config.ProfileConfig instance.
        """
        from cosmos.config import ProfileConfig

        kwargs: dict[str, Any] = {
            "profile_name": self.profile.profile_name,
            "target_name": self.profile.target_name,
        }

        if self.profile.profiles_yml_filepath:
            kwargs["profiles_yml_filepath"] = Path(self.profile.profiles_yml_filepath)
        elif self.profile.conn_id:
            from cosmos.profiles.postgres.user_pass import (
                PostgresUserPasswordProfileMapping,
            )

            kwargs["profile_mapping"] = PostgresUserPasswordProfileMapping(
                conn_id=self.profile.conn_id
            )

        return ProfileConfig(**kwargs)

    def build_execution_config(self) -> Any:
        """
        Build a Cosmos ExecutionConfig with ExecutionMode.WATCHER.

        Returns:
            cosmos.config.ExecutionConfig instance with watcher mode enabled.
        """
        from cosmos.config import ExecutionConfig
        from cosmos.constants import ExecutionMode, InvocationMode

        mode_map = {
            "watcher": ExecutionMode.WATCHER,
            "local": ExecutionMode.LOCAL,
        }
        invocation_map = {
            "dbt_runner": InvocationMode.DBT_RUNNER,
            "subprocess": InvocationMode.SUBPROCESS,
        }

        return ExecutionConfig(
            execution_mode=mode_map.get(
                self.execution.execution_mode, ExecutionMode.WATCHER
            ),
            invocation_mode=invocation_map.get(self.execution.invocation_mode),
            dbt_executable_path=self.execution.dbt_executable_path,
        )

    def build_render_config(self) -> Any:
        """
        Build a Cosmos RenderConfig from the loaded settings.

        Returns:
            cosmos.config.RenderConfig instance.
        """
        from cosmos.config import RenderConfig
        from cosmos.constants import LoadMode, TestBehavior

        behavior_map = {
            "after_each": TestBehavior.AFTER_EACH,
            "after_all": TestBehavior.AFTER_ALL,
            "none": TestBehavior.NONE,
            "build": TestBehavior.BUILD,
        }
        load_map = {
            "automatic": LoadMode.AUTOMATIC,
            "dbt_ls": LoadMode.DBT_LS,
            "dbt_manifest": LoadMode.DBT_MANIFEST,
            "custom": LoadMode.CUSTOM,
        }

        kwargs: dict[str, Any] = {}
        if self.render.select:
            kwargs["select"] = self.render.select
        if self.render.exclude:
            kwargs["exclude"] = self.render.exclude
        if self.render.test_behavior:
            kwargs["test_behavior"] = behavior_map.get(
                self.render.test_behavior, TestBehavior.AFTER_EACH
            )
        if self.render.load_method:
            kwargs["load_method"] = load_map.get(
                self.render.load_method, LoadMode.AUTOMATIC
            )

        return RenderConfig(**kwargs)

    def build_operator_args(self) -> dict[str, Any]:
        """
        Build the operator_args dict passed to DbtDag/DbtTaskGroup.

        Returns:
            Dictionary of operator arguments including install_deps,
            deferrable, execution_timeout, poke_interval, and timeout.
        """
        return {
            "install_deps": self.operator.install_deps,
            "deferrable": self.operator.deferrable,
            "execution_timeout": timedelta(
                seconds=self.operator.execution_timeout_seconds
            ),
            "poke_interval": self.operator.poke_interval,
            "timeout": self.operator.timeout,
        }


def load_config(config_path: str | Path) -> WatcherConfig:
    """
    Load a WatcherConfig from a YAML file.

    Args:
        config_path: Path to the YAML configuration file.

    Returns:
        WatcherConfig instance with all settings populated.

    Raises:
        FileNotFoundError: If the config file does not exist.
        yaml.YAMLError: If the YAML is malformed.
    """
    config_path = Path(config_path)
    if not config_path.exists():
        raise FileNotFoundError(f"Configuration file not found: {config_path}")

    logger.info("Loading configuration from %s", config_path)

    with open(config_path) as f:
        raw = yaml.safe_load(f) or {}

    config = WatcherConfig(
        dag=DagSettings(**raw.get("dag", {})),
        project=ProjectSettings(**raw.get("project", {})),
        profile=ProfileSettings(**raw.get("profile", {})),
        execution=ExecutionSettings(**raw.get("execution", {})),
        render=RenderSettings(**raw.get("render", {})),
        operator=OperatorSettings(**raw.get("operator", {})),
    )

    logger.info(
        "Configuration loaded: execution_mode=%s, invocation_mode=%s",
        config.execution.execution_mode,
        config.execution.invocation_mode,
    )

    return config
