"""Orchestrate dbt staging and quarantine validation."""

import os
import subprocess
from datetime import datetime
from pathlib import Path
from tempfile import TemporaryDirectory

from airflow.decorators import dag, task
from airflow.exceptions import AirflowFailException
from airflow.models.param import Param

from src.common.dbt_runtime import build_dbt_environment
from src.common.environment_config import validate_runtime_environment

ENVIRONMENTS = ("dev", "test", "prod")


def validate_configuration(environment):
    if environment != "dev":
        raise AirflowFailException("Staging and quarantine are development-only.")
    try:
        validate_runtime_environment(environment, os.environ)
    except ValueError as exc:
        raise AirflowFailException(str(exc)) from exc
    profiles = build_dbt_environment(os.environ).get("DBT_PROFILES_DIR", "")
    if not profiles or not (Path(profiles) / "profiles.yml").is_file():
        raise AirflowFailException("dbt profiles.yml not found.")


def execute_dbt(arguments, environment):
    """Execute dbt with validated runtime and isolated artifacts."""
    validate_configuration(environment)
    with TemporaryDirectory(prefix="dbt_staging_") as directory:
        subprocess.run(
            ["dbt", *arguments, "--target", environment],
            cwd="/opt/airflow/dbt/ecommerce",
            env={
                **build_dbt_environment(os.environ),
                "DBT_TARGET_PATH": str(Path(directory) / "target"),
                "DBT_LOG_PATH": str(Path(directory) / "logs"),
            },
            check=True,
            timeout=2400,
        )


@dag(
    dag_id="staging_quarantine",
    start_date=datetime(2026, 11, 1),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    params={
        "environment": Param(
            default="dev",
            type="string",
            enum=["dev", "test", "prod"],
        ),
        "confirm_prod": Param(
            default=False,
            type="boolean",
        ),
    },
    tags=["ecommerce", "staging", "quarantine", "snowflake"],
)
def staging_quarantine():

    @task
    def validate_environment(**context):
        """Validate the selected environment."""

        environment = context["params"]["environment"]

        if environment not in ENVIRONMENTS:
            raise AirflowFailException(f"Unsupported environment: {environment}")

        if environment != "dev":
            raise AirflowFailException(
                "Quarantine upgrades are currently validated only in development."
            )

        validate_configuration(environment)

        print(f"Selected dbt target: {environment}")

        return environment

    @task
    def build_staging_quarantine(environment):
        """Build and test models in dependency order."""

        execute_dbt(
            [
                "build",
                "--select",
                "path:models/intermediate",
                "path:models/staging",
                "path:models/quarantine",
            ],
            environment,
        )

    @task
    def persist_quarantine_records(environment):
        """Persist invalid records from all eight sources."""

        execute_dbt(
            ["run-operation", "merge_all_quarantine"],
            environment,
        )

    environment = validate_environment()

    build = build_staging_quarantine(environment)

    persist = persist_quarantine_records(environment)

    build >> persist


staging_quarantine()
