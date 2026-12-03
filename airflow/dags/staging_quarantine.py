"""Orchestrate dbt staging and quarantine validation."""

import os
import subprocess
from datetime import datetime

from airflow.decorators import dag, task
from airflow.exceptions import AirflowFailException
from airflow.models.param import Param

ENVIRONMENTS = ("dev", "test", "prod")


def execute_dbt(arguments, environment):
    """Execute dbt against the selected environment."""

    subprocess.run(
        ["dbt", *arguments, "--target", environment],
        cwd="/opt/airflow/dbt/ecommerce",
        env={
            **os.environ,
            "DBT_ENV_SECRET_SNOWFLAKE_PASSWORD": os.environ["SNOWFLAKE_PASSWORD"],
            "DBT_PROFILES_DIR": "/opt/airflow/.dbt",
            "DBT_TARGET_PATH": f"/tmp/dbt_target_{environment}",
            "DBT_LOG_PATH": f"/tmp/dbt_logs_{environment}",
        },
        check=True,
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
