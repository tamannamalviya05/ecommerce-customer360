"""Orchestrate Gold layer KPI transformations and data quality checks."""

import logging
import os
import subprocess
from datetime import timedelta
from pathlib import Path
from tempfile import TemporaryDirectory

import pendulum
from airflow.decorators import dag, task

LOGGER = logging.getLogger(__name__)

DBT_PROJECT_DIR = Path("/opt/airflow/dbt/ecommerce")
DBT_PROFILES_DIR = Path("/opt/airflow/.dbt")
DBT_TARGET = "dev"

GOLD_MODELS = (
    "gold_conversion_rate",
    "gold_cart_abandonment",
    "gold_average_order_value",
    "gold_customer_lifetime_value",
    "gold_customer_churn_risk",
)

SILVER_MODELS = (
    "dim_customer",
    "fact_order",
    "fact_payment",
    "fact_clickstream",
)

DEFAULT_ARGS = {
    "owner": "data_engineering",
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
    "execution_timeout": timedelta(minutes=45),
}


def run_dbt(*args: str) -> None:
    """Execute a dbt command and propagate failures to Airflow."""
    env = os.environ.copy()

    env["DBT_PROFILES_DIR"] = str(DBT_PROFILES_DIR)

    if env.get("SNOWFLAKE_PASSWORD"):
        env.setdefault(
            "DBT_ENV_SECRET_SNOWFLAKE_PASSWORD",
            env["SNOWFLAKE_PASSWORD"],
        )

    with (
        TemporaryDirectory(prefix="dbt_target_gold_") as target_dir,
        TemporaryDirectory(prefix="dbt_logs_gold_") as log_dir,
    ):
        env["DBT_TARGET_PATH"] = target_dir
        env["DBT_LOG_PATH"] = log_dir

        command = [
            "dbt",
            *args,
            "--target",
            DBT_TARGET,
        ]

        LOGGER.info("Executing dbt command: %s", " ".join(command))

        subprocess.run(
            command,
            cwd=DBT_PROJECT_DIR,
            env=env,
            check=True,
            timeout=2400,
        )

        LOGGER.info("dbt command completed successfully.")


@dag(
    dag_id="gold_transformation",
    description="Build and validate Gold customer KPI models",
    default_args=DEFAULT_ARGS,
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    tags=["ecommerce", "gold", "dbt", "kpi"],
)
def gold_transformation():
    """Define the Gold transformation workflow."""

    @task
    def validate_environment() -> None:
        """Validate dbt configuration and Snowflake connectivity."""
        project_file = DBT_PROJECT_DIR / "dbt_project.yml"
        profiles_file = DBT_PROFILES_DIR / "profiles.yml"

        if not project_file.is_file():
            msg = f"dbt project file not found: {project_file}"
            raise FileNotFoundError(msg)

        if not profiles_file.is_file():
            msg = f"dbt profiles file not found: {profiles_file}"
            raise FileNotFoundError(msg)

        run_dbt("debug")

        LOGGER.info("Gold environment validation completed.")

    @task
    def validate_silver() -> None:
        """Validate required upstream Silver models."""
        for model in SILVER_MODELS:
            LOGGER.info("Validating Silver model: %s", model)

            run_dbt(
                "show",
                "--select",
                model,
                "--limit",
                "1",
            )

        LOGGER.info("Required Silver models are accessible.")

    @task
    def build_gold_kpis() -> None:
        """Build the five approved Gold KPI models."""
        run_dbt(
            "run",
            "--select",
            *GOLD_MODELS,
        )

        LOGGER.info("All Gold KPI models built successfully.")

    @task
    def gold_quality_gate() -> None:
        """Execute all associated Gold data quality tests."""
        run_dbt(
            "test",
            "--select",
            *GOLD_MODELS,
        )

        LOGGER.info("Gold data quality gate passed.")

    @task
    def reconcile_gold() -> None:
        """Check that Gold tables contain records."""
        for model in GOLD_MODELS:
            LOGGER.info("Checking Gold model: %s", model)

            query = (
                "SELECT COUNT(*) AS total_records "
                f"FROM {{{{ ref('{model}') }}}} "
                "HAVING COUNT(*) > 0"
            )

            run_dbt(
                "show",
                "--inline",
                query,
            )

            assertion = (
                "SELECT 1 / IFF(COUNT(*) > 0, 1, 0) "
                "AS validation_passed "
                f"FROM {{{{ ref('{model}') }}}}"
            )

            run_dbt(
                "show",
                "--inline",
                assertion,
            )

        LOGGER.info("All Gold tables contain records.")

    @task
    def gold_success() -> None:
        """Confirm successful Gold layer processing."""
        LOGGER.info("Gold transformation completed successfully.")

        LOGGER.info(
            "Successfully processed %s Gold KPI models.",
            len(GOLD_MODELS),
        )

        for model in GOLD_MODELS:
            LOGGER.info("Completed model: %s", model)

    (
        validate_environment()
        >> validate_silver()
        >> build_gold_kpis()
        >> gold_quality_gate()
        >> reconcile_gold()
        >> gold_success()
    )


gold_dag = gold_transformation()
