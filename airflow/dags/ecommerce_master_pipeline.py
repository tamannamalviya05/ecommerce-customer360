"""Orchestrate the E-commerce medallion data pipeline."""

import logging
import os
from datetime import date, timedelta
from pathlib import Path

import pendulum
from airflow.decorators import dag, task
from airflow.exceptions import AirflowFailException
from airflow.models.param import Param
from airflow.operators.empty import EmptyOperator
from airflow.operators.trigger_dagrun import TriggerDagRunOperator

from src.common.environment_config import validate_runtime_environment

LOGGER = logging.getLogger(__name__)

PROJECT_DIR = Path("/opt/airflow/project")


# ---------------------------------------------------------
# Master DAG configuration
# ---------------------------------------------------------


@dag(
    dag_id="ecommerce_master_pipeline",
    description=(
        "Orchestrate Bronze ingestion, staging validation, "
        "incremental Silver transformations and Gold KPI processing."
    ),
    start_date=pendulum.datetime(2026, 11, 1, tz="UTC"),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    max_active_tasks=4,
    dagrun_timeout=timedelta(hours=12),
    render_template_as_native_obj=True,
    default_args={
        "owner": "airflow",
        "retries": 0,
    },
    params={
        "environment": Param(
            default="dev",
            type="string",
            enum=["dev"],
        ),
        "validation_mode": Param(
            default=True,
            type="boolean",
        ),
        "vendor_feed_date": Param(
            default="",
            type="string",
        ),
    },
    tags=[
        "ecommerce",
        "master",
        "orchestration",
        "bronze",
        "staging",
        "silver",
        "gold",
        "snowflake",
    ],
)
def ecommerce_master_pipeline():

    start = EmptyOperator(task_id="start")

    # -----------------------------------------------------
    # Task 1: Validate pipeline configuration
    # -----------------------------------------------------

    @task
    def validate_pipeline_config(**context):

        params = context["params"]

        environment = params["environment"]

        validation_mode = params["validation_mode"]

        vendor_feed_date = params["vendor_feed_date"].strip()

        if environment != "dev":
            raise AirflowFailException("Master pipeline is currently restricted to development.")

        try:
            validate_runtime_environment(environment, os.environ)
        except ValueError as exc:
            raise AirflowFailException(str(exc)) from exc

        if not isinstance(validation_mode, bool):
            raise AirflowFailException("validation_mode must be a boolean.")

        if not validation_mode:
            if not vendor_feed_date:
                raise AirflowFailException("vendor_feed_date is required for live ingestion.")

            try:
                parsed_date = date.fromisoformat(vendor_feed_date)

            except ValueError as error:
                raise AirflowFailException("vendor_feed_date must use YYYY-MM-DD.") from error

            vendor_file = (
                PROJECT_DIR
                / "data"
                / "vendor"
                / "feeds"
                / (f"vendor_catalog_{parsed_date.isoformat()}.json")
            )

            if not vendor_file.is_file():
                raise AirflowFailException(f"Vendor feed not found: {vendor_file}")

            LOGGER.info(
                "Vendor feed validated: %s",
                vendor_file,
            )

        LOGGER.info(
            "Environment: %s",
            environment,
        )

        LOGGER.info(
            "Validation mode: %s",
            validation_mode,
        )

        if validation_mode:
            LOGGER.info("Bronze API ingestion and physical loading will be bypassed or dry-run.")

            LOGGER.info("Staging, Silver and Gold will process existing Snowflake data normally.")

        return {
            "environment": environment,
            "validation_mode": validation_mode,
            "vendor_feed_date": vendor_feed_date,
        }

    configuration = validate_pipeline_config()

    # -----------------------------------------------------
    # Task 2: Bronze ingestion
    # -----------------------------------------------------

    trigger_bronze = TriggerDagRunOperator(
        task_id="trigger_bronze",
        trigger_dag_id="bronze_ingestion",
        trigger_run_id="master__{{ run_id }}__bronze",
        conf={
            "environment": "{{ params.environment }}",
            "confirm_prod": False,
            "validation_mode": "{{ params.validation_mode }}",
            "vendor_feed_date": "{{ params.vendor_feed_date }}",
        },
        wait_for_completion=True,
        poke_interval=30,
        allowed_states=["success"],
        failed_states=["failed"],
        reset_dag_run=False,
        deferrable=False,
        execution_timeout=timedelta(hours=3),
    )

    # -----------------------------------------------------
    # Task 3: Staging and quarantine
    # -----------------------------------------------------

    trigger_staging = TriggerDagRunOperator(
        task_id="trigger_staging",
        trigger_dag_id="staging_quarantine",
        trigger_run_id="master__{{ run_id }}__staging",
        conf={
            "environment": "{{ params.environment }}",
            "confirm_prod": False,
        },
        wait_for_completion=True,
        poke_interval=30,
        allowed_states=["success"],
        failed_states=["failed"],
        reset_dag_run=False,
        deferrable=False,
        execution_timeout=timedelta(hours=3),
    )

    # -----------------------------------------------------
    # Task 4: Silver transformations
    # -----------------------------------------------------

    trigger_silver = TriggerDagRunOperator(
        task_id="trigger_silver",
        trigger_dag_id="silver_transformation",
        trigger_run_id="master__{{ run_id }}__silver",
        conf={
            "environment": "{{ params.environment }}",
        },
        wait_for_completion=True,
        poke_interval=30,
        allowed_states=["success"],
        failed_states=["failed"],
        reset_dag_run=False,
        deferrable=False,
        execution_timeout=timedelta(hours=4),
    )

    # -----------------------------------------------------
    # Task 5: Gold KPI transformations
    # -----------------------------------------------------

    trigger_gold = TriggerDagRunOperator(
        task_id="trigger_gold",
        trigger_dag_id="gold_transformation",
        trigger_run_id="master__{{ run_id }}__gold",
        conf={
            "environment": "{{ params.environment }}",
        },
        wait_for_completion=True,
        poke_interval=30,
        allowed_states=["success"],
        failed_states=["failed"],
        reset_dag_run=False,
        deferrable=False,
        execution_timeout=timedelta(hours=2),
    )

    # -----------------------------------------------------
    # Task 6: Pipeline completion
    # -----------------------------------------------------

    @task
    def pipeline_success(config):

        LOGGER.info("E-commerce master pipeline completed.")

        LOGGER.info(
            "Environment: %s",
            config["environment"],
        )

        LOGGER.info(
            "Bronze validation mode: %s",
            config["validation_mode"],
        )

        LOGGER.info("Bronze DAG: SUCCESS")

        LOGGER.info("Staging DAG: SUCCESS")

        LOGGER.info("Silver DAG: SUCCESS")

        LOGGER.info("Gold DAG: SUCCESS")

        LOGGER.info("All five Gold KPI models are ready for downstream consumption.")

        return {
            "status": "success",
            "environment": config["environment"],
            "validation_mode": config["validation_mode"],
            "completed_layers": [
                "bronze",
                "staging",
                "silver",
                "gold",
            ],
        }

    success = pipeline_success(configuration)

    # -----------------------------------------------------
    # Task dependencies
    # -----------------------------------------------------

    (
        start
        >> configuration
        >> trigger_bronze
        >> trigger_staging
        >> trigger_silver
        >> trigger_gold
        >> success
    )


ecommerce_master_pipeline()
