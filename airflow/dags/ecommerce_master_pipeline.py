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
from croniter import croniter

from src.common.environment_config import validate_runtime_environment
from src.common.master_dag_policy import (
    require_live_execution,
    resolve_master_dag_policy,
    resolve_vendor_feed_config,
)

LOGGER = logging.getLogger(__name__)

PROJECT_DIR = Path("/opt/airflow/project")


def resolve_master_schedule() -> str | None:
    """Resolve the configured schedule without executing workloads."""
    policy = resolve_master_dag_policy(os.environ)

    if policy.schedule is not None and not croniter.is_valid(policy.schedule):
        raise ValueError("MASTER_DAG_CRON contains invalid cron syntax.")

    return policy.schedule


# ---------------------------------------------------------
# Master DAG configuration
# ---------------------------------------------------------


class GuardedTriggerDagRunOperator(TriggerDagRunOperator):
    """Revalidate execution authorization before triggering a child DAG."""

    def execute(self, context):
        """Fail safely before triggering unauthorized workloads."""
        try:
            require_live_execution(os.environ)
            resolve_master_schedule()

            policy = resolve_master_dag_policy(os.environ)

            dag_run = context.get("dag_run")
            run_type = getattr(dag_run, "run_type", None)
            run_type = getattr(run_type, "value", run_type)

            if run_type not in ("manual", "scheduled"):
                raise ValueError("Unsupported Master DAG run type.")

            if run_type == "scheduled" and not policy.schedule_enabled:
                raise ValueError("Scheduled Master DAG execution is disabled.")

            config = context["ti"].xcom_pull(
                task_ids="validate_pipeline_config",
                key="return_value",
            )

            if not isinstance(config, dict):
                raise ValueError("Validated Master DAG configuration is missing.")

            if config.get("environment") != "dev":
                raise ValueError("Master DAG execution is restricted to DEV.")

            if not isinstance(self.conf, dict):
                raise ValueError("Child DAG configuration is missing.")

            if self.conf.get("environment") != config["environment"]:
                raise ValueError("Child DAG environment does not match validated configuration.")

            if self.trigger_dag_id == "bronze_ingestion":
                for field in ("validation_mode", "vendor_feed_date"):
                    if field not in config or field not in self.conf:
                        raise ValueError(f"Missing validated Bronze setting: {field}")

                    if (
                        type(self.conf[field]) is not type(config[field])
                        or self.conf[field] != config[field]
                    ):
                        raise ValueError(f"Bronze configuration mismatch: {field}")

                if self.conf.get("confirm_prod") is not False:
                    raise ValueError("Production confirmation is prohibited.")

            validate_runtime_environment("dev", os.environ)

        except (ValueError, KeyError, TypeError) as exc:
            raise AirflowFailException(str(exc)) from exc

        return super().execute(context)


def report_master_task_failure(context):
    """Log task failure metadata without exposing exception contents."""
    task_instance = context.get("task_instance")
    dag_run = context.get("dag_run")
    exception = context.get("exception")

    LOGGER.error(
        "MASTER_TASK_FAILED dag_id=%s run_id=%s task_id=%s try_number=%s error_type=%s",
        getattr(task_instance, "dag_id", "unknown"),
        getattr(dag_run, "run_id", "unknown"),
        getattr(task_instance, "task_id", "unknown"),
        getattr(task_instance, "try_number", "unknown"),
        type(exception).__name__ if exception is not None else "unknown",
    )


def report_master_dag_failure(context):
    """Log Master DAG failure without exposing sensitive configuration."""
    dag_run = context.get("dag_run")

    LOGGER.error(
        "MASTER_DAG_FAILED dag_id=%s run_id=%s state=%s",
        getattr(dag_run, "dag_id", "unknown"),
        getattr(dag_run, "run_id", "unknown"),
        getattr(dag_run, "state", "unknown"),
    )


@dag(
    dag_id="ecommerce_master_pipeline",
    description=(
        "Orchestrate Bronze ingestion, staging validation, "
        "incremental Silver transformations and Gold KPI processing."
    ),
    start_date=pendulum.datetime(2026, 11, 1, tz="UTC"),
    schedule=resolve_master_schedule(),
    is_paused_upon_creation=True,
    catchup=False,
    max_active_runs=1,
    max_active_tasks=4,
    dagrun_timeout=timedelta(hours=14),
    on_failure_callback=report_master_dag_failure,
    render_template_as_native_obj=True,
    default_args={
        "owner": "airflow",
        "retries": 0,
        "on_failure_callback": report_master_task_failure,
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

        vendor_feed_date = params["vendor_feed_date"]

        if environment != "dev":
            raise AirflowFailException("Master pipeline is currently restricted to development.")

        try:
            require_live_execution(os.environ)
            resolve_master_schedule()

            policy = resolve_master_dag_policy(os.environ)

            dag_run = context.get("dag_run")
            run_type = getattr(dag_run, "run_type", None)
            run_type = getattr(run_type, "value", run_type)

            validation_mode, vendor_feed_date = resolve_vendor_feed_config(
                policy=policy,
                run_type=run_type,
                validation_mode=validation_mode,
                vendor_feed_date=vendor_feed_date,
                data_interval_start=context.get("data_interval_start"),
            )

            validate_runtime_environment(environment, os.environ)
        except ValueError as exc:
            raise AirflowFailException(str(exc)) from exc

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

    trigger_bronze = GuardedTriggerDagRunOperator(
        task_id="trigger_bronze",
        trigger_dag_id="bronze_ingestion",
        trigger_run_id="master__{{ run_id }}__bronze",
        conf={
            "environment": (
                "{{ ti.xcom_pull("
                "task_ids='validate_pipeline_config', "
                "key='return_value')['environment'] "
                "}}"
            ),
            "confirm_prod": False,
            "validation_mode": (
                "{{ ti.xcom_pull("
                "task_ids='validate_pipeline_config', "
                "key='return_value')['validation_mode'] "
                "}}"
            ),
            "vendor_feed_date": (
                "{{ ti.xcom_pull("
                "task_ids='validate_pipeline_config', "
                "key='return_value')['vendor_feed_date'] "
                "}}"
            ),
        },
        wait_for_completion=True,
        poke_interval=30,
        allowed_states=["success"],
        failed_states=["failed"],
        retries=0,
        reset_dag_run=False,
        deferrable=False,
        execution_timeout=timedelta(hours=3),
    )

    # -----------------------------------------------------
    # Task 3: Staging and quarantine
    # -----------------------------------------------------

    trigger_staging = GuardedTriggerDagRunOperator(
        task_id="trigger_staging",
        trigger_dag_id="staging_quarantine",
        trigger_run_id="master__{{ run_id }}__staging",
        conf={
            "environment": (
                "{{ ti.xcom_pull("
                "task_ids='validate_pipeline_config', "
                "key='return_value')['environment'] "
                "}}"
            ),
            "confirm_prod": False,
        },
        wait_for_completion=True,
        poke_interval=30,
        allowed_states=["success"],
        failed_states=["failed"],
        retries=0,
        reset_dag_run=False,
        deferrable=False,
        execution_timeout=timedelta(hours=3),
    )

    # -----------------------------------------------------
    # Task 4: Silver transformations
    # -----------------------------------------------------

    trigger_silver = GuardedTriggerDagRunOperator(
        task_id="trigger_silver",
        trigger_dag_id="silver_transformation",
        trigger_run_id="master__{{ run_id }}__silver",
        conf={
            "environment": (
                "{{ ti.xcom_pull("
                "task_ids='validate_pipeline_config', "
                "key='return_value')['environment'] "
                "}}"
            ),
        },
        wait_for_completion=True,
        poke_interval=30,
        allowed_states=["success"],
        failed_states=["failed"],
        retries=0,
        reset_dag_run=False,
        deferrable=False,
        execution_timeout=timedelta(hours=4, minutes=30),
    )

    # -----------------------------------------------------
    # Task 5: Gold KPI transformations
    # -----------------------------------------------------

    trigger_gold = GuardedTriggerDagRunOperator(
        task_id="trigger_gold",
        trigger_dag_id="gold_transformation",
        trigger_run_id="master__{{ run_id }}__gold",
        conf={
            "environment": (
                "{{ ti.xcom_pull("
                "task_ids='validate_pipeline_config', "
                "key='return_value')['environment'] "
                "}}"
            ),
        },
        wait_for_completion=True,
        poke_interval=30,
        allowed_states=["success"],
        failed_states=["failed"],
        retries=0,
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
