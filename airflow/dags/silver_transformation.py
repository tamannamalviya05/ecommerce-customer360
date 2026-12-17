
"""Orchestrate incremental Silver transformations and quality validation."""

import json
import logging
import os
import subprocess
import tempfile

from datetime import timedelta
from pathlib import Path

import pendulum

from airflow.decorators import dag, task
from airflow.exceptions import AirflowFailException
from airflow.models.param import Param
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import get_current_context


LOGGER = logging.getLogger(__name__)


# ---------------------------------------------------------
# Project configuration
# ---------------------------------------------------------

DBT_PROJECT_DIR = Path("/opt/airflow/dbt/ecommerce")

DBT_PROFILES_DIR = Path("/opt/airflow/.dbt")

ARTIFACT_ROOT = Path("/opt/airflow/logs/silver_dbt")

SUPPORTED_ENVIRONMENTS = ("dev",)


DIMENSION_MODELS = [
    "dim_customer",
    "dim_product",
    "dim_date",
    "dim_channel",
    "dim_promotion",
]


FACT_MODELS = [
    "fact_order",
    "fact_payment",
    "fact_clickstream",
]


SILVER_MODELS = DIMENSION_MODELS + FACT_MODELS


STAGING_MODELS = [
    "stg_customers",
    "stg_vendor_catalog",
    "stg_orders",
    "stg_order_items",
    "stg_payments",
    "stg_fx_rates",
    "stg_clickstream",
    "stg_ad_spend",
]


REQUIRED_ENVIRONMENT_VARIABLES = [
    "SNOWFLAKE_ACCOUNT",
    "SNOWFLAKE_DATABASE",
    "SNOWFLAKE_PASSWORD",
    "SNOWFLAKE_ROLE",
    "SNOWFLAKE_USER",
    "SNOWFLAKE_WAREHOUSE",
]


# ---------------------------------------------------------
# Environment validation
# ---------------------------------------------------------

def validate_dbt_configuration(environment):
    """Validate configuration without exposing credentials."""

    if environment not in SUPPORTED_ENVIRONMENTS:
        raise AirflowFailException(
            f"Unsupported environment: {environment}. "
            "Silver orchestration is currently development-only."
        )

    missing_variables = [
        variable
        for variable in REQUIRED_ENVIRONMENT_VARIABLES
        if not os.environ.get(variable)
    ]

    if missing_variables:
        raise AirflowFailException(
            "Missing required environment variables: "
            + ", ".join(missing_variables)
        )

    if not DBT_PROJECT_DIR.is_dir():
        raise AirflowFailException(
            f"dbt project directory not found: {DBT_PROJECT_DIR}"
        )

    if not (DBT_PROJECT_DIR / "dbt_project.yml").is_file():
        raise AirflowFailException(
            "dbt_project.yml was not found."
        )

    if not (DBT_PROFILES_DIR / "profiles.yml").is_file():
        raise AirflowFailException(
            "Snowflake dbt profiles.yml was not found."
        )

    ARTIFACT_ROOT.mkdir(
        parents=True,
        exist_ok=True,
    )


# ---------------------------------------------------------
# dbt execution helper
# ---------------------------------------------------------

def execute_dbt(arguments, environment):
    """Execute dbt with isolated writable artifact directories."""

    validate_dbt_configuration(environment)

    context = get_current_context()

    task_instance = context["ti"]

    task_id = task_instance.task_id

    try_number = task_instance.try_number

    artifact_directory = Path(
        tempfile.mkdtemp(
            prefix=f"{task_id}_try_{try_number}_",
            dir=str(ARTIFACT_ROOT),
        )
    )

    target_directory = artifact_directory / "target"

    log_directory = artifact_directory / "logs"

    target_directory.mkdir(
        parents=True,
        exist_ok=True,
    )

    log_directory.mkdir(
        parents=True,
        exist_ok=True,
    )

    dbt_environment = {
        **os.environ,

        "DBT_ENV_SECRET_SNOWFLAKE_PASSWORD":
            os.environ["SNOWFLAKE_PASSWORD"],

        "DBT_PROFILES_DIR":
            str(DBT_PROFILES_DIR),

        "DBT_TARGET_PATH":
            str(target_directory),

        "DBT_LOG_PATH":
            str(log_directory),
    }

    command = [
        "dbt",
        *arguments,
        "--target",
        environment,
    ]

    LOGGER.info(
        "Executing dbt command: %s",
        " ".join(command),
    )

    LOGGER.info(
        "dbt artifact directory: %s",
        artifact_directory,
    )

    try:

        subprocess.run(
            command,
            cwd=str(DBT_PROJECT_DIR),
            env=dbt_environment,
            check=True,
            timeout=2400,
        )

    except subprocess.TimeoutExpired as error:

        raise RuntimeError(
            f"dbt execution timed out for task {task_id}"
        ) from error

    except subprocess.CalledProcessError as error:

        raise RuntimeError(
            f"dbt execution failed for task {task_id}. "
            f"Exit code: {error.returncode}. "
            f"Artifacts: {artifact_directory}"
        ) from error

    results_file = target_directory / "run_results.json"

    if results_file.is_file():

        with results_file.open(
            "r",
            encoding="utf-8",
        ) as file:

            run_results = json.load(file)

        for result in run_results.get("results", []):

            LOGGER.info(
                "dbt resource=%s status=%s execution_time=%s "
                "adapter_response=%s",
                result.get("unique_id"),
                result.get("status"),
                result.get("execution_time"),
                result.get("adapter_response"),
            )

    LOGGER.info(
        "dbt command completed successfully."
    )

    return str(artifact_directory)


# ---------------------------------------------------------
# Silver reconciliation SQL
# ---------------------------------------------------------

SILVER_RECONCILIATION_SQL = """
WITH silver_counts AS (

    SELECT
        'dim_customer' AS model_name,
        'DIMENSION' AS model_type,
        COUNT(*) AS total_rows,
        COUNT(DISTINCT customer_key) AS unique_keys,
        HASH_AGG(*) AS model_fingerprint
    FROM {{ ref('dim_customer') }}

    UNION ALL

    SELECT
        'dim_product',
        'DIMENSION',
        COUNT(*),
        COUNT(DISTINCT product_key),
        HASH_AGG(*)
    FROM {{ ref('dim_product') }}

    UNION ALL

    SELECT
        'dim_date',
        'DIMENSION',
        COUNT(*),
        COUNT(DISTINCT date_key),
        HASH_AGG(*)
    FROM {{ ref('dim_date') }}

    UNION ALL

    SELECT
        'dim_channel',
        'DIMENSION',
        COUNT(*),
        COUNT(DISTINCT channel_key),
        HASH_AGG(*)
    FROM {{ ref('dim_channel') }}

    UNION ALL

    SELECT
        'dim_promotion',
        'DIMENSION',
        COUNT(*),
        COUNT(DISTINCT promotion_key),
        HASH_AGG(*)
    FROM {{ ref('dim_promotion') }}

    UNION ALL

    SELECT
        'fact_order',
        'FACT',
        COUNT(*),
        COUNT(DISTINCT order_key),
        HASH_AGG(*)
    FROM {{ ref('fact_order') }}

    UNION ALL

    SELECT
        'fact_payment',
        'FACT',
        COUNT(*),
        COUNT(DISTINCT payment_key),
        HASH_AGG(*)
    FROM {{ ref('fact_payment') }}

    UNION ALL

    SELECT
        'fact_clickstream',
        'FACT',
        COUNT(*),
        COUNT(DISTINCT clickstream_key),
        HASH_AGG(*)
    FROM {{ ref('fact_clickstream') }}

)

SELECT
    model_name,
    model_type,
    total_rows,
    unique_keys,
    model_fingerprint,

    CASE
        WHEN total_rows > 0
         AND total_rows = unique_keys
        THEN 'PASS'
        ELSE 'FAIL'
    END AS reconciliation_status

FROM silver_counts

ORDER BY model_type, model_name
"""


# ---------------------------------------------------------
# DAG definition
# ---------------------------------------------------------

@dag(
    dag_id="silver_transformation",

    description=(
        "Build incremental Silver dimensions and facts "
        "with dbt and Snowflake quality gates."
    ),

    start_date=pendulum.datetime(
        2026, 11, 1, tz="UTC"
    ),

    schedule=None,

    catchup=False,

    max_active_runs=1,

    dagrun_timeout=timedelta(hours=4),

    default_args={
        "owner": "airflow",
        "retries": 1,
        "retry_delay": timedelta(minutes=2),
        "execution_timeout": timedelta(minutes=45),
    },

    params={
        "environment": Param(
            default="dev",
            type="string",
            enum=["dev"],
        ),
    },

    tags=[
        "ecommerce",
        "silver",
        "snowflake",
        "dbt",
        "incremental",
        "scd2",
        "quality",
    ],
)
def silver_transformation():

    start = EmptyOperator(
        task_id="start"
    )

    # -----------------------------------------------------
    # Task 1: Environment validation
    # -----------------------------------------------------

    @task
    def validate_environment(**context):

        environment = context["params"]["environment"]

        validate_dbt_configuration(environment)

        LOGGER.info(
            "Selected dbt environment: %s",
            environment,
        )

        execute_dbt(
            ["debug"],
            environment,
        )

        return environment

    # -----------------------------------------------------
    # Task 2: Staging readiness
    # -----------------------------------------------------

    @task
    def validate_staging(environment):

        execute_dbt(
            [
                "test",
                "--select",
                *STAGING_MODELS,
                "--exclude",
                "test_type:unit",
                "path:models/silver",
            ],
            environment,
        )

        execute_dbt(
            [
                "test",
                "--select",
                "test_customer_cdc_timestamp_conflicts",
            ],
            environment,
        )

        LOGGER.info(
            "Staging validation completed."
        )

    # -----------------------------------------------------
    # Task 3: Build Silver dimensions
    # -----------------------------------------------------

    @task
    def build_dimensions(environment):

        execute_dbt(
            [
                "build",
                "--select",
                *DIMENSION_MODELS,
            ],
            environment,
        )

        LOGGER.info(
            "All five Silver dimensions completed."
        )

    # -----------------------------------------------------
    # Task 4: Build Silver facts
    # -----------------------------------------------------

    @task
    def build_facts(environment):

        execute_dbt(
            [
                "build",
                "--select",
                *FACT_MODELS,
            ],
            environment,
        )

        LOGGER.info(
            "All three Silver fact models completed."
        )

    # -----------------------------------------------------
    # Task 5: Complete Silver quality gate
    # -----------------------------------------------------

    @task
    def silver_quality_gate(environment):

        execute_dbt(
            [
                "test",
                "--select",
                *SILVER_MODELS,
                "test_customer_cdc_timestamp_conflicts",
                "test_silver_model_reconciliation",
                "--exclude",
                "test_type:unit",
            ],
            environment,
        )

        LOGGER.info(
            "Silver data quality gate passed."
        )

    # -----------------------------------------------------
    # Task 6: Reconciliation
    # -----------------------------------------------------

    @task
    def reconcile_silver(environment):

        execute_dbt(
            [
                "show",
                "--inline",
                SILVER_RECONCILIATION_SQL,
                "--output",
                "json",
                "--limit",
                "20",
            ],
            environment,
        )

        LOGGER.info(
            "Silver reconciliation report generated."
        )

    # -----------------------------------------------------
    # Task 7: Successful completion
    # -----------------------------------------------------

    @task
    def silver_success(environment):

        LOGGER.info(
            "Silver transformation completed successfully."
        )

        LOGGER.info(
            "Environment: %s",
            environment,
        )

        LOGGER.info(
            "Five dimensions and three facts are ready "
            "for downstream Gold processing."
        )

        return {
            "environment": environment,
            "status": "success",
            "dimensions": len(DIMENSION_MODELS),
            "facts": len(FACT_MODELS),
        }

    # -----------------------------------------------------
    # Task dependencies
    # -----------------------------------------------------

    environment = validate_environment()

    staging = validate_staging(environment)

    dimensions = build_dimensions(environment)

    facts = build_facts(environment)

    quality = silver_quality_gate(environment)

    reconciliation = reconcile_silver(environment)

    success = silver_success(environment)

    (
        start
        >> environment
        >> staging
        >> dimensions
        >> facts
        >> quality
        >> reconciliation
        >> success
    )


silver_transformation()