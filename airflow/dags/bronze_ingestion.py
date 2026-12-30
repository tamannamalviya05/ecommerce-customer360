"""Orchestrate E-commerce Bronze ingestion into Snowflake."""

import os
from datetime import datetime

from airflow.decorators import dag, task
from airflow.exceptions import AirflowFailException
from airflow.models.param import Param

from src.common.environment_config import validate_runtime_environment
from src.ingestion.bronze_execution_policy import (
    resolve_loader_settings,
    should_ingest,
    validate_execution,
)

SOURCES = [
    "payments",
    "ad_spend",
    "clickstream",
    "mysql_cdc_customers",
    "mysql_cdc_orders",
    "mysql_cdc_order_items",
    "vendor_catalog",
    "fx_rates",
]


@dag(
    dag_id="bronze_ingestion",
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
        "validation_mode": Param(
            default=False,
            type="boolean",
        ),
    },
    tags=["ecommerce", "bronze", "snowflake"],
)
def bronze_ingestion():

    @task
    def validate_environment(**context):
        """Validate the selected execution environment and mode."""

        environment = context["params"]["environment"]
        confirm_prod = context["params"]["confirm_prod"]
        validation_mode = context["params"]["validation_mode"]

        try:
            database = validate_execution(
                environment=environment,
                confirm_prod=confirm_prod,
                validation_mode=validation_mode,
            )

            validate_runtime_environment(
                environment=environment,
                runtime=os.environ,
                confirm_prod=confirm_prod,
            )

        except ValueError as exc:
            raise AirflowFailException(str(exc)) from exc

        print(f"Environment: {environment}")
        print(f"Snowflake database: {database}")
        print(f"Validation mode: {validation_mode}")

        return {
            "environment": environment,
            "database": database,
            "confirm_prod": confirm_prod,
            "validation_mode": validation_mode,
        }

    @task
    def ingest_payment_data(settings):
        if not should_ingest(settings["validation_mode"]):
            print("VALIDATION MODE: Payments API ingestion bypassed.")
            return {"status": "VALIDATION_BYPASSED"}

        from src.ingestion.payment_api_ingestor import ingest_payments

        result = ingest_payments(
            base_url="http://host.docker.internal:8000",
            page_size=1000,
        )

        print(f"Payments ingestion result: {result}")
        return result

    @task
    def ingest_ad_spend_data(settings):
        if not should_ingest(settings["validation_mode"]):
            print("VALIDATION MODE: Ad Spend API ingestion bypassed.")
            return {"status": "VALIDATION_BYPASSED"}

        from src.ingestion.ad_spend_api_ingestor import ingest_ad_spend

        result = ingest_ad_spend(
            base_url="http://host.docker.internal:8001",
            page_size=1000,
        )

        print(f"Ad Spend ingestion result: {result}")
        return result

    @task
    def ingest_vendor_catalog_data(settings, **context):
        if not should_ingest(settings["validation_mode"]):
            print("VALIDATION MODE: Vendor Catalog ingestion bypassed.")
            return {"status": "VALIDATION_BYPASSED"}

        from datetime import date
        from pathlib import Path

        from airflow.exceptions import AirflowSkipException

        from src.ingestion.vendor_catalog_ingestor import ingest_vendor_catalog

        dag_run = context["dag_run"]
        feed_date_str = (dag_run.conf or {}).get("vendor_feed_date")

        if not feed_date_str:
            raise AirflowSkipException(
                "Vendor Catalog ingestion skipped: vendor_feed_date was not provided."
            )

        try:
            feed_date = date.fromisoformat(feed_date_str)
        except (ValueError, TypeError) as exc:
            raise AirflowFailException(f"Invalid vendor feed date: {feed_date_str}") from exc

        input_file = Path(f"data/vendor/feeds/vendor_catalog_{feed_date.isoformat()}.json")

        if not input_file.is_file():
            raise AirflowFailException(f"Vendor catalog feed not found: {input_file}")

        result = ingest_vendor_catalog(
            input_file=input_file,
            feed_date=feed_date,
        )

        print(f"Vendor Catalog ingestion result: {result}")
        return result

    @task
    def ingest_fx_rates_data(settings):
        if not should_ingest(settings["validation_mode"]):
            print("VALIDATION MODE: FX Rates API ingestion bypassed.")
            return {"status": "VALIDATION_BYPASSED"}

        from src.ingestion.fx_rates_ingestor import ingest_fx_rates

        result = ingest_fx_rates()

        print(f"FX Rates ingestion result: {result}")
        return result

    @task
    def check_bronze_file(source, settings):
        from src.ingestion.snowflake_bronze_loader import TABLES

        database = settings["database"]
        file_path, table = TABLES[source]

        if not file_path.is_file():
            raise FileNotFoundError(file_path)

        print(f"Validated: {source}")
        print(f"Target: {database}.BRONZE.{table}")

        return source

    @task
    def load_snowflake_bronze(source, settings):
        from src.ingestion.snowflake_bronze_loader import load_bronze

        database = settings["database"]
        validation_mode = settings["validation_mode"]

        try:
            role, dry_run = resolve_loader_settings(
                database=database,
                validation_mode=validation_mode,
            )
        except ValueError as exc:
            raise AirflowFailException(str(exc)) from exc

        try:
            runtime_config = validate_runtime_environment(
                environment=settings["environment"],
                runtime=os.environ,
                confirm_prod=settings["confirm_prod"],
            )

            if runtime_config.database != database:
                raise ValueError("Bronze runtime database mismatch.")

            if runtime_config.role != role:
                raise ValueError("Bronze runtime role mismatch.")

        except ValueError as exc:
            raise AirflowFailException(str(exc)) from exc

        print(f"Source: {source}")
        print(f"Snowflake database: {database}")
        print(f"Using role: {role}")
        print(f"Dry run: {dry_run}")

        load_bronze(
            source=source,
            dry_run=dry_run,
            confirm_prod=settings["confirm_prod"],
        )

    settings = validate_environment()

    payments_ingestion = ingest_payment_data(settings)
    ad_spend_ingestion = ingest_ad_spend_data(settings)
    vendor_ingestion = ingest_vendor_catalog_data(settings)
    fx_rates_ingestion = ingest_fx_rates_data(settings)

    source_dependencies = {
        "payments": payments_ingestion,
        "ad_spend": ad_spend_ingestion,
        "vendor_catalog": vendor_ingestion,
        "fx_rates": fx_rates_ingestion,
    }

    for source in SOURCES:
        validated = check_bronze_file.override(task_id=f"check_{source}")(source, settings)

        load_snowflake_bronze.override(task_id=f"load_{source}")(validated, settings)

        if source in source_dependencies:
            source_dependencies[source] >> validated


bronze_ingestion()
