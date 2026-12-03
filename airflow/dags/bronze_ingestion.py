"""Orchestrate E-commerce Bronze ingestion into Snowflake."""

import os
from datetime import datetime

from airflow.decorators import dag, task
from airflow.exceptions import AirflowFailException
from airflow.models.param import Param

ENVIRONMENT_DATABASES = {
    "dev": "C360_DEV",
    "test": "C360_TEST",
    "prod": "C360_PROD",
}

DATABASE_ROLES = {
    "C360_DEV": "C360_DEV_ROLE",
    "C360_TEST": "C360_TEST_ROLE",
    "C360_PROD": "C360_PROD_ROLE",
}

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
    },
    tags=["ecommerce", "bronze", "snowflake"],
)
def bronze_ingestion():

    @task
    def validate_environment(**context):
        """Validate the selected execution environment."""
        environment = context["params"]["environment"]
        confirm_prod = context["params"]["confirm_prod"]

        if environment not in ENVIRONMENT_DATABASES:
            raise AirflowFailException(f"Unsupported environment: {environment}")

        if environment == "prod" and not confirm_prod:
            raise AirflowFailException("Production execution requires confirm_prod=true.")

        database = ENVIRONMENT_DATABASES[environment]

        print(f"Environment: {environment}")
        print(f"Snowflake database: {database}")

        return database

    @task
    def ingest_payment_data():
        from src.ingestion.payment_api_ingestor import ingest_payments

        result = ingest_payments(
            base_url="http://host.docker.internal:8000",
            page_size=1000,
        )

        print(f"Payments ingestion result: {result}")
        return result

    @task
    def ingest_ad_spend_data():
        from src.ingestion.ad_spend_api_ingestor import ingest_ad_spend

        result = ingest_ad_spend(
            base_url="http://host.docker.internal:8001",
            page_size=1000,
        )

        print(f"Ad Spend ingestion result: {result}")
        return result

    @task
    def ingest_vendor_catalog_data(**context):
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
    def ingest_fx_rates_data():
        from src.ingestion.fx_rates_ingestor import ingest_fx_rates

        result = ingest_fx_rates()

        print(f"FX Rates ingestion result: {result}")
        return result

    @task
    def check_bronze_file(source, database):
        from src.ingestion.snowflake_bronze_loader import TABLES

        file_path, table = TABLES[source]

        if not file_path.is_file():
            raise FileNotFoundError(file_path)

        print(f"Validated: {source}")
        print(f"Target: {database}.BRONZE.{table}")

        return source

    @task
    def load_snowflake_bronze(source, database):
        from src.ingestion.snowflake_bronze_loader import load_bronze

        if database not in DATABASE_ROLES:
            raise AirflowFailException(f"Unsupported database: {database}")

        os.environ["SNOWFLAKE_DATABASE"] = database
        os.environ["SNOWFLAKE_ROLE"] = DATABASE_ROLES[database]

        print(f"Loading {source} into {database}")
        print(f"Using role: {DATABASE_ROLES[database]}")

        load_bronze(source=source, dry_run=False)

    database = validate_environment()

    payments_ingestion = ingest_payment_data()
    ad_spend_ingestion = ingest_ad_spend_data()
    vendor_ingestion = ingest_vendor_catalog_data()
    fx_rates_ingestion = ingest_fx_rates_data()

    database >> [
        payments_ingestion,
        ad_spend_ingestion,
        vendor_ingestion,
        fx_rates_ingestion,
    ]

    source_dependencies = {
        "payments": payments_ingestion,
        "ad_spend": ad_spend_ingestion,
        "vendor_catalog": vendor_ingestion,
        "fx_rates": fx_rates_ingestion,
    }

    for source in SOURCES:
        validated = check_bronze_file.override(task_id=f"check_{source}")(source, database)

        load_snowflake_bronze.override(task_id=f"load_{source}")(validated, database)

        if source in source_dependencies:
            source_dependencies[source] >> validated


bronze_ingestion()
