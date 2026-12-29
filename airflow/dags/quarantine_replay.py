"""Orchestrate controlled replay of corrected quarantine records."""

import os
from datetime import datetime
from uuid import UUID

from airflow.decorators import dag, task
from airflow.exceptions import AirflowFailException
from airflow.models.param import Param

from src.common.environment_config import (
    ENVIRONMENT_DATABASES,
    validate_runtime_environment,
)


def configure_environment(environment):
    """Validate runtime without changing database or role."""
    if environment != "dev":
        raise AirflowFailException("Replay is currently restricted to development.")
    try:
        validate_runtime_environment(environment, os.environ)
    except ValueError as exc:
        raise AirflowFailException(str(exc)) from exc


@dag(
    dag_id="quarantine_replay",
    start_date=datetime(2026, 11, 1),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    max_active_tasks=1,
    default_args={"retries": 0},
    params={
        "environment": Param(
            default="dev",
            type="string",
            enum=["dev", "test", "prod"],
        ),
        "correction_id": Param(
            default="",
            type="string",
        ),
        "confirm_replay": Param(
            default=False,
            type="boolean",
        ),
    },
    tags=[
        "ecommerce",
        "quarantine",
        "replay",
        "snowflake",
    ],
)
def quarantine_replay():

    @task
    def validate_environment(**context):
        """Validate environment and replay parameters."""

        params = context["params"]

        environment = params["environment"]
        correction_id = params["correction_id"].strip()
        confirm_replay = params["confirm_replay"]

        if environment not in ENVIRONMENT_DATABASES:
            raise AirflowFailException(f"Unsupported environment: {environment}")

        if environment != "dev":
            raise AirflowFailException("Replay is currently restricted to development.")

        configure_environment(environment)

        if not isinstance(confirm_replay, bool):
            raise AirflowFailException("confirm_replay must be a boolean.")

        if not correction_id:
            raise AirflowFailException("correction_id is required.")

        try:
            correction_id = str(UUID(correction_id))
        except ValueError as exc:
            raise AirflowFailException("Invalid correction ID.") from exc

        return {
            "environment": environment,
            "correction_id": correction_id,
            "confirm_replay": confirm_replay,
        }

    @task
    def validate_correction(config):
        """Perform read-only replay validation."""

        from src.reprocessing.quarantine_replay import (
            replay_correction,
        )

        configure_environment(config["environment"])

        result = replay_correction(
            correction_id=config["correction_id"],
            dry_run=True,
        )

        print(f"Validation result: {result}")

        if result not in {
            "ALREADY_RESOLVED",
            "DRY_RUN_READY_FOR_REPLAY",
            "DRY_RUN_REQUIRES_RECONCILIATION",
        }:
            raise AirflowFailException(f"Unexpected validation result: {result}")

        return {
            **config,
            "validation_result": result,
        }

    @task
    def execute_replay(config):
        """Execute replay only when explicitly confirmed."""

        from src.reprocessing.quarantine_replay import (
            replay_correction,
        )

        configure_environment(config["environment"])

        if not config["confirm_replay"]:
            print("Dry-run mode. No replay changes committed.")

            return {
                **config,
                "replay_result": config["validation_result"],
            }

        result = replay_correction(
            correction_id=config["correction_id"],
            dry_run=False,
        )

        print(f"Replay result: {result}")

        return {
            **config,
            "replay_result": result,
        }

    @task
    def verify_replay_result(config):
        """Verify the final replay result."""

        from src.reprocessing.quarantine_replay import (
            replay_correction,
        )

        configure_environment(config["environment"])

        if not config["confirm_replay"]:
            print(
                "Dry-run validation completed:",
                config["replay_result"],
            )
            return

        result = replay_correction(
            correction_id=config["correction_id"],
            dry_run=True,
        )

        if result != "ALREADY_RESOLVED":
            raise AirflowFailException(f"Replay verification failed: {result}")

        print("Replay verification successful.")

    config = validate_environment()
    validated = validate_correction(config)
    replayed = execute_replay(validated)
    verify_replay_result(replayed)


quarantine_replay()
