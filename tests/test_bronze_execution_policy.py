"""Test Bronze ingestion execution safety policies."""

import pytest

from src.ingestion.bronze_execution_policy import (
    DATABASE_ROLES,
    ENVIRONMENT_DATABASES,
    resolve_loader_settings,
    should_ingest,
    validate_execution,
)


@pytest.mark.parametrize(
    "environment,confirm_prod,expected_database",
    [
        ("dev", False, "C360_DEV"),
        ("test", False, "C360_TEST"),
        ("prod", True, "C360_PROD"),
    ],
)
def test_normal_execution(
    environment,
    confirm_prod,
    expected_database,
):
    assert (
        validate_execution(
            environment=environment,
            confirm_prod=confirm_prod,
        )
        == expected_database
    )


def test_dev_validation_mode():
    assert (
        validate_execution(
            environment="dev",
            validation_mode=True,
        )
        == "C360_DEV"
    )


@pytest.mark.parametrize("environment", ["test", "prod"])
def test_validation_mode_rejects_non_dev(environment):
    with pytest.raises(ValueError, match="restricted"):
        validate_execution(
            environment=environment,
            confirm_prod=True,
            validation_mode=True,
        )


def test_production_requires_confirmation():
    with pytest.raises(ValueError, match="confirm_prod=true"):
        validate_execution(environment="prod")


@pytest.mark.parametrize("environment", ["invalid", "", "DEV", None])
def test_invalid_environment(environment):
    with pytest.raises(ValueError, match="Unsupported environment"):
        validate_execution(environment=environment)


@pytest.mark.parametrize(
    "invalid_value",
    ["true", "false", 1, 0, None],
)
def test_invalid_validation_mode(invalid_value):
    with pytest.raises(ValueError, match="must be a boolean"):
        validate_execution(
            environment="dev",
            validation_mode=invalid_value,
        )


@pytest.mark.parametrize(
    "invalid_value",
    ["true", "false", 1, 0, None],
)
def test_invalid_production_confirmation(invalid_value):
    with pytest.raises(ValueError, match="must be a boolean"):
        validate_execution(
            environment="prod",
            confirm_prod=invalid_value,
        )


@pytest.mark.parametrize(
    "validation_mode,expected",
    [
        (False, True),
        (True, False),
    ],
)
def test_ingestion_policy(validation_mode, expected):
    assert should_ingest(validation_mode) is expected


@pytest.mark.parametrize(
    "invalid_value",
    ["true", "false", 1, 0, None],
)
def test_ingestion_policy_rejects_invalid_mode(invalid_value):
    with pytest.raises(ValueError, match="must be a boolean"):
        should_ingest(invalid_value)


@pytest.mark.parametrize(
    "database,expected_role",
    [
        ("C360_DEV", "C360_DEV_ROLE"),
        ("C360_TEST", "C360_TEST_ROLE"),
        ("C360_PROD", "C360_PROD_ROLE"),
    ],
)
def test_normal_loader_settings(database, expected_role):
    assert resolve_loader_settings(database) == (
        expected_role,
        False,
    )


def test_validation_loader_settings():
    assert resolve_loader_settings(
        database="C360_DEV",
        validation_mode=True,
    ) == (
        "C360_DEV_ROLE",
        True,
    )


@pytest.mark.parametrize("database", ["C360_TEST", "C360_PROD"])
def test_loader_rejects_non_dev_validation(database):
    with pytest.raises(ValueError, match="restricted"):
        resolve_loader_settings(
            database=database,
            validation_mode=True,
        )


@pytest.mark.parametrize(
    "database",
    ["INVALID", "", "C360_UNKNOWN", None],
)
def test_loader_rejects_invalid_database(database):
    with pytest.raises(ValueError, match="Unsupported database"):
        resolve_loader_settings(database)


@pytest.mark.parametrize(
    "invalid_value",
    ["true", "false", 1, 0, None],
)
def test_loader_rejects_invalid_validation_mode(invalid_value):
    with pytest.raises(ValueError, match="must be a boolean"):
        resolve_loader_settings(
            database="C360_DEV",
            validation_mode=invalid_value,
        )


def test_environment_and_role_mapping_consistency():
    assert set(ENVIRONMENT_DATABASES.values()) == set(DATABASE_ROLES)
