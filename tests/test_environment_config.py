"""Test environment configuration and deployment safety."""

import pytest

from src.common.environment_config import (
    resolve_environment,
    validate_runtime_environment,
)


def make_runtime(environment="dev"):
    """Return synthetic runtime settings without real credentials."""
    database = f"C360_{environment.upper()}"

    return {
        "DBT_TARGET": environment,
        "SNOWFLAKE_ACCOUNT": "test_account",
        "SNOWFLAKE_USER": "test_user",
        "SNOWFLAKE_DATABASE": database,
        "SNOWFLAKE_ROLE": f"{database}_ROLE",
        "SNOWFLAKE_WAREHOUSE": "ECOMMERCE_WH",
        "SNOWFLAKE_PASSWORD": "synthetic-test-value",
        "DBT_ENV_SECRET_SNOWFLAKE_PASSWORD": "synthetic-test-value",
    }


@pytest.mark.parametrize("environment", ["dev", "test", "prod"])
def test_environment_mapping(environment):
    config = resolve_environment(
        environment,
        confirm_prod=environment == "prod",
    )

    assert config.environment == environment
    assert config.database == f"C360_{environment.upper()}"
    assert config.role == f"{config.database}_ROLE"
    assert config.warehouse == "ECOMMERCE_WH"


@pytest.mark.parametrize("environment", ["qa", "DEV", "", None])
def test_unsupported_environment(environment):
    with pytest.raises(ValueError, match="Unsupported environment"):
        resolve_environment(environment)


def test_production_requires_confirmation():
    with pytest.raises(ValueError, match="Production execution requires"):
        resolve_environment("prod")


@pytest.mark.parametrize("confirmation", ["true", 1, None])
def test_invalid_production_confirmation(confirmation):
    with pytest.raises(ValueError, match="must be a boolean"):
        resolve_environment("prod", confirm_prod=confirmation)


@pytest.mark.parametrize("environment", ["dev", "test", "prod"])
def test_valid_runtime(environment):
    config = validate_runtime_environment(
        environment,
        make_runtime(environment),
        confirm_prod=environment == "prod",
    )

    assert config.environment == environment


@pytest.mark.parametrize(
    "variable",
    [
        "DBT_TARGET",
        "SNOWFLAKE_ACCOUNT",
        "SNOWFLAKE_USER",
        "SNOWFLAKE_DATABASE",
        "SNOWFLAKE_ROLE",
        "SNOWFLAKE_WAREHOUSE",
    ],
)
@pytest.mark.parametrize("value", [None, "", "   "])
def test_missing_runtime_variable(variable, value):
    runtime = make_runtime()

    if value is None:
        runtime.pop(variable)
    else:
        runtime[variable] = value

    with pytest.raises(ValueError, match=variable):
        validate_runtime_environment("dev", runtime)


@pytest.mark.parametrize(
    ("variable", "value"),
    [
        ("DBT_TARGET", "prod"),
        ("SNOWFLAKE_DATABASE", "C360_PROD"),
        ("SNOWFLAKE_ROLE", "C360_PROD_ROLE"),
        ("SNOWFLAKE_WAREHOUSE", "INVALID_WH"),
    ],
)
def test_runtime_configuration_mismatch(variable, value):
    runtime = make_runtime()
    runtime[variable] = value

    with pytest.raises(ValueError, match=variable):
        validate_runtime_environment("dev", runtime)


@pytest.mark.parametrize(
    "variable",
    [
        "SNOWFLAKE_PASSWORD",
        "DBT_ENV_SECRET_SNOWFLAKE_PASSWORD",
    ],
)
@pytest.mark.parametrize("value", [None, "", "   "])
def test_missing_credentials(variable, value):
    runtime = make_runtime()

    if value is None:
        runtime.pop(variable)
    else:
        runtime[variable] = value

    with pytest.raises(ValueError, match=variable):
        validate_runtime_environment("dev", runtime)


def test_conflicting_passwords():
    runtime = make_runtime()
    runtime["DBT_ENV_SECRET_SNOWFLAKE_PASSWORD"] = "different-test-value"

    with pytest.raises(ValueError, match="Conflicting Snowflake"):
        validate_runtime_environment("dev", runtime)


def test_production_runtime_without_confirmation():
    with pytest.raises(ValueError, match="Production execution requires"):
        validate_runtime_environment(
            "prod",
            make_runtime("prod"),
        )


@pytest.mark.parametrize(
    ("requested", "runtime_environment"),
    [
        ("dev", "test"),
        ("dev", "prod"),
        ("test", "dev"),
        ("test", "prod"),
        ("prod", "dev"),
        ("prod", "test"),
    ],
)
def test_cross_environment_execution_blocked(
    requested,
    runtime_environment,
):
    with pytest.raises(ValueError, match="Runtime configuration mismatch"):
        validate_runtime_environment(
            requested,
            make_runtime(runtime_environment),
            confirm_prod=requested == "prod",
        )


def test_runtime_configuration_not_mutated():
    runtime = make_runtime()
    original = runtime.copy()

    validate_runtime_environment("dev", runtime)

    assert runtime == original


def test_valid_keypair_runtime(tmp_path):
    runtime = make_runtime()

    runtime.pop("SNOWFLAKE_PASSWORD")
    runtime.pop("DBT_ENV_SECRET_SNOWFLAKE_PASSWORD")

    key = tmp_path / "test.p8"
    passphrase = tmp_path / "passphrase"

    key.write_text("synthetic-key", encoding="utf-8")
    passphrase.write_text("synthetic-passphrase", encoding="utf-8")

    runtime.update(
        {
            "SNOWFLAKE_AUTH_MODE": "keypair",
            "SNOWFLAKE_PRIVATE_KEY_PATH": str(key),
            "SNOWFLAKE_PRIVATE_KEY_PASSPHRASE_FILE": str(passphrase),
        }
    )

    config = validate_runtime_environment("dev", runtime)

    assert config.environment == "dev"
    assert config.database == "C360_DEV"
    assert config.role == "C360_DEV_ROLE"


@pytest.mark.parametrize(
    ("variable", "value"),
    [
        ("SNOWFLAKE_DATABASE", "C360_PROD"),
        ("SNOWFLAKE_ROLE", "C360_PROD_ROLE"),
        ("SNOWFLAKE_WAREHOUSE", "INVALID_WH"),
    ],
)
def test_keypair_runtime_environment_mismatch(variable, value):
    runtime = make_runtime()

    runtime.pop("SNOWFLAKE_PASSWORD")
    runtime.pop("DBT_ENV_SECRET_SNOWFLAKE_PASSWORD")

    runtime["SNOWFLAKE_AUTH_MODE"] = "keypair"
    runtime[variable] = value

    with pytest.raises(ValueError, match=variable):
        validate_runtime_environment("dev", runtime)
