"""Tests for secure dbt runtime authentication."""

import pytest

from src.common.dbt_runtime import build_dbt_environment


def test_password_mode_preserves_runtime():
    runtime = {
        "SNOWFLAKE_PASSWORD": "test-password",
        "DBT_ENV_SECRET_SNOWFLAKE_PASSWORD": "test-password",
        "DBT_PROFILES_DIR": "/opt/airflow/.dbt",
    }

    result = build_dbt_environment(runtime)

    assert result == runtime
    assert result is not runtime


def test_keypair_mode(tmp_path):
    key = tmp_path / "rsa_key.p8"
    key.write_text("test-key", encoding="utf-8")

    passphrase = tmp_path / "passphrase.txt"
    passphrase.write_text("test-passphrase", encoding="utf-8")

    runtime = {
        "SNOWFLAKE_AUTH_MODE": "keypair",
        "SNOWFLAKE_PRIVATE_KEY_PATH": str(key),
        "SNOWFLAKE_PRIVATE_KEY_PASSPHRASE_FILE": str(passphrase),
    }

    original = runtime.copy()

    result = build_dbt_environment(runtime)

    assert result["DBT_ENV_SECRET_SNOWFLAKE_PRIVATE_KEY_PASSPHRASE"] == ("test-passphrase")
    assert result["DBT_PROFILES_DIR"] == ("/opt/airflow/dbt/ecommerce/config/keypair")
    assert runtime == original
    assert "SNOWFLAKE_PASSWORD" not in result


def test_keypair_rejects_password_credentials():
    runtime = {
        "SNOWFLAKE_AUTH_MODE": "keypair",
        "SNOWFLAKE_PASSWORD": "test-password",
    }

    with pytest.raises(ValueError):
        build_dbt_environment(runtime)


def test_keypair_rejects_missing_files():
    runtime = {
        "SNOWFLAKE_AUTH_MODE": "keypair",
        "SNOWFLAKE_PRIVATE_KEY_PATH": "/missing/key.p8",
        "SNOWFLAKE_PRIVATE_KEY_PASSPHRASE_FILE": "/missing/passphrase",
    }

    with pytest.raises(ValueError):
        build_dbt_environment(runtime)


def test_unsupported_authentication_mode():
    with pytest.raises(ValueError):
        build_dbt_environment({"SNOWFLAKE_AUTH_MODE": "unsupported"})


def test_missing_password():
    with pytest.raises(ValueError):
        build_dbt_environment({})
