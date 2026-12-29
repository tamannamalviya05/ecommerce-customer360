"""Test secure Snowflake authentication resolution."""

import pytest

from src.common.snowflake_auth import resolve_snowflake_auth


def test_password_authentication():
    runtime = {
        "SNOWFLAKE_PASSWORD": "synthetic-test-value",
    }

    assert resolve_snowflake_auth(runtime) == {
        "password": "synthetic-test-value",
    }


def test_missing_password():
    with pytest.raises(ValueError, match="SNOWFLAKE_PASSWORD"):
        resolve_snowflake_auth({})


def test_unsupported_authentication_mode():
    with pytest.raises(ValueError, match="Unsupported"):
        resolve_snowflake_auth({"SNOWFLAKE_AUTH_MODE": "invalid"})


def test_keypair_authentication(tmp_path):
    key = tmp_path / "test.p8"
    passphrase = tmp_path / "passphrase"

    key.write_text("synthetic-key", encoding="utf-8")
    passphrase.write_text("synthetic-passphrase", encoding="utf-8")

    runtime = {
        "SNOWFLAKE_AUTH_MODE": "keypair",
        "SNOWFLAKE_PRIVATE_KEY_PATH": str(key),
        "SNOWFLAKE_PRIVATE_KEY_PASSPHRASE_FILE": str(passphrase),
    }

    result = resolve_snowflake_auth(runtime)

    assert result["authenticator"] == "SNOWFLAKE_JWT"
    assert result["private_key_file"] == str(key)
    assert result["private_key_file_pwd"] == "synthetic-passphrase"
    assert "password" not in result


def test_keypair_rejects_password_fallback():
    runtime = {
        "SNOWFLAKE_AUTH_MODE": "keypair",
        "SNOWFLAKE_PASSWORD": "synthetic-test-value",
    }

    with pytest.raises(ValueError, match="not permitted"):
        resolve_snowflake_auth(runtime)


def test_missing_keypair_path():
    with pytest.raises(ValueError, match="SNOWFLAKE_PRIVATE_KEY_PATH"):
        resolve_snowflake_auth({"SNOWFLAKE_AUTH_MODE": "keypair"})


def test_missing_keypair_file(tmp_path):
    runtime = {
        "SNOWFLAKE_AUTH_MODE": "keypair",
        "SNOWFLAKE_PRIVATE_KEY_PATH": str(tmp_path / "missing.p8"),
        "SNOWFLAKE_PRIVATE_KEY_PASSPHRASE_FILE": str(tmp_path / "passphrase"),
    }

    with pytest.raises(ValueError, match="private key file"):
        resolve_snowflake_auth(runtime)


def test_missing_passphrase_file(tmp_path):
    key = tmp_path / "test.p8"
    key.write_text("synthetic-key", encoding="utf-8")

    runtime = {
        "SNOWFLAKE_AUTH_MODE": "keypair",
        "SNOWFLAKE_PRIVATE_KEY_PATH": str(key),
        "SNOWFLAKE_PRIVATE_KEY_PASSPHRASE_FILE": str(tmp_path / "missing"),
    }

    with pytest.raises(ValueError, match="passphrase file"):
        resolve_snowflake_auth(runtime)
