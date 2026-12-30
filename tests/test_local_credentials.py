"""Tests for explicit local DEV credential loading."""

from unittest.mock import patch

import pytest

from src.common.local_credentials import load_local_dev_credentials


@pytest.fixture(autouse=True)
def clean_environment(monkeypatch):
    for name in (
        "ALLOW_LOCAL_DEV_DOTENV",
        "DBT_TARGET",
        "SNOWFLAKE_DATABASE",
        "SNOWFLAKE_ROLE",
    ):
        monkeypatch.delenv(name, raising=False)


@pytest.mark.parametrize("target", ["dev", "test", "prod"])
def test_default_loading_disabled(monkeypatch, target):
    monkeypatch.setenv("DBT_TARGET", target)

    with patch("src.common.local_credentials.load_dotenv") as loader:
        assert load_local_dev_credentials() is False
        loader.assert_not_called()


def test_explicit_dev_loading(monkeypatch):
    monkeypatch.setenv("ALLOW_LOCAL_DEV_DOTENV", "true")
    monkeypatch.setenv("DBT_TARGET", "dev")

    values = {
        "DBT_TARGET": "dev",
        "SNOWFLAKE_DATABASE": "C360_DEV",
        "SNOWFLAKE_ROLE": "C360_DEV_ROLE",
    }

    with (
        patch(
            "src.common.local_credentials.Path.is_file",
            return_value=True,
        ) as file_check,
        patch(
            "src.common.local_credentials.dotenv_values",
            return_value=values,
        ) as parser,
        patch(
            "src.common.local_credentials.load_dotenv",
            return_value=True,
        ) as loader,
    ):
        assert load_local_dev_credentials() is True
        file_check.assert_called_once()
        parser.assert_called_once()
        loader.assert_called_once()

        args, kwargs = loader.call_args
        assert args[0].name == ".env.snowflake"
        assert kwargs["override"] is False
        parser.assert_called_once_with(args[0])


def test_missing_credential_file_rejected(monkeypatch):
    monkeypatch.setenv("ALLOW_LOCAL_DEV_DOTENV", "true")
    monkeypatch.setenv("DBT_TARGET", "dev")

    with (
        patch(
            "src.common.local_credentials.Path.is_file",
            return_value=False,
        ),
        patch("src.common.local_credentials.dotenv_values") as parser,
        patch("src.common.local_credentials.load_dotenv") as loader,
    ):
        with pytest.raises(
            ValueError,
            match="Local DEV credential file is missing",
        ):
            load_local_dev_credentials()

        parser.assert_not_called()
        loader.assert_not_called()


@pytest.mark.parametrize(
    ("key", "value"),
    [
        ("DBT_TARGET", "prod"),
        ("SNOWFLAKE_DATABASE", "C360_TEST"),
        ("SNOWFLAKE_ROLE", "C360_PROD_ROLE"),
        ("DBT_TARGET", None),
        ("SNOWFLAKE_DATABASE", None),
        ("SNOWFLAKE_ROLE", None),
    ],
)
def test_invalid_credential_file_configuration_rejected(monkeypatch, key, value):
    monkeypatch.setenv("ALLOW_LOCAL_DEV_DOTENV", "true")
    monkeypatch.setenv("DBT_TARGET", "dev")

    values = {
        "DBT_TARGET": "dev",
        "SNOWFLAKE_DATABASE": "C360_DEV",
        "SNOWFLAKE_ROLE": "C360_DEV_ROLE",
    }

    if value is None:
        values.pop(key)
    else:
        values[key] = value

    with (
        patch(
            "src.common.local_credentials.Path.is_file",
            return_value=True,
        ),
        patch(
            "src.common.local_credentials.dotenv_values",
            return_value=values,
        ),
        patch("src.common.local_credentials.load_dotenv") as loader,
    ):
        with pytest.raises(
            ValueError,
            match=f"invalid DEV configuration: {key}",
        ):
            load_local_dev_credentials()

        loader.assert_not_called()


@pytest.mark.parametrize("target", ["test", "prod", "unknown", ""])
def test_non_dev_loading_rejected(monkeypatch, target):
    monkeypatch.setenv("ALLOW_LOCAL_DEV_DOTENV", "true")
    monkeypatch.setenv("DBT_TARGET", target)

    with patch("src.common.local_credentials.load_dotenv") as loader:
        with pytest.raises(ValueError):
            load_local_dev_credentials()

        loader.assert_not_called()


@pytest.mark.parametrize(
    ("variable", "value"),
    [
        ("SNOWFLAKE_DATABASE", "C360_TEST"),
        ("SNOWFLAKE_DATABASE", "C360_PROD"),
        ("SNOWFLAKE_ROLE", "C360_TEST_ROLE"),
        ("SNOWFLAKE_ROLE", "C360_PROD_ROLE"),
    ],
)
def test_mismatched_runtime_rejected(monkeypatch, variable, value):
    monkeypatch.setenv("ALLOW_LOCAL_DEV_DOTENV", "true")
    monkeypatch.setenv("DBT_TARGET", "dev")
    monkeypatch.setenv(variable, value)

    with patch("src.common.local_credentials.load_dotenv") as loader:
        with pytest.raises(ValueError):
            load_local_dev_credentials()

        loader.assert_not_called()
