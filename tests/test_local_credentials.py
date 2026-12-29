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

    with patch(
        "src.common.local_credentials.load_dotenv",
        return_value=True,
    ) as loader:
        assert load_local_dev_credentials() is True
        loader.assert_called_once()

        args, kwargs = loader.call_args
        assert args[0].name == ".env.snowflake"
        assert kwargs["override"] is False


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
