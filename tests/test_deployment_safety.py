"""Regression tests for deployment environment safety."""

from pathlib import Path
from unittest.mock import patch

import pytest
from jinja2 import Environment

from src.common import local_credentials
from src.ingestion import snowflake_bronze_loader

ROOT = Path(__file__).resolve().parents[1]

MACROS = (
    "reconcile_order_customer_quarantine.sql",
    "reconcile_order_item_order_quarantine.sql",
    "reconcile_order_item_product_quarantine.sql",
    "reconcile_payment_order_quarantine.sql",
)

DEV_CONFIG = {
    "DBT_TARGET": "dev",
    "SNOWFLAKE_DATABASE": "C360_DEV",
    "SNOWFLAKE_ROLE": "C360_DEV_ROLE",
}


@pytest.mark.parametrize("macro", MACROS)
@pytest.mark.parametrize(
    ("target", "database", "blocked"),
    [
        ("dev", "C360_DEV", False),
        ("dev", "c360_dev", False),
        ("dev", "C360_TEST", True),
        ("dev", "C360_PROD", True),
        ("test", "C360_TEST", True),
        ("prod", "C360_PROD", True),
        ("test", "C360_DEV", True),
        ("prod", "C360_DEV", True),
    ],
)
def test_reconciliation_environment_guard(macro, target, database, blocked):
    import re

    path = ROOT / "dbt/ecommerce/macros" / macro
    source = path.read_text(encoding="utf-8-sig")

    match = re.search(
        r"\{%\s*if\s+(target\.name.*?)%\}",
        source,
        flags=re.DOTALL,
    )

    assert match is not None

    expression = Environment().compile_expression(match.group(1).strip())

    assert expression(target={"name": target, "database": database}) == blocked


@pytest.mark.parametrize(
    ("database", "confirmation", "allowed"),
    [
        ("C360_DEV", False, True),
        ("C360_DEV", True, True),
        ("C360_TEST", False, True),
        ("C360_TEST", True, True),
        ("C360_PROD", False, False),
        ("C360_PROD", True, True),
        ("C360_PROD", "true", False),
        ("C360_PROD", 1, False),
        ("C360_PROD", None, False),
        ("C360_INVALID", False, False),
    ],
)
def test_bronze_production_confirmation(monkeypatch, database, confirmation, allowed):
    loader = snowflake_bronze_loader

    source = next(iter(loader.TABLES))

    monkeypatch.setenv("SNOWFLAKE_DATABASE", database)

    monkeypatch.setattr(
        loader,
        "TABLES",
        {source: (Path("mock_safety_test.jsonl"), "MOCK_TABLE")},
    )

    monkeypatch.setattr(Path, "is_file", lambda self: False)

    expected = FileNotFoundError if allowed else ValueError

    with patch.object(loader.snowflake.connector, "connect") as connection:
        with pytest.raises(expected):
            loader.load_bronze(
                source=source,
                confirm_prod=confirmation,
            )

        connection.assert_not_called()


@pytest.mark.parametrize(
    ("changes", "allowed"),
    [
        ({}, True),
        ({"DBT_TARGET": "test"}, False),
        ({"DBT_TARGET": "prod"}, False),
        ({"SNOWFLAKE_DATABASE": "C360_TEST"}, False),
        ({"SNOWFLAKE_DATABASE": "C360_PROD"}, False),
        ({"SNOWFLAKE_ROLE": "C360_TEST_ROLE"}, False),
        ({"SNOWFLAKE_ROLE": "C360_PROD_ROLE"}, False),
        ({"SNOWFLAKE_DATABASE": ""}, False),
        ({"SNOWFLAKE_ROLE": ""}, False),
    ],
)
def test_local_credential_file_safety(monkeypatch, tmp_path, changes, allowed):
    for key, value in DEV_CONFIG.items():
        monkeypatch.setenv(key, value)

    monkeypatch.setenv("ALLOW_LOCAL_DEV_DOTENV", "true")

    monkeypatch.setattr(
        local_credentials,
        "__file__",
        str(tmp_path / "src/common/local_credentials.py"),
    )

    values = {**DEV_CONFIG, **changes}

    credential_file = tmp_path / ".env.snowflake"

    credential_file.write_text(
        "\n".join(f"{key}={value}" for key, value in values.items()),
        encoding="utf-8",
    )

    with patch.object(
        local_credentials,
        "load_dotenv",
        return_value=True,
    ) as loader:
        if allowed:
            assert local_credentials.load_local_dev_credentials()
            loader.assert_called_once()
        else:
            with pytest.raises(ValueError):
                local_credentials.load_local_dev_credentials()

            loader.assert_not_called()


def test_missing_local_credential_file(monkeypatch, tmp_path):
    for key, value in DEV_CONFIG.items():
        monkeypatch.setenv(key, value)

    monkeypatch.setenv("ALLOW_LOCAL_DEV_DOTENV", "true")

    monkeypatch.setattr(
        local_credentials,
        "__file__",
        str(tmp_path / "src/common/local_credentials.py"),
    )

    with patch.object(local_credentials, "load_dotenv") as loader:
        with pytest.raises(ValueError):
            local_credentials.load_local_dev_credentials()

        loader.assert_not_called()
