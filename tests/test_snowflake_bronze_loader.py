"""Unit tests for Snowflake Bronze loader safeguards."""

import json
from unittest.mock import MagicMock

import pytest

from src.ingestion import snowflake_bronze_loader as loader


@pytest.fixture
def mocked_loader(monkeypatch, tmp_path):
    """Prepare isolated input data and a mocked Snowflake connection."""

    path = tmp_path / "raw_payments.jsonl"

    record = {
        "raw_payload": {
            "payment_id": "PAY_TEST_001",
            "amount": 100,
        },
        "_ingested_at": "2026-12-07T10:00:00Z",
        "_source_system": "payments_api",
        "_batch_id": "batch_test_001",
    }

    path.write_text(
        json.dumps(record) + "\n",
        encoding="utf-8",
    )

    monkeypatch.setitem(
        loader.TABLES,
        "payments",
        (path, "RAW_PAYMENTS"),
    )

    environment = {
        "SNOWFLAKE_ACCOUNT": "test_account",
        "SNOWFLAKE_USER": "test_user",
        "SNOWFLAKE_PASSWORD": "test_password",
        "SNOWFLAKE_WAREHOUSE": "ECOMMERCE_WH",
        "SNOWFLAKE_ROLE": "C360_DEV_ROLE",
        "SNOWFLAKE_DATABASE": "C360_DEV",
    }

    for key, value in environment.items():
        monkeypatch.setenv(key, value)

    connection = MagicMock()
    cursor = connection.cursor.return_value

    connect = MagicMock(return_value=connection)

    monkeypatch.setattr(
        loader.snowflake.connector,
        "connect",
        connect,
    )

    return connection, cursor


def executed_sql(cursor):
    """Return normalized SQL statements executed by the loader."""

    return [" ".join(call.args[0].split()).upper() for call in cursor.execute.call_args_list]


def prepare_dry_run(cursor):
    cursor.fetchone.side_effect = [
        ("C360_DEV_ROLE", "C360_DEV"),
        (1,),  # Staged records
        (0,),  # Missing keys
        (0,),  # Incoming conflicting keys
        (0,),  # Existing conflicting keys
        (0,),  # New records
    ]


def test_dry_run_creates_temporary_stage(mocked_loader):
    """Dry-run must create a session-scoped temporary stage."""

    _, cursor = mocked_loader
    prepare_dry_run(cursor)

    loader.load_bronze("payments", dry_run=True)

    statements = executed_sql(cursor)

    assert any(
        sql.startswith("CREATE TEMPORARY STAGE C360_DEV.BRONZE.BRONZE_DRY_RUN_STAGE")
        for sql in statements
    )


def test_dry_run_protects_persistent_stage(mocked_loader):
    """Dry-run must not upload to the persistent stage."""

    _, cursor = mocked_loader
    prepare_dry_run(cursor)

    loader.load_bronze("payments", dry_run=True)

    statements = executed_sql(cursor)

    assert not any("BRONZE_UPLOAD_STAGE" in sql for sql in statements)

    assert any(sql.startswith("PUT ") and "BRONZE_DRY_RUN_STAGE" in sql for sql in statements)


def test_dry_run_disables_overwrite(mocked_loader):
    """Dry-run uploads must disable overwrite."""

    _, cursor = mocked_loader
    prepare_dry_run(cursor)

    loader.load_bronze("payments", dry_run=True)

    statements = executed_sql(cursor)

    put_statements = [sql for sql in statements if sql.startswith("PUT ")]

    assert len(put_statements) == 1
    assert "OVERWRITE=FALSE" in put_statements[0]
    assert "OVERWRITE=TRUE" not in put_statements[0]


def test_dry_run_copies_from_temporary_stage(mocked_loader):
    """COPY must read from the isolated temporary stage."""

    _, cursor = mocked_loader
    prepare_dry_run(cursor)

    loader.load_bronze("payments", dry_run=True)

    statements = executed_sql(cursor)

    assert any(
        sql.startswith("COPY INTO BRONZE_LOAD_STAGING") and "BRONZE_DRY_RUN_STAGE" in sql
        for sql in statements
    )


def test_dry_run_does_not_merge(mocked_loader):
    """Dry-run must not modify target table records."""

    connection, cursor = mocked_loader
    prepare_dry_run(cursor)

    loader.load_bronze("payments", dry_run=True)

    statements = executed_sql(cursor)

    assert not any(sql.startswith("MERGE INTO") for sql in statements)

    assert "BEGIN" not in statements

    connection.commit.assert_not_called()


def test_dry_run_closes_connection(mocked_loader):
    """Dry-run must close the cursor and Snowflake session."""

    connection, cursor = mocked_loader
    prepare_dry_run(cursor)

    loader.load_bronze("payments", dry_run=True)

    cursor.close.assert_called_once()
    connection.close.assert_called_once()


def test_normal_load_preserves_existing_behavior(mocked_loader):
    """Normal ingestion must retain its existing upload and MERGE flow."""

    connection, cursor = mocked_loader

    cursor.fetchone.side_effect = [
        ("C360_DEV_ROLE", "C360_DEV"),
        (1,),  # Staged records
        (0,),  # Missing keys
        (0,),  # Incoming conflicting keys
        (0,),  # Existing conflicting keys
        (1,),  # New records
        (1,),  # Existing target count response
        (1,),  # Existing target count response
    ]

    loader.load_bronze("payments", dry_run=False)

    statements = executed_sql(cursor)

    assert not any(sql.startswith("CREATE TEMPORARY STAGE") for sql in statements)

    assert any(
        sql.startswith("PUT ") and "BRONZE_UPLOAD_STAGE" in sql and "OVERWRITE=TRUE" in sql
        for sql in statements
    )

    assert any(sql.startswith("MERGE INTO C360_DEV.BRONZE.RAW_PAYMENTS") for sql in statements)

    connection.commit.assert_called_once()


@pytest.mark.parametrize(
    ("actual_role", "actual_database"),
    [
        ("C360_PROD_ROLE", "C360_DEV"),
        ("C360_DEV_ROLE", "C360_PROD"),
    ],
)
def test_environment_mismatch_prevents_upload(
    mocked_loader,
    actual_role,
    actual_database,
):
    """Environment mismatch must fail before any upload."""

    connection, cursor = mocked_loader

    cursor.fetchone.return_value = (
        actual_role,
        actual_database,
    )

    with pytest.raises(
        PermissionError,
        match="Snowflake environment or role mismatch",
    ):
        loader.load_bronze("payments", dry_run=True)

    statements = executed_sql(cursor)

    assert not any(
        sql.startswith("PUT ")
        or sql.startswith("CREATE TEMPORARY STAGE")
        or sql.startswith("MERGE INTO")
        for sql in statements
    )

    connection.commit.assert_not_called()
    cursor.close.assert_called_once()
    connection.close.assert_called_once()


@pytest.mark.parametrize(
    ("source", "components"),
    [
        ("payments", ("RAW_PAYLOAD:payment_id::STRING",)),
        ("ad_spend", ("RAW_PAYLOAD:spend_id::STRING",)),
        ("clickstream", ("RAW_PAYLOAD:event_id::STRING",)),
        ("mysql_cdc_customers", ("_BATCH_ID",)),
        ("mysql_cdc_orders", ("_BATCH_ID",)),
        ("mysql_cdc_order_items", ("_BATCH_ID",)),
        (
            "vendor_catalog",
            (
                "_BATCH_ID",
                "RAW_PAYLOAD:product_id::STRING",
            ),
        ),
        (
            "fx_rates",
            (
                "RAW_PAYLOAD:rate_date::STRING",
                "RAW_PAYLOAD:base_currency::STRING",
                "RAW_PAYLOAD:quote_currency::STRING",
            ),
        ),
    ],
)
def test_missing_key_condition_for_all_sources(source, components):
    """Every individual key component must be validated."""

    condition = loader.get_missing_key_condition(source, "s")

    for component in components:
        expression = f"s.{component}"

        assert f"NULLIF(TRIM({expression}), '') IS NULL" in condition

        if component.startswith("RAW_PAYLOAD:"):
            variant = expression.removesuffix("::STRING")

            assert f"IS_NULL_VALUE({variant})" in condition


def test_key_components_cover_all_sources():
    """Every supported source must have key component definitions."""

    assert set(loader.TABLES) == set(loader.KEYS)
    assert set(loader.TABLES) == set(loader.KEY_COMPONENTS)


def test_vendor_catalog_validates_both_key_components():
    """Vendor keys must validate batch ID and product ID separately."""

    condition = loader.get_missing_key_condition(
        "vendor_catalog",
        "s",
    )

    assert "NULLIF(TRIM(s._BATCH_ID), '') IS NULL" in condition

    assert "NULLIF(TRIM(s.RAW_PAYLOAD:product_id::STRING), '') IS NULL" in condition

    assert "IS_NULL_VALUE(s.RAW_PAYLOAD:product_id)" in condition
    assert " OR " in condition


def test_fx_rates_validates_all_three_key_components():
    """FX keys must validate all three individual components."""

    condition = loader.get_missing_key_condition(
        "fx_rates",
        "s",
    )

    for field in ("rate_date", "base_currency", "quote_currency"):
        assert f"NULLIF(TRIM(s.RAW_PAYLOAD:{field}::STRING), '') IS NULL" in condition

        assert f"IS_NULL_VALUE(s.RAW_PAYLOAD:{field})" in condition


def test_missing_key_condition_supports_table_alias():
    """Key validation must use the supplied table alias."""

    condition = loader.get_missing_key_condition(
        "vendor_catalog",
        "incoming",
    )

    assert "incoming._BATCH_ID" in condition
    assert "incoming.RAW_PAYLOAD:product_id" in condition


@pytest.mark.parametrize("dry_run", [True, False])
def test_missing_keys_prevent_merge(mocked_loader, dry_run):
    """Records with missing keys must fail before target insertion."""

    connection, cursor = mocked_loader

    cursor.fetchone.side_effect = [
        ("C360_DEV_ROLE", "C360_DEV"),
        (1,),  # Staged records
        (1,),  # Missing key records
    ]

    with pytest.raises(
        ValueError,
        match="1 records have missing deduplication keys",
    ):
        loader.load_bronze(
            "payments",
            dry_run=dry_run,
        )

    statements = executed_sql(cursor)

    assert not any(sql.startswith("MERGE INTO") for sql in statements)

    assert "BEGIN" not in statements

    connection.commit.assert_not_called()
    cursor.close.assert_called_once()
    connection.close.assert_called_once()


def test_loader_executes_individual_key_validation(mocked_loader):
    """Loader must execute the new missing-key SQL condition."""

    _, cursor = mocked_loader

    prepare_dry_run(cursor)

    loader.load_bronze("payments", dry_run=True)

    statements = executed_sql(cursor)

    expected_condition = loader.get_missing_key_condition(
        "payments",
        "s",
    ).upper()

    assert any(
        sql.startswith("SELECT COUNT(*) FROM BRONZE_LOAD_STAGING S") and expected_condition in sql
        for sql in statements
    )


@pytest.mark.parametrize("dry_run", [True, False])
def test_incoming_payload_conflicts_prevent_merge(
    mocked_loader,
    dry_run,
):
    """Conflicting incoming identities must prevent insertion."""

    connection, cursor = mocked_loader

    cursor.fetchone.side_effect = [
        ("C360_DEV_ROLE", "C360_DEV"),
        (1,),  # Staged records
        (0,),  # Missing keys
        (1,),  # Incoming conflicting keys
    ]

    with pytest.raises(
        ValueError,
        match="1 incoming deduplication keys have conflicting payloads",
    ):
        loader.load_bronze(
            "payments",
            dry_run=dry_run,
        )

    statements = executed_sql(cursor)

    assert not any(sql.startswith("MERGE INTO") for sql in statements)

    assert "BEGIN" not in statements

    connection.commit.assert_not_called()
    cursor.close.assert_called_once()
    connection.close.assert_called_once()


@pytest.mark.parametrize("dry_run", [True, False])
def test_existing_payload_conflicts_prevent_merge(
    mocked_loader,
    dry_run,
):
    """Conflicting existing identities must prevent insertion."""

    connection, cursor = mocked_loader

    cursor.fetchone.side_effect = [
        ("C360_DEV_ROLE", "C360_DEV"),
        (1,),  # Staged records
        (0,),  # Missing keys
        (0,),  # Incoming conflicting keys
        (1,),  # Existing conflicting keys
    ]

    with pytest.raises(
        ValueError,
        match="1 existing deduplication keys have conflicting payloads",
    ):
        loader.load_bronze(
            "payments",
            dry_run=dry_run,
        )

    statements = executed_sql(cursor)

    assert not any(sql.startswith("MERGE INTO") for sql in statements)

    assert "BEGIN" not in statements

    connection.commit.assert_not_called()
    cursor.close.assert_called_once()
    connection.close.assert_called_once()


def test_loader_executes_incoming_conflict_detection(
    mocked_loader,
):
    """Loader must detect different payloads for the same key."""

    _, cursor = mocked_loader

    prepare_dry_run(cursor)

    loader.load_bronze("payments", dry_run=True)

    statements = executed_sql(cursor)

    assert any(
        "HAVING COUNT(DISTINCT S.RAW_PAYLOAD) > 1" in sql
        and "GROUP BY S.RAW_PAYLOAD:PAYMENT_ID::STRING" in sql
        for sql in statements
    )


def test_loader_executes_existing_conflict_detection(
    mocked_loader,
):
    """Loader must compare incoming and existing raw payloads."""

    _, cursor = mocked_loader

    prepare_dry_run(cursor)

    loader.load_bronze("payments", dry_run=True)

    statements = executed_sql(cursor)

    assert any(
        "INNER JOIN RAW_PAYMENTS T" in sql
        and ("ON S.RAW_PAYLOAD:PAYMENT_ID::STRING = T.RAW_PAYLOAD:PAYMENT_ID::STRING") in sql
        and "S.RAW_PAYLOAD IS DISTINCT FROM T.RAW_PAYLOAD" in sql
        for sql in statements
    )


def test_conflict_detection_runs_before_merge(mocked_loader):
    """Both conflict checks must complete before target insertion."""

    _, cursor = mocked_loader

    cursor.fetchone.side_effect = [
        ("C360_DEV_ROLE", "C360_DEV"),
        (1,),
        (0,),
        (0,),
        (0,),
        (1,),
        (1,),
        (1,),
    ]

    loader.load_bronze("payments", dry_run=False)

    statements = executed_sql(cursor)

    incoming_index = next(
        i for i, sql in enumerate(statements) if "HAVING COUNT(DISTINCT S.RAW_PAYLOAD) > 1" in sql
    )

    existing_index = next(
        i
        for i, sql in enumerate(statements)
        if "S.RAW_PAYLOAD IS DISTINCT FROM T.RAW_PAYLOAD" in sql
    )

    merge_index = next(i for i, sql in enumerate(statements) if sql.startswith("MERGE INTO"))

    assert incoming_index < existing_index < merge_index
