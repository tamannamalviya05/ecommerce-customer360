"""Unit tests for quarantine replay."""

from copy import deepcopy
from unittest.mock import MagicMock

import pytest

from src.reprocessing import quarantine_replay as replay
from src.reprocessing.quarantine_replay import (
    SUPPORTED_SOURCES,
    validate_business_key,
    validate_payload,
    validate_vendor_catalog,
    verify_staging_record,
)


@pytest.fixture
def valid_payload():
    return {
        "spend_id": "ADS000650",
        "campaign_id": "CMP003",
        "campaign_name": "Summer Campaign",
        "channel": "google_ads",
        "spend_date": "2026-09-25",
        "spend_amount": 1495.54,
        "currency": "INR",
        "impressions": 25507,
        "clicks": 5694,
        "conversions": 4209,
    }


@pytest.fixture
def correction(valid_payload):
    original = deepcopy(valid_payload)
    original["currency"] = "XXX"

    return {
        "CORRECTION_ID": "correction-001",
        "QUARANTINE_ID": "quarantine-001",
        "QUARANTINE_KEY": "key-001",
        "SOURCE_TABLE": "RAW_AD_SPEND",
        "SOURCE_RECORD_ID": "ADS000650",
        "SOURCE_BATCH_ID": "batch-001",
        "ORIGINAL_PAYLOAD": original,
        "CORRECTED_PAYLOAD": valid_payload,
        "STATUS": "CORRECTED",
        "REPLAY_ATTEMPTS": 0,
    }


def make_existing_replay(correction):
    return {
        "CORRECTION_ID": correction["CORRECTION_ID"],
        "QUARANTINE_KEY": correction["QUARANTINE_KEY"],
        "SOURCE_TABLE": correction["SOURCE_TABLE"],
        "SOURCE_RECORD_ID": correction["SOURCE_RECORD_ID"],
        "SOURCE_BATCH_ID": correction["SOURCE_BATCH_ID"],
        "RAW_PAYLOAD": deepcopy(correction["CORRECTED_PAYLOAD"]),
    }


# ============================================================
# Payload validation tests
# ============================================================


def test_valid_ad_spend(valid_payload):
    assert replay.validate_ad_spend(valid_payload) == []


@pytest.mark.parametrize(
    ("field", "value", "expected_error"),
    [
        ("spend_id", "", "MISSING_SPEND_ID"),
        ("campaign_id", None, "MISSING_CAMPAIGN_ID"),
        ("campaign_name", "", "MISSING_CAMPAIGN_NAME"),
        ("channel", "", "MISSING_CHANNEL"),
        ("spend_date", "invalid", "INVALID_SPEND_DATE"),
        ("spend_date", None, "INVALID_SPEND_DATE"),
        ("spend_date", "20260925", "INVALID_SPEND_DATE"),
        ("spend_date", "2026-02-30", "INVALID_SPEND_DATE"),
        ("spend_amount", -100, "NEGATIVE_SPEND"),
        ("spend_amount", None, "NEGATIVE_SPEND"),
        ("spend_amount", "NaN", "NEGATIVE_SPEND"),
        ("spend_amount", "Infinity", "NEGATIVE_SPEND"),
        ("spend_amount", -0.001, "NEGATIVE_SPEND"),
        ("spend_amount", True, "NEGATIVE_SPEND"),
        (
            "spend_amount",
            "10000000000000000",
            "SPEND_AMOUNT_OUT_OF_RANGE",
        ),
        (
            "spend_amount",
            "9999999999999999.995",
            "SPEND_AMOUNT_OUT_OF_RANGE",
        ),
        ("currency", "XXX", "INVALID_CURRENCY"),
        ("currency", None, "INVALID_CURRENCY"),
        ("impressions", -1, "INVALID_CLICKS"),
        ("impressions", 1000.5, "INVALID_CLICKS"),
        ("impressions", None, "INVALID_CLICKS"),
        ("impressions", "1e26", "INVALID_CLICKS"),
        ("clicks", 1.5, "INVALID_CLICKS"),
        ("clicks", None, "INVALID_CLICKS"),
        ("clicks", 30000, "INVALID_CLICKS"),
        ("conversions", -1, "INVALID_CONVERSIONS"),
        ("conversions", None, "INVALID_CONVERSIONS"),
        ("conversions", 10.5, "INVALID_CONVERSIONS"),
        ("conversions", 6000, "INVALID_CONVERSIONS"),
        ("channel", "unknown_ads", "INVALID_CHANNEL"),
        ("channel", 123, "MISSING_CHANNEL"),
        ("channel", True, "MISSING_CHANNEL"),
        ("channel", "   ", "MISSING_CHANNEL"),
        ("spend_id", 123, "MISSING_SPEND_ID"),
        ("campaign_id", True, "MISSING_CAMPAIGN_ID"),
        ("campaign_name", 123, "MISSING_CAMPAIGN_NAME"),
        ("spend_date", "20261120", "INVALID_SPEND_DATE"),
        ("spend_date", "2026-2-01", "INVALID_SPEND_DATE"),
        ("spend_date", 20261120, "INVALID_SPEND_DATE"),
        ("spend_date", " 2026-11-20 ", "INVALID_SPEND_DATE"),
        ("currency", 123, "INVALID_CURRENCY"),
        ("currency", True, "INVALID_CURRENCY"),
        ("channel", None, "MISSING_CHANNEL"),
    ],
)
def test_invalid_ad_spend(
    valid_payload,
    field,
    value,
    expected_error,
):
    valid_payload[field] = value

    errors = replay.validate_ad_spend(valid_payload)

    assert errors == [expected_error]


@pytest.mark.parametrize(
    "channel",
    [
        "google_ads",
        "facebook_ads",
        "instagram_ads",
        "youtube_ads",
        " GOOGLE_ADS ",
        "Facebook_Ads",
    ],
)
def test_valid_ad_spend_channel_normalization(
    valid_payload,
    channel,
):
    valid_payload["channel"] = channel

    assert replay.validate_ad_spend(valid_payload) == []


@pytest.mark.parametrize(
    "currency",
    ["INR", "USD", "EUR", "GBP", "inr", " eur "],
)
def test_valid_currency_normalization(
    valid_payload,
    currency,
):
    valid_payload["currency"] = currency

    assert replay.validate_ad_spend(valid_payload) == []


def test_valid_zero_metrics(valid_payload):
    valid_payload.update(
        {
            "spend_amount": 0,
            "impressions": 0,
            "clicks": 0,
            "conversions": 0,
        }
    )

    assert replay.validate_ad_spend(valid_payload) == []


def test_valid_equal_metrics(valid_payload):
    valid_payload.update(
        {
            "impressions": 100,
            "clicks": 100,
            "conversions": 100,
        }
    )

    assert replay.validate_ad_spend(valid_payload) == []


def test_valid_maximum_spend_amount(valid_payload):
    valid_payload["spend_amount"] = "9999999999999999.99"

    assert replay.validate_ad_spend(valid_payload) == []


def test_validation_rule_priority(valid_payload):
    valid_payload["campaign_name"] = ""
    valid_payload["currency"] = "XXX"
    valid_payload["spend_amount"] = -100

    assert replay.validate_ad_spend(valid_payload) == ["MISSING_CAMPAIGN_NAME"]


def test_unsupported_source(valid_payload):
    with pytest.raises(ValueError, match="Unsupported source"):
        replay.validate_payload(
            "RAW_UNKNOWN",
            valid_payload,
        )


# ============================================================
# Replay state tests
# ============================================================


def test_ready_for_replay(monkeypatch, correction):
    monkeypatch.setattr(
        replay,
        "get_existing_replay",
        lambda *_: None,
    )

    result = replay.check_replay_state(
        MagicMock(),
        correction,
    )

    assert result == "READY_FOR_REPLAY"


def test_already_resolved(monkeypatch, correction):
    correction["STATUS"] = "RESOLVED"

    existing = make_existing_replay(correction)

    monkeypatch.setattr(
        replay,
        "get_existing_replay",
        lambda *_: existing,
    )

    result = replay.check_replay_state(
        MagicMock(),
        correction,
    )

    assert result == "ALREADY_RESOLVED"


def test_requires_reconciliation(monkeypatch, correction):
    existing = make_existing_replay(correction)

    monkeypatch.setattr(
        replay,
        "get_existing_replay",
        lambda *_: existing,
    )

    result = replay.check_replay_state(
        MagicMock(),
        correction,
    )

    assert result == "REQUIRES_RECONCILIATION"


def test_resolved_without_replay(monkeypatch, correction):
    correction["STATUS"] = "RESOLVED"

    monkeypatch.setattr(
        replay,
        "get_existing_replay",
        lambda *_: None,
    )

    with pytest.raises(
        ValueError,
        match="Resolved correction has no replay record",
    ):
        replay.check_replay_state(
            MagicMock(),
            correction,
        )


def test_replay_payload_mismatch(monkeypatch, correction):
    existing = make_existing_replay(correction)
    existing["RAW_PAYLOAD"]["currency"] = "USD"

    monkeypatch.setattr(
        replay,
        "get_existing_replay",
        lambda *_: existing,
    )

    with pytest.raises(
        ValueError,
        match="payload",
    ):
        replay.check_replay_state(
            MagicMock(),
            correction,
        )


def test_replay_identity_mismatch(monkeypatch, correction):
    existing = make_existing_replay(correction)
    existing["SOURCE_RECORD_ID"] = "ADS999999"

    monkeypatch.setattr(
        replay,
        "get_existing_replay",
        lambda *_: existing,
    )

    with pytest.raises(
        ValueError,
        match="identity mismatch",
    ):
        replay.check_replay_state(
            MagicMock(),
            correction,
        )


def test_duplicate_replay_detection():
    connection = MagicMock()
    cursor = connection.cursor.return_value.__enter__.return_value

    cursor.fetchall.return_value = [
        {"REPLAY_ID": "replay-001"},
        {"REPLAY_ID": "replay-002"},
    ]

    with pytest.raises(
        ValueError,
        match="Duplicate replay",
    ):
        replay.get_existing_replay(
            connection,
            "correction-001",
        )


# ============================================================
# Transaction workflow tests
# ============================================================


@pytest.fixture
def workflow(monkeypatch, correction):
    monkeypatch.setenv("SNOWFLAKE_DATABASE", "C360_DEV")
    monkeypatch.setenv("SNOWFLAKE_ROLE", "C360_DEV_ROLE")

    connection = MagicMock()

    functions = {
        "get_connection": MagicMock(return_value=connection),
        "get_correction": MagicMock(return_value=correction),
        "verify_original_record": MagicMock(),
        "check_replay_state": MagicMock(return_value="READY_FOR_REPLAY"),
        "get_quarantine_status": MagicMock(return_value="PENDING"),
        "insert_replay": MagicMock(),
        "verify_staging_record": MagicMock(),
        "resolve_correction": MagicMock(),
    }

    for name, mock_function in functions.items():
        monkeypatch.setattr(
            replay,
            name,
            mock_function,
        )

    return connection, functions


def test_dry_run(workflow):
    connection, functions = workflow

    result = replay.replay_correction("correction-001")

    assert result == "DRY_RUN_READY_FOR_REPLAY"

    functions["insert_replay"].assert_not_called()
    functions["resolve_correction"].assert_not_called()

    connection.commit.assert_not_called()
    connection.rollback.assert_called_once()
    connection.close.assert_called_once()


def test_successful_replay(workflow):
    connection, functions = workflow

    result = replay.replay_correction(
        "correction-001",
        dry_run=False,
    )

    assert result == "RESOLVED"

    functions["insert_replay"].assert_called_once()
    functions["verify_staging_record"].assert_called_once()
    functions["resolve_correction"].assert_called_once()

    connection.commit.assert_called_once()
    connection.rollback.assert_not_called()
    connection.close.assert_called_once()


def test_existing_replay_reconciliation(workflow):
    connection, functions = workflow

    functions["check_replay_state"].return_value = "REQUIRES_RECONCILIATION"

    result = replay.replay_correction(
        "correction-001",
        dry_run=False,
    )

    assert result == "RESOLVED"

    functions["insert_replay"].assert_not_called()
    functions["resolve_correction"].assert_called_once()

    connection.commit.assert_called_once()


def test_already_resolved_workflow(workflow):
    connection, functions = workflow

    functions["check_replay_state"].return_value = "ALREADY_RESOLVED"

    functions["get_quarantine_status"].return_value = "RESOLVED"

    result = replay.replay_correction(
        "correction-001",
        dry_run=False,
    )

    assert result == "ALREADY_RESOLVED"

    functions["insert_replay"].assert_not_called()
    functions["resolve_correction"].assert_not_called()

    connection.commit.assert_not_called()
    connection.rollback.assert_called_once()


def test_rollback_on_staging_failure(workflow):
    connection, functions = workflow

    functions["verify_staging_record"].side_effect = RuntimeError("Staging verification failed")

    with pytest.raises(
        RuntimeError,
        match="Staging verification failed",
    ):
        replay.replay_correction(
            "correction-001",
            dry_run=False,
        )

    functions["resolve_correction"].assert_not_called()

    connection.commit.assert_not_called()
    connection.rollback.assert_called_once()
    connection.close.assert_called_once()


def test_rollback_on_resolution_failure(workflow):
    connection, functions = workflow

    functions["resolve_correction"].side_effect = RuntimeError("Resolution failed")

    with pytest.raises(
        RuntimeError,
        match="Resolution failed",
    ):
        replay.replay_correction(
            "correction-001",
            dry_run=False,
        )


# ============================================================
# Payment fixtures
# ============================================================


@pytest.fixture
def valid_payment_payload():
    return {
        "payment_id": "PAY000650",
        "order_id": "1000001",
        "customer_id": 1000002,
        "amount": 1495.54,
        "currency": "INR",
        "payment_method": "upi",
        "payment_status": "SUCCESS",
        "transaction_timestamp": "2026-11-25T10:00:00+00:00",
    }


@pytest.fixture
def payment_correction(valid_payment_payload):
    original = deepcopy(valid_payment_payload)
    original["amount"] = -1495.54

    return {
        "CORRECTION_ID": "payment-correction-001",
        "QUARANTINE_ID": "payment-quarantine-001",
        "QUARANTINE_KEY": "payment-key-001",
        "SOURCE_TABLE": "RAW_PAYMENTS",
        "SOURCE_RECORD_ID": "PAY000650",
        "SOURCE_BATCH_ID": "payment-batch-001",
        "ORIGINAL_PAYLOAD": original,
        "CORRECTED_PAYLOAD": valid_payment_payload,
        "STATUS": "CORRECTED",
        "REPLAY_ATTEMPTS": 0,
    }


# ============================================================
# Payment payload validation tests
# ============================================================


def test_valid_payment(valid_payment_payload):
    assert replay.validate_payment(valid_payment_payload) == []


@pytest.mark.parametrize(
    ("field", "value", "expected_error"),
    [
        # Payment ID
        ("payment_id", None, "MISSING_PAYMENT_ID"),
        ("payment_id", "", "MISSING_PAYMENT_ID"),
        ("payment_id", "   ", "MISSING_PAYMENT_ID"),
        # Order ID
        ("order_id", None, "MISSING_ORDER_ID"),
        ("order_id", "", "MISSING_ORDER_ID"),
        ("order_id", "   ", "MISSING_ORDER_ID"),
        # Amount
        ("amount", None, "INVALID_AMOUNT"),
        ("amount", 0, "INVALID_AMOUNT"),
        ("amount", -100, "INVALID_AMOUNT"),
        ("amount", "abc", "INVALID_AMOUNT"),
        ("amount", "NaN", "INVALID_AMOUNT"),
        ("amount", "Infinity", "INVALID_AMOUNT"),
        ("amount", True, "INVALID_AMOUNT"),
        ("amount", 0.001, "INVALID_AMOUNT"),
        ("amount", -0.001, "INVALID_AMOUNT"),
        (
            "amount",
            "10000000000000000",
            "AMOUNT_OUT_OF_RANGE",
        ),
        (
            "amount",
            "9999999999999999.995",
            "AMOUNT_OUT_OF_RANGE",
        ),
        # Payment status
        ("payment_status", None, "UNKNOWN_PAYMENT_STATUS"),
        ("payment_status", "", "UNKNOWN_PAYMENT_STATUS"),
        ("payment_status", "UNKNOWN", "UNKNOWN_PAYMENT_STATUS"),
        # Customer ID
        ("customer_id", None, "INVALID_CUSTOMER_ID"),
        ("customer_id", 0, "INVALID_CUSTOMER_ID"),
        ("customer_id", -1, "INVALID_CUSTOMER_ID"),
        ("customer_id", 1000001.5, "INVALID_CUSTOMER_ID"),
        ("customer_id", "abc", "INVALID_CUSTOMER_ID"),
        ("customer_id", True, "INVALID_CUSTOMER_ID"),
        ("customer_id", "1e26", "INVALID_CUSTOMER_ID"),
        # Currency
        ("currency", None, "INVALID_CURRENCY"),
        ("currency", "", "INVALID_CURRENCY"),
        ("currency", "XXX", "INVALID_CURRENCY"),
        # Payment method
        ("payment_method", None, "MISSING_PAYMENT_METHOD"),
        ("payment_method", "", "MISSING_PAYMENT_METHOD"),
        ("payment_method", "   ", "MISSING_PAYMENT_METHOD"),
        # Transaction timestamp
        (
            "transaction_timestamp",
            None,
            "INVALID_TRANSACTION_TIMESTAMP",
        ),
        (
            "transaction_timestamp",
            "invalid",
            "INVALID_TRANSACTION_TIMESTAMP",
        ),
        (
            "transaction_timestamp",
            "2026-11-25T10:00:00",
            "INVALID_TRANSACTION_TIMESTAMP",
        ),
        (
            "transaction_timestamp",
            "2026-02-30T10:00:00+00:00",
            "INVALID_TRANSACTION_TIMESTAMP",
        ),
    ],
)
def test_invalid_payment(
    valid_payment_payload,
    field,
    value,
    expected_error,
):
    valid_payment_payload[field] = value

    assert replay.validate_payment(valid_payment_payload) == [expected_error]


@pytest.mark.parametrize(
    "currency",
    ["INR", "USD", "EUR", "GBP", "inr", " eur "],
)
def test_payment_currency_normalization(
    valid_payment_payload,
    currency,
):
    valid_payment_payload["currency"] = currency

    assert replay.validate_payment(valid_payment_payload) == []


@pytest.mark.parametrize(
    "status",
    [
        "SUCCESS",
        "FAILED",
        "PENDING",
        "REFUNDED",
        "success",
        " SUCCESS ",
    ],
)
def test_valid_payment_status(
    valid_payment_payload,
    status,
):
    valid_payment_payload["payment_status"] = status

    assert replay.validate_payment(valid_payment_payload) == []


@pytest.mark.parametrize(
    "amount",
    [
        "0.005",
        "0.01",
        "500.75",
        "9999999999999999.99",
    ],
)
def test_valid_payment_amount(
    valid_payment_payload,
    amount,
):
    valid_payment_payload["amount"] = amount

    assert replay.validate_payment(valid_payment_payload) == []


@pytest.mark.parametrize(
    "timestamp",
    [
        "2026-11-25T10:00:00+00:00",
        "2026-11-25T10:00:00Z",
        "2026-11-25T15:30:00+05:30",
    ],
)
def test_valid_payment_timestamp(
    valid_payment_payload,
    timestamp,
):
    valid_payment_payload["transaction_timestamp"] = timestamp

    assert replay.validate_payment(valid_payment_payload) == []


def test_payment_validation_priority(valid_payment_payload):
    valid_payment_payload["order_id"] = ""
    valid_payment_payload["amount"] = -100
    valid_payment_payload["currency"] = "XXX"

    assert replay.validate_payment(valid_payment_payload) == ["MISSING_ORDER_ID"]


# ============================================================
# Source routing tests
# ============================================================


def test_payment_source_routing(valid_payment_payload):
    assert (
        replay.validate_payload(
            "RAW_PAYMENTS",
            valid_payment_payload,
        )
        == []
    )


def test_ad_spend_source_routing(valid_payload):
    assert (
        replay.validate_payload(
            "RAW_AD_SPEND",
            valid_payload,
        )
        == []
    )


def test_supported_replay_sources():
    assert "RAW_AD_SPEND" in replay.SUPPORTED_SOURCES
    assert "RAW_PAYMENTS" in replay.SUPPORTED_SOURCES


# ============================================================
# Business key validation tests
# ============================================================


def test_valid_payment_business_key(payment_correction):
    replay.validate_business_key(payment_correction)


def test_valid_ad_spend_business_key(correction):
    replay.validate_business_key(correction)


def test_payment_business_key_mismatch(payment_correction):
    payment_correction["CORRECTED_PAYLOAD"]["payment_id"] = "PAY999999"

    with pytest.raises(
        ValueError,
        match="Corrected business key mismatch",
    ):
        replay.validate_business_key(payment_correction)


def test_missing_original_business_key(payment_correction):
    payment_correction["SOURCE_RECORD_ID"] = None

    with pytest.raises(
        ValueError,
        match="Corrected business key mismatch",
    ):
        replay.validate_business_key(payment_correction)


def test_missing_corrected_business_key(payment_correction):
    payment_correction["CORRECTED_PAYLOAD"].pop("payment_id")

    with pytest.raises(
        ValueError,
        match="Corrected business key mismatch",
    ):
        replay.validate_business_key(payment_correction)


# ============================================================
# Original Bronze record verification tests
# ============================================================


def test_verify_original_payment(payment_correction):
    connection = MagicMock()
    cursor = connection.cursor.return_value.__enter__.return_value

    cursor.fetchone.side_effect = [(1,), (1,)]

    replay.verify_original_record(
        connection,
        payment_correction,
    )

    assert cursor.execute.call_count == 2

    query = cursor.execute.call_args_list[0].args[0]

    assert "BRONZE.RAW_PAYMENTS" in query
    assert "RAW_PAYLOAD:payment_id" in query


def test_verify_original_ad_spend(correction):
    connection = MagicMock()
    cursor = connection.cursor.return_value.__enter__.return_value

    cursor.fetchone.side_effect = [(1,), (1,)]

    replay.verify_original_record(
        connection,
        correction,
    )

    query = cursor.execute.call_args_list[0].args[0]

    assert "BRONZE.RAW_AD_SPEND" in query
    assert "RAW_PAYLOAD:spend_id" in query


@pytest.mark.parametrize("count", [0, 2])
def test_invalid_original_payment_count(
    payment_correction,
    count,
):
    connection = MagicMock()
    cursor = connection.cursor.return_value.__enter__.return_value

    cursor.fetchone.return_value = (count,)

    with pytest.raises(
        ValueError,
        match="Expected one matching original record",
    ):
        replay.verify_original_record(
            connection,
            payment_correction,
        )


def test_duplicate_original_payment_identity(
    payment_correction,
):
    connection = MagicMock()
    cursor = connection.cursor.return_value.__enter__.return_value

    cursor.fetchone.side_effect = [(1,), (2,)]

    with pytest.raises(
        ValueError,
        match="Original record identity is not unique",
    ):
        replay.verify_original_record(
            connection,
            payment_correction,
        )

    assert cursor.execute.call_count == 2


def test_insert_invalid_payment_replay(payment_correction):
    connection = MagicMock()

    payment_correction["CORRECTED_PAYLOAD"]["amount"] = -100

    with pytest.raises(
        ValueError,
        match="Corrected payload validation failed",
    ):
        replay.insert_replay(
            connection,
            payment_correction,
        )

    connection.cursor.assert_not_called()


# ============================================================
# Staging verification tests
# ============================================================


def test_verify_payment_staging(payment_correction):
    connection = MagicMock()
    cursor = connection.cursor.return_value.__enter__.return_value

    cursor.fetchone.return_value = (1,)

    replay.verify_staging_record(
        connection,
        payment_correction,
    )

    query, parameters = cursor.execute.call_args.args

    assert "STAGING.STG_PAYMENTS" in query
    assert "PAYMENT_ID" in query.upper()
    assert "CUSTOMER_ID" in query
    assert "ORDER_ID" in query
    assert "AMOUNT" in query
    assert "PAYMENT_STATUS" in query
    assert "PAYMENT_METHOD" in query
    assert "TRANSACTION_TIMESTAMP" in query

    assert parameters == (
        "PAY000650",
        "replay_payment-correction-001",
        "INR",
        "1000001",
        1000002,
        "1495.54",
        "SUCCESS",
        "upi",
        "2026-11-25T10:00:00+00:00",
    )


@pytest.mark.parametrize("count", [0, 2])
def test_payment_staging_verification_failure(
    payment_correction,
    count,
):
    connection = MagicMock()
    cursor = connection.cursor.return_value.__enter__.return_value

    cursor.fetchone.return_value = (count,)

    with pytest.raises(
        RuntimeError,
        match="Staging verification failed",
    ):
        replay.verify_staging_record(
            connection,
            payment_correction,
        )


# ============================================================
# Payment transaction workflow tests
# ============================================================


@pytest.fixture
def payment_workflow(monkeypatch, payment_correction):
    monkeypatch.setenv("SNOWFLAKE_DATABASE", "C360_DEV")
    monkeypatch.setenv("SNOWFLAKE_ROLE", "C360_DEV_ROLE")

    connection = MagicMock()
    cursor = connection.cursor.return_value.__enter__.return_value
    cursor.fetchone.return_value = (1,)

    functions = {
        "get_connection": MagicMock(return_value=connection),
        "get_correction": MagicMock(return_value=payment_correction),
        "verify_original_record": MagicMock(),
        "check_replay_state": MagicMock(return_value="READY_FOR_REPLAY"),
        "get_quarantine_status": MagicMock(return_value="PENDING"),
        "insert_replay": MagicMock(),
        "verify_staging_record": MagicMock(),
        "resolve_correction": MagicMock(),
    }

    for name, mock_function in functions.items():
        monkeypatch.setattr(
            replay,
            name,
            mock_function,
        )

    return connection, functions


def test_payment_dry_run(payment_workflow):
    connection, functions = payment_workflow

    result = replay.replay_correction(
        "payment-correction-001",
    )

    assert result == "DRY_RUN_READY_FOR_REPLAY"

    functions["insert_replay"].assert_not_called()
    functions["resolve_correction"].assert_not_called()

    connection.commit.assert_not_called()
    connection.rollback.assert_called_once()
    connection.close.assert_called_once()


def test_successful_payment_replay(payment_workflow):
    connection, functions = payment_workflow

    result = replay.replay_correction(
        "payment-correction-001",
        dry_run=False,
    )

    assert result == "RESOLVED"

    functions["insert_replay"].assert_called_once()
    functions["verify_staging_record"].assert_called_once()
    functions["resolve_correction"].assert_called_once()

    connection.commit.assert_called_once()
    connection.rollback.assert_not_called()
    connection.close.assert_called_once()


def test_payment_replay_reconciliation(payment_workflow):
    connection, functions = payment_workflow

    functions["check_replay_state"].return_value = "REQUIRES_RECONCILIATION"

    result = replay.replay_correction(
        "payment-correction-001",
        dry_run=False,
    )

    assert result == "RESOLVED"

    functions["insert_replay"].assert_not_called()
    functions["verify_staging_record"].assert_called_once()
    functions["resolve_correction"].assert_called_once()

    connection.commit.assert_called_once()


def test_payment_replay_idempotency(payment_workflow):
    connection, functions = payment_workflow

    functions["check_replay_state"].return_value = "ALREADY_RESOLVED"

    functions["get_quarantine_status"].return_value = "RESOLVED"

    result = replay.replay_correction(
        "payment-correction-001",
        dry_run=False,
    )

    assert result == "ALREADY_RESOLVED"

    functions["insert_replay"].assert_not_called()
    functions["resolve_correction"].assert_not_called()

    connection.commit.assert_not_called()
    connection.rollback.assert_called_once()


def test_payment_replay_staging_rollback(payment_workflow):
    connection, functions = payment_workflow

    functions["verify_staging_record"].side_effect = RuntimeError(
        "Payment staging verification failed"
    )

    with pytest.raises(
        RuntimeError,
        match="Payment staging verification failed",
    ):
        replay.replay_correction(
            "payment-correction-001",
            dry_run=False,
        )

    functions["resolve_correction"].assert_not_called()

    connection.commit.assert_not_called()
    connection.rollback.assert_called_once()
    connection.close.assert_called_once()


def test_payment_replay_resolution_rollback(payment_workflow):
    connection, functions = payment_workflow

    functions["resolve_correction"].side_effect = RuntimeError("Payment resolution failed")

    with pytest.raises(
        RuntimeError,
        match="Payment resolution failed",
    ):
        replay.replay_correction(
            "payment-correction-001",
            dry_run=False,
        )

    connection.commit.assert_not_called()
    connection.rollback.assert_called_once()
    connection.close.assert_called_once()


@pytest.mark.parametrize("dry_run", [True, False])
def test_payment_workflow_unknown_order(
    payment_workflow,
    dry_run,
):
    connection, functions = payment_workflow

    cursor = connection.cursor.return_value.__enter__.return_value
    cursor.fetchone.return_value = (0,)

    with pytest.raises(ValueError, match="ORDER_NOT_FOUND"):
        replay.replay_correction(
            "payment-correction-001",
            dry_run=dry_run,
        )

    functions["check_replay_state"].assert_not_called()
    functions["insert_replay"].assert_not_called()
    functions["verify_staging_record"].assert_not_called()
    functions["resolve_correction"].assert_not_called()

    connection.commit.assert_not_called()
    connection.rollback.assert_called_once()
    connection.close.assert_called_once()


@pytest.mark.parametrize(
    "dry_run, expected",
    [
        (True, "DRY_RUN_READY_FOR_REPLAY"),
        (False, "RESOLVED"),
    ],
)
def test_payment_workflow_known_order(
    payment_workflow,
    payment_correction,
    dry_run,
    expected,
):
    connection, functions = payment_workflow

    cursor = connection.cursor.return_value.__enter__.return_value
    cursor.fetchone.return_value = (1,)

    result = replay.replay_correction(
        "payment-correction-001",
        dry_run=dry_run,
    )

    assert result == expected

    reference_calls = [
        call
        for call in cursor.execute.call_args_list
        if any(
            table in call.args[0]
            for table in (
                "STAGING.INT_KNOWN_ORDERS",
                "STAGING.INT_KNOWN_ORDER_CUSTOMERS",
                "STAGING.INT_KNOWN_CUSTOMERS",
            )
        )
    ]

    assert len(reference_calls) == 3

    expected_order_id = int(payment_correction["CORRECTED_PAYLOAD"]["order_id"])

    expected_customer_id = int(payment_correction["CORRECTED_PAYLOAD"]["customer_id"])

    assert "STAGING.INT_KNOWN_ORDERS" in reference_calls[0].args[0]
    assert reference_calls[0].args[1] == (expected_order_id,)

    assert "STAGING.INT_KNOWN_ORDER_CUSTOMERS" in reference_calls[1].args[0]
    assert reference_calls[1].args[1] == (
        expected_order_id,
        expected_customer_id,
    )

    assert "STAGING.INT_KNOWN_CUSTOMERS" in reference_calls[2].args[0]
    assert reference_calls[2].args[1] == (expected_customer_id,)

    if dry_run:
        functions["insert_replay"].assert_not_called()
        functions["resolve_correction"].assert_not_called()

        connection.commit.assert_not_called()
        connection.rollback.assert_called_once()

    else:
        functions["insert_replay"].assert_called_once()
        functions["verify_staging_record"].assert_called_once()
        functions["resolve_correction"].assert_called_once()

        connection.commit.assert_called_once()
        connection.rollback.assert_not_called()

    connection.close.assert_called_once()


@pytest.mark.parametrize("dry_run", [True, False])
def test_payment_workflow_order_lookup_failure(
    payment_workflow,
    dry_run,
):
    connection, functions = payment_workflow

    cursor = connection.cursor.return_value.__enter__.return_value

    def execute_side_effect(sql, *args, **kwargs):
        if "STAGING.INT_KNOWN_ORDERS" in sql:
            raise RuntimeError("Payment order lookup failed")

    cursor.execute.side_effect = execute_side_effect

    with pytest.raises(
        RuntimeError,
        match="Payment order lookup failed",
    ):
        replay.replay_correction(
            "payment-correction-001",
            dry_run=dry_run,
        )

    functions["check_replay_state"].assert_not_called()
    functions["insert_replay"].assert_not_called()
    functions["verify_staging_record"].assert_not_called()
    functions["resolve_correction"].assert_not_called()

    connection.commit.assert_not_called()
    connection.rollback.assert_called_once()
    connection.close.assert_called_once()


# ============================================================
# Environment isolation tests
# ============================================================


@pytest.mark.parametrize(
    "database",
    ["C360_PROD", "UNKNOWN_DATABASE"],
)
def test_confirmed_replay_environment_restriction(
    monkeypatch,
    database,
):
    monkeypatch.setenv(
        "SNOWFLAKE_DATABASE",
        database,
    )

    monkeypatch.setenv(
        "SNOWFLAKE_ROLE",
        "C360_PROD_ROLE",
    )

    connection_mock = MagicMock()

    monkeypatch.setattr(
        replay,
        "get_connection",
        connection_mock,
    )

    with pytest.raises(
        PermissionError,
        match="Confirmed replay is restricted to DEV and TEST",
    ):
        replay.replay_correction(
            "test-correction-id",
            dry_run=False,
        )

    connection_mock.assert_not_called()


def test_confirmed_replay_missing_environment(monkeypatch):
    monkeypatch.delenv(
        "SNOWFLAKE_DATABASE",
        raising=False,
    )

    connection_mock = MagicMock()

    monkeypatch.setattr(
        replay,
        "get_connection",
        connection_mock,
    )

    with pytest.raises(
        PermissionError,
        match="Confirmed replay is restricted to DEV and TEST",
    ):
        replay.replay_correction(
            "payment-correction-001",
            dry_run=False,
        )

    connection_mock.assert_not_called()


@pytest.fixture
def valid_vendor_payload():
    return {
        "product_id": "1000001",
        "product_name": "Laptop",
        "sku": "SKU1000001",
        "vendor_id": "V001",
        "brand": "Dell",
        "category": "Electronics",
        "list_price": 50000.00,
        "stock_quantity": 20,
        "currency": "INR",
        "updated_at": "2026-11-12T10:00:00+00:00",
    }


@pytest.mark.parametrize(
    "field,value,expected_error",
    [
        ("product_id", None, "MISSING_PRODUCT_ID"),
        ("product_id", "", "MISSING_PRODUCT_ID"),
        ("product_id", "  ", "MISSING_PRODUCT_ID"),
        ("product_name", None, "MISSING_PRODUCT_NAME"),
        ("product_name", "", "MISSING_PRODUCT_NAME"),
        ("sku", None, "MISSING_SKU"),
        ("sku", "", "MISSING_SKU"),
        ("vendor_id", None, "MISSING_VENDOR_ID"),
        ("vendor_id", "", "MISSING_VENDOR_ID"),
        ("list_price", None, "INVALID_LIST_PRICE"),
        ("list_price", -100, "INVALID_LIST_PRICE"),
        ("list_price", 0, "INVALID_LIST_PRICE"),
        ("list_price", "abc", "INVALID_LIST_PRICE"),
        ("list_price", "NaN", "INVALID_LIST_PRICE"),
        ("list_price", True, "INVALID_LIST_PRICE"),
        ("list_price", "0.001", "INVALID_LIST_PRICE"),
        (
            "list_price",
            "10000000000000000",
            "LIST_PRICE_OUT_OF_RANGE",
        ),
        (
            "list_price",
            "9999999999999999.995",
            "LIST_PRICE_OUT_OF_RANGE",
        ),
        ("stock_quantity", None, "INVALID_STOCK_QUANTITY"),
        ("stock_quantity", -1, "INVALID_STOCK_QUANTITY"),
        ("stock_quantity", 1.5, "INVALID_STOCK_QUANTITY"),
        ("stock_quantity", "abc", "INVALID_STOCK_QUANTITY"),
        ("stock_quantity", True, "INVALID_STOCK_QUANTITY"),
        ("currency", None, "INVALID_CURRENCY"),
        ("currency", "XXX", "INVALID_CURRENCY"),
        ("currency", "", "INVALID_CURRENCY"),
        ("brand", None, "MISSING_BRAND"),
        ("brand", "", "MISSING_BRAND"),
        ("brand", "  ", "MISSING_BRAND"),
        ("category", None, "MISSING_CATEGORY"),
        ("category", "", "MISSING_CATEGORY"),
        ("category", "  ", "MISSING_CATEGORY"),
        ("updated_at", None, "INVALID_UPDATED_AT"),
        ("updated_at", "invalid", "INVALID_UPDATED_AT"),
        (
            "updated_at",
            "2026-11-12T10:00:00",
            "INVALID_UPDATED_AT",
        ),
    ],
)
def test_vendor_catalog_invalid_payload(
    valid_vendor_payload,
    field,
    value,
    expected_error,
):
    payload = valid_vendor_payload.copy()
    payload[field] = value

    assert validate_vendor_catalog(payload) == [expected_error]


@pytest.mark.parametrize(
    "field,value",
    [
        ("currency", "INR"),
        ("currency", "USD"),
        ("currency", "EUR"),
        ("currency", "GBP"),
        ("currency", " inr "),
        ("stock_quantity", 0),
        ("stock_quantity", 1000000),
        ("stock_quantity", "20"),
        ("list_price", "0.01"),
        ("list_price", "9999999999999999.99"),
        ("updated_at", "2026-11-12T10:00:00Z"),
    ],
)
def test_vendor_catalog_valid_payload(
    valid_vendor_payload,
    field,
    value,
):
    payload = valid_vendor_payload.copy()
    payload[field] = value

    assert validate_vendor_catalog(payload) == []


def test_vendor_catalog_validator_routing(
    valid_vendor_payload,
):
    assert (
        validate_payload(
            "RAW_VENDOR_CATALOG",
            valid_vendor_payload,
        )
        == []
    )


def test_vendor_catalog_supported_source():
    assert "RAW_VENDOR_CATALOG" in SUPPORTED_SOURCES


def test_vendor_catalog_preserves_business_key(
    valid_vendor_payload,
):
    correction = {
        "SOURCE_TABLE": "RAW_VENDOR_CATALOG",
        "SOURCE_RECORD_ID": "1000001",
        "CORRECTED_PAYLOAD": valid_vendor_payload,
    }

    validate_business_key(correction)


def test_vendor_catalog_rejects_changed_business_key(
    valid_vendor_payload,
):
    correction = {
        "SOURCE_TABLE": "RAW_VENDOR_CATALOG",
        "SOURCE_RECORD_ID": "1000002",
        "CORRECTED_PAYLOAD": valid_vendor_payload,
    }

    with pytest.raises(
        ValueError,
        match="Corrected business key mismatch",
    ):
        validate_business_key(correction)


def test_vendor_catalog_verify_staging_record(
    valid_vendor_payload,
):
    connection = MagicMock()
    cursor = connection.cursor.return_value.__enter__.return_value
    cursor.fetchone.return_value = (1,)

    correction = {
        "CORRECTION_ID": "vendor-correction-001",
        "SOURCE_TABLE": "RAW_VENDOR_CATALOG",
        "SOURCE_RECORD_ID": "1000001",
        "SOURCE_BATCH_ID": "vendor_catalog_2026-11-12",
        "CORRECTED_PAYLOAD": valid_vendor_payload,
    }

    verify_staging_record(connection, correction)

    sql, params = cursor.execute.call_args.args

    assert "STAGING.STG_VENDOR_CATALOG" in sql
    assert "BATCH_ID = %s" in sql
    assert "REPLAY_BATCH_ID = %s" in sql

    assert params[0] == "1000001"
    assert params[1] == "vendor_catalog_2026-11-12"
    assert params[2] == "replay_vendor-correction-001"


@pytest.mark.parametrize("record_count", [0, 2])
def test_vendor_catalog_staging_verification_failure(
    valid_vendor_payload,
    record_count,
):
    connection = MagicMock()
    cursor = connection.cursor.return_value.__enter__.return_value
    cursor.fetchone.return_value = (record_count,)

    correction = {
        "CORRECTION_ID": "vendor-correction-001",
        "SOURCE_TABLE": "RAW_VENDOR_CATALOG",
        "SOURCE_RECORD_ID": "1000001",
        "SOURCE_BATCH_ID": "vendor_catalog_2026-11-12",
        "CORRECTED_PAYLOAD": valid_vendor_payload,
    }

    with pytest.raises(
        RuntimeError,
        match="Staging verification failed",
    ):
        verify_staging_record(connection, correction)


@pytest.fixture
def valid_clickstream_payload():
    return {
        "event_id": "EV001",
        "session_id": "S001",
        "customer_id": 1000001,
        "product_id": 1000002,
        "event_type": "product_view",
        "event_timestamp": "2026-11-25T09:00:00+00:00",
        "page_url": "/products/1000002",
        "device_type": "desktop",
        "referrer": "direct",
    }


@pytest.mark.parametrize(
    "field,value,expected_error",
    [
        ("event_id", None, "MISSING_EVENT_ID"),
        ("event_id", "", "MISSING_EVENT_ID"),
        ("event_id", "   ", "MISSING_EVENT_ID"),
        ("session_id", None, "MISSING_SESSION_ID"),
        ("session_id", "", "MISSING_SESSION_ID"),
        ("session_id", "   ", "MISSING_SESSION_ID"),
        ("event_type", None, "INVALID_EVENT_TYPE"),
        ("event_type", "", "INVALID_EVENT_TYPE"),
        ("event_type", "unknown", "INVALID_EVENT_TYPE"),
        ("event_timestamp", None, "INVALID_EVENT_TIMESTAMP"),
        ("event_timestamp", "invalid", "INVALID_EVENT_TIMESTAMP"),
        (
            "event_timestamp",
            "2026-11-25T09:00:00",
            "INVALID_EVENT_TIMESTAMP",
        ),
        ("customer_id", None, "INVALID_CUSTOMER_ID"),
        ("customer_id", 0, "INVALID_CUSTOMER_ID"),
        ("customer_id", -1, "INVALID_CUSTOMER_ID"),
        ("customer_id", 1000001.5, "INVALID_CUSTOMER_ID"),
        ("customer_id", "abc", "INVALID_CUSTOMER_ID"),
        ("customer_id", True, "INVALID_CUSTOMER_ID"),
        ("customer_id", "NaN", "INVALID_CUSTOMER_ID"),
        ("customer_id", "Infinity", "INVALID_CUSTOMER_ID"),
        ("customer_id", 10**26, "INVALID_CUSTOMER_ID"),
        ("device_type", None, "INVALID_DEVICE_TYPE"),
        ("device_type", "", "INVALID_DEVICE_TYPE"),
        ("device_type", "television", "INVALID_DEVICE_TYPE"),
        ("product_id", None, "MISSING_PRODUCT_ID"),
        ("product_id", "null", "MISSING_PRODUCT_ID"),
        ("product_id", 0, "INVALID_PRODUCT_ID"),
        ("product_id", -1, "INVALID_PRODUCT_ID"),
        ("product_id", 1000002.5, "INVALID_PRODUCT_ID"),
        ("product_id", "abc", "INVALID_PRODUCT_ID"),
        ("product_id", "", "INVALID_PRODUCT_ID"),
        ("product_id", True, "INVALID_PRODUCT_ID"),
        ("product_id", "NaN", "INVALID_PRODUCT_ID"),
        ("product_id", 10**26, "INVALID_PRODUCT_ID"),
        ("page_url", None, "MISSING_PAGE_URL"),
        ("page_url", "", "MISSING_PAGE_URL"),
        ("page_url", "   ", "MISSING_PAGE_URL"),
        ("referrer", None, "INVALID_REFERRER"),
        ("referrer", "", "INVALID_REFERRER"),
        ("referrer", "unknown", "INVALID_REFERRER"),
    ],
)
def test_invalid_clickstream_payload(
    valid_clickstream_payload,
    field,
    value,
    expected_error,
):
    payload = valid_clickstream_payload.copy()
    payload[field] = value

    assert replay.validate_clickstream(payload) == [expected_error]


@pytest.mark.parametrize(
    "field,value",
    [
        ("event_type", "product_view"),
        ("event_type", "add_to_cart"),
        ("event_type", "remove_from_cart"),
        ("event_type", "purchase"),
        ("event_type", " PRODUCT_VIEW "),
        ("device_type", "mobile"),
        ("device_type", "tablet"),
        ("device_type", " MOBILE "),
        ("referrer", "google"),
        ("referrer", "facebook"),
        ("referrer", "email"),
        ("referrer", "instagram"),
        ("referrer", " GOOGLE "),
        ("customer_id", "1000001"),
        ("product_id", "1000002"),
        ("event_timestamp", "2026-11-25T09:00:00Z"),
    ],
)
def test_valid_clickstream_payload(
    valid_clickstream_payload,
    field,
    value,
):
    payload = valid_clickstream_payload.copy()
    payload[field] = value

    assert replay.validate_clickstream(payload) == []


@pytest.mark.parametrize(
    "event_type",
    ["page_view", "checkout_started"],
)
def test_clickstream_nullable_product_id(
    valid_clickstream_payload,
    event_type,
):
    payload = valid_clickstream_payload.copy()
    payload["event_type"] = event_type
    payload["product_id"] = None
    payload["page_url"] = "/"

    assert replay.validate_clickstream(payload) == []


@pytest.mark.parametrize(
    "event_type",
    [
        "product_view",
        "add_to_cart",
        "remove_from_cart",
        "purchase",
    ],
)
def test_clickstream_required_product_id(
    valid_clickstream_payload,
    event_type,
):
    payload = valid_clickstream_payload.copy()
    payload["event_type"] = event_type
    payload.pop("product_id")

    assert replay.validate_clickstream(payload) == ["MISSING_PRODUCT_ID"]


def test_clickstream_invalid_optional_product_id(
    valid_clickstream_payload,
):
    payload = valid_clickstream_payload.copy()
    payload["event_type"] = "page_view"
    payload["product_id"] = "invalid"

    assert replay.validate_clickstream(payload) == ["INVALID_PRODUCT_ID"]


def test_clickstream_validation_priority(
    valid_clickstream_payload,
):
    payload = valid_clickstream_payload.copy()
    payload["event_id"] = ""
    payload["customer_id"] = -1
    payload["device_type"] = "invalid"

    assert replay.validate_clickstream(payload) == ["MISSING_EVENT_ID"]


@pytest.fixture
def clickstream_correction(valid_clickstream_payload):
    return {
        "CORRECTION_ID": "clickstream-correction-001",
        "QUARANTINE_ID": "clickstream-quarantine-001",
        "QUARANTINE_KEY": "clickstream-key-001",
        "SOURCE_TABLE": "RAW_CLICKSTREAM",
        "SOURCE_RECORD_ID": "EV001",
        "SOURCE_BATCH_ID": "clickstream-batch-001",
        "CORRECTED_PAYLOAD": valid_clickstream_payload.copy(),
        "STATUS": "CORRECTED",
        "REPLAY_ATTEMPTS": 0,
    }


def test_clickstream_supported_source():
    assert "RAW_CLICKSTREAM" in replay.SUPPORTED_SOURCES

    assert replay.SOURCE_CONFIG["RAW_CLICKSTREAM"] == {
        "business_key": "event_id",
        "staging_table": "STG_CLICKSTREAM",
    }


def test_clickstream_validation_routing(
    valid_clickstream_payload,
):
    assert (
        replay.validate_payload(
            "RAW_CLICKSTREAM",
            valid_clickstream_payload,
        )
        == []
    )


def test_clickstream_invalid_validation_routing(
    valid_clickstream_payload,
):
    payload = valid_clickstream_payload.copy()
    payload["device_type"] = "invalid"

    assert replay.validate_payload(
        "RAW_CLICKSTREAM",
        payload,
    ) == ["INVALID_DEVICE_TYPE"]


def test_clickstream_business_key_preserved(
    clickstream_correction,
):
    replay.validate_business_key(clickstream_correction)


def test_clickstream_business_key_mismatch(
    clickstream_correction,
):
    clickstream_correction["CORRECTED_PAYLOAD"]["event_id"] = "EV999"

    with pytest.raises(
        ValueError,
        match="Corrected business key mismatch",
    ):
        replay.validate_business_key(clickstream_correction)


def test_verify_clickstream_staging_record(
    clickstream_correction,
):
    connection = MagicMock()

    cursor = connection.cursor.return_value.__enter__.return_value

    cursor.fetchone.return_value = (1,)

    replay.verify_staging_record(
        connection,
        clickstream_correction,
    )

    query, parameters = cursor.execute.call_args.args

    assert "STAGING.STG_CLICKSTREAM" in query
    assert "EQUAL_NULL" in query
    assert parameters[0] == "EV001"
    assert parameters[1] == ("replay_clickstream-correction-001")
    assert parameters[2] == "S001"
    assert parameters[3] == 1000001
    assert parameters[4] == "1000002"
    assert parameters[5] == "product_view"


def test_verify_clickstream_nullable_product(
    clickstream_correction,
):
    payload = clickstream_correction["CORRECTED_PAYLOAD"]

    payload["event_type"] = "page_view"
    payload["product_id"] = None
    payload["page_url"] = "/"

    connection = MagicMock()

    cursor = connection.cursor.return_value.__enter__.return_value

    cursor.fetchone.return_value = (1,)

    replay.verify_staging_record(
        connection,
        clickstream_correction,
    )

    query, parameters = cursor.execute.call_args.args

    assert "EQUAL_NULL" in query
    assert parameters[4] is None
    assert parameters[5] == "page_view"


@pytest.mark.parametrize("record_count", [0, 2])
def test_verify_clickstream_invalid_staging_count(
    clickstream_correction,
    record_count,
):
    connection = MagicMock()

    cursor = connection.cursor.return_value.__enter__.return_value

    cursor.fetchone.return_value = (record_count,)

    with pytest.raises(RuntimeError):
        replay.verify_staging_record(
            connection,
            clickstream_correction,
        )


@pytest.mark.parametrize(
    "database,role",
    [
        ("C360_DEV", "C360_DEV_ROLE"),
        ("C360_TEST", "C360_TEST_ROLE"),
    ],
)
def test_confirmed_replay_allowed_environment(
    monkeypatch,
    database,
    role,
):
    monkeypatch.setenv("SNOWFLAKE_DATABASE", database)
    monkeypatch.setenv("SNOWFLAKE_ROLE", role)

    connection_mock = MagicMock(side_effect=RuntimeError("Connection checkpoint"))

    monkeypatch.setattr(
        replay,
        "get_connection",
        connection_mock,
    )

    with pytest.raises(
        RuntimeError,
        match="Connection checkpoint",
    ):
        replay.replay_correction(
            "test-correction-id",
            dry_run=False,
        )

    connection_mock.assert_called_once()


@pytest.mark.parametrize(
    "database,role",
    [
        ("C360_PROD", "C360_PROD_ROLE"),
        ("UNKNOWN_DB", "C360_DEV_ROLE"),
        ("", "C360_DEV_ROLE"),
    ],
)
def test_confirmed_replay_blocked_database(
    monkeypatch,
    database,
    role,
):
    monkeypatch.setenv("SNOWFLAKE_DATABASE", database)
    monkeypatch.setenv("SNOWFLAKE_ROLE", role)

    connection_mock = MagicMock()

    monkeypatch.setattr(
        replay,
        "get_connection",
        connection_mock,
    )

    with pytest.raises(
        PermissionError,
        match="Confirmed replay is restricted to DEV and TEST",
    ):
        replay.replay_correction(
            "test-correction-id",
            dry_run=False,
        )

    connection_mock.assert_not_called()


@pytest.mark.parametrize(
    "database,role",
    [
        ("C360_DEV", "C360_TEST_ROLE"),
        ("C360_TEST", "C360_DEV_ROLE"),
        ("C360_TEST", "C360_PROD_ROLE"),
        ("C360_DEV", "ACCOUNTADMIN"),
        ("C360_TEST", "SYSADMIN"),
        ("C360_TEST", ""),
    ],
)
def test_confirmed_replay_role_mismatch(
    monkeypatch,
    database,
    role,
):
    monkeypatch.setenv("SNOWFLAKE_DATABASE", database)
    monkeypatch.setenv("SNOWFLAKE_ROLE", role)

    connection_mock = MagicMock()

    monkeypatch.setattr(
        replay,
        "get_connection",
        connection_mock,
    )

    with pytest.raises(
        PermissionError,
        match="Replay role mismatch",
    ):
        replay.replay_correction(
            "test-correction-id",
            dry_run=False,
        )

    connection_mock.assert_not_called()


@pytest.mark.parametrize(
    "missing_variable",
    [
        "SNOWFLAKE_DATABASE",
        "SNOWFLAKE_ROLE",
    ],
)
def test_confirmed_replay_missing_environment_variable(
    monkeypatch,
    missing_variable,
):
    monkeypatch.setenv(
        "SNOWFLAKE_DATABASE",
        "C360_TEST",
    )

    monkeypatch.setenv(
        "SNOWFLAKE_ROLE",
        "C360_TEST_ROLE",
    )

    monkeypatch.delenv(
        missing_variable,
        raising=False,
    )

    connection_mock = MagicMock()

    monkeypatch.setattr(
        replay,
        "get_connection",
        connection_mock,
    )

    with pytest.raises(PermissionError):
        replay.replay_correction(
            "test-correction-id",
            dry_run=False,
        )

    connection_mock.assert_not_called()


# ============================================================
# Customer CDC staging and replay identity tests
# ============================================================


@pytest.fixture
def customer_cdc_staging_correction():
    customer_data = {
        "customer_id": 1000001,
        "first_name": " John ",
        "last_name": " Smith ",
        "email": " JOHN@EXAMPLE.COM ",
        "city": " Ahmedabad ",
        "country": " India ",
        "created_at": "2026-11-01T10:00:00+00:00",
        "updated_at": "2026-11-02T10:00:00+00:00",
    }

    payload = {
        "payload": {
            "op": "c",
            "before": None,
            "after": customer_data,
            "source": {
                "file": "mysql-bin.000001",
                "pos": 100,
                "row": 0,
            },
            "ts_ms": 1793613600000,
        }
    }

    return {
        "CORRECTION_ID": "customer-correction-001",
        "QUARANTINE_ID": "customer-quarantine-001",
        "QUARANTINE_KEY": "customer-key-001",
        "SOURCE_TABLE": "RAW_CDC_CUSTOMERS",
        "SOURCE_RECORD_ID": "1000001",
        "SOURCE_BATCH_ID": ("ecommerce.ecommerce.customers-0-100"),
        "ORIGINAL_PAYLOAD": deepcopy(payload),
        "CORRECTED_PAYLOAD": payload,
        "STATUS": "CORRECTED",
        "REPLAY_ATTEMPTS": 0,
    }


@pytest.mark.parametrize("operation", ["c", "u", "r", "d"])
def test_verify_customer_cdc_staging_record(
    customer_cdc_staging_correction,
    operation,
):
    correction = customer_cdc_staging_correction
    envelope = correction["CORRECTED_PAYLOAD"]["payload"]

    envelope["op"] = operation

    if operation == "d":
        envelope["before"] = envelope["after"]
        envelope["after"] = None

    connection = MagicMock()
    cursor = connection.cursor.return_value.__enter__.return_value
    cursor.fetchone.return_value = (1,)

    replay.verify_staging_record(connection, correction)

    query, parameters = cursor.execute.call_args.args

    assert "STAGING.INT_CUSTOMER_CDC_HISTORY" in query
    assert "CDC_EVENT_ID = %s" in query
    assert "REPLAY_BATCH_ID = %s" in query
    assert "IS_REPLAYED = TRUE" in query
    assert "SOURCE_SYSTEM = 'quarantine_replay'" in query
    assert "KAFKA_TOPIC = %s" in query
    assert "KAFKA_PARTITION = %s" in query
    assert "KAFKA_OFFSET = %s" in query
    assert "EQUAL_NULL" in query

    assert parameters[0] == 1000001
    assert parameters[1] == correction["SOURCE_BATCH_ID"]
    assert parameters[2] == correction["SOURCE_BATCH_ID"]
    assert parameters[3] == "replay_customer-correction-001"
    assert parameters[4] == operation
    assert parameters[5] == (operation == "d")
    assert parameters[6] == "ecommerce.ecommerce.customers"
    assert parameters[7] == 0
    assert parameters[8] == 100

    assert parameters[9] == " John "
    assert parameters[10] == " Smith "
    assert parameters[11] == " JOHN@EXAMPLE.COM "
    assert parameters[12] == " Ahmedabad "
    assert parameters[13] == " India "
    assert parameters[14] == "2026-11-01T10:00:00+00:00"
    assert parameters[15] == "2026-11-02T10:00:00+00:00"


def test_verify_customer_cdc_nullable_fields(
    customer_cdc_staging_correction,
):
    correction = customer_cdc_staging_correction

    customer_data = correction["CORRECTED_PAYLOAD"]["payload"]["after"]

    customer_data["city"] = None
    customer_data["country"] = None

    connection = MagicMock()
    cursor = connection.cursor.return_value.__enter__.return_value
    cursor.fetchone.return_value = (1,)

    replay.verify_staging_record(connection, correction)

    query, parameters = cursor.execute.call_args.args

    assert "EQUAL_NULL(CITY" in query
    assert "EQUAL_NULL(COUNTRY" in query
    assert parameters[12] is None
    assert parameters[13] is None


@pytest.mark.parametrize("record_count", [0, 2])
def test_verify_customer_cdc_invalid_staging_count(
    customer_cdc_staging_correction,
    record_count,
):
    connection = MagicMock()
    cursor = connection.cursor.return_value.__enter__.return_value
    cursor.fetchone.return_value = (record_count,)

    with pytest.raises(
        RuntimeError,
        match="Staging verification failed",
    ):
        replay.verify_staging_record(
            connection,
            customer_cdc_staging_correction,
        )


@pytest.mark.parametrize("conflict_count", [1, 2])
def test_customer_cdc_conflicting_replay_identity(
    customer_cdc_staging_correction,
    conflict_count,
):
    connection = MagicMock()
    cursor = connection.cursor.return_value.__enter__.return_value
    cursor.fetchone.return_value = (conflict_count,)

    with pytest.raises(
        ValueError,
        match="Conflicting Customer CDC Kafka identity",
    ):
        replay.verify_customer_replay_identity(
            connection,
            customer_cdc_staging_correction,
        )


def test_customer_cdc_no_conflicting_replay_identity(
    customer_cdc_staging_correction,
):
    correction = customer_cdc_staging_correction

    connection = MagicMock()
    cursor = connection.cursor.return_value.__enter__.return_value
    cursor.fetchone.return_value = (0,)

    replay.verify_customer_replay_identity(
        connection,
        correction,
    )

    query, parameters = cursor.execute.call_args.args

    assert "BRONZE.REPLAYED_RECORDS" in query
    assert "RAW_CDC_CUSTOMERS" in query
    assert "SOURCE_BATCH_ID = %s" in query
    assert "CORRECTION_ID <> %s" in query

    assert parameters == (
        correction["SOURCE_BATCH_ID"],
        correction["CORRECTION_ID"],
    )


def test_customer_replay_identity_skips_non_cdc_source(
    correction,
):
    connection = MagicMock()

    replay.verify_customer_replay_identity(
        connection,
        correction,
    )

    connection.cursor.assert_not_called()


# ============================================================
# Replay referential integrity tests
# ============================================================


@pytest.fixture
def order_reference_payload():
    return {
        "payload": {
            "op": "c",
            "after": {
                "order_id": 1001,
                "customer_id": 101,
                "order_status": "COMPLETED",
                "total_amount": 500.00,
                "created_at": "2026-11-25T09:00:00Z",
                "updated_at": "2026-11-25T10:00:00Z",
            },
        },
    }


@pytest.mark.parametrize("operation", ["c", "u", "r"])
@pytest.mark.parametrize(
    ("customer_count", "expected"),
    [
        (1, []),
        (0, ["CUSTOMER_NOT_FOUND"]),
    ],
)
def test_order_referential_integrity(
    order_reference_payload,
    operation,
    customer_count,
    expected,
):
    connection = MagicMock()
    cursor = connection.cursor.return_value.__enter__.return_value
    cursor.fetchone.return_value = (customer_count,)

    order_reference_payload["payload"]["op"] = operation

    result = replay.validate_referential_integrity(
        connection,
        "RAW_CDC_ORDERS",
        order_reference_payload,
    )

    assert result == expected

    cursor.execute.assert_called_once()

    query, parameters = cursor.execute.call_args.args

    assert "STAGING.INT_KNOWN_CUSTOMERS" in query
    assert parameters == (101,)


@pytest.mark.parametrize(
    "customer_id",
    [
        None,
        -101,
        0,
        101.5,
        "abc",
        True,
        "NaN",
        "Infinity",
        "100000000000000000000000000",
    ],
)
def test_order_reference_invalid_customer_id(
    order_reference_payload,
    customer_id,
):
    connection = MagicMock()

    order_reference_payload["payload"]["after"]["customer_id"] = customer_id

    result = replay.validate_referential_integrity(
        connection,
        "RAW_CDC_ORDERS",
        order_reference_payload,
    )

    assert result == ["INVALID_CUSTOMER_ID"]

    connection.cursor.assert_not_called()


def test_order_reference_delete_event():
    connection = MagicMock()

    payload = {
        "payload": {
            "op": "d",
            "before": {
                "order_id": 1001,
            },
        },
    }

    result = replay.validate_referential_integrity(
        connection,
        "RAW_CDC_ORDERS",
        payload,
    )

    assert result == []

    connection.cursor.assert_not_called()


@pytest.mark.parametrize(
    "source_table",
    [
        "RAW_AD_SPEND",
        "RAW_VENDOR_CATALOG",
        "RAW_CLICKSTREAM",
        "RAW_CDC_CUSTOMERS",
        "RAW_FX_RATES",
    ],
)
def test_reference_validation_other_sources(source_table):
    connection = MagicMock()

    result = replay.validate_referential_integrity(
        connection,
        source_table,
        {},
    )

    assert result == []
    connection.cursor.assert_not_called()


@pytest.mark.parametrize(
    "order_id, expected",
    [
        (None, ["MISSING_ORDER_ID"]),
        ("", ["MISSING_ORDER_ID"]),
        ("   ", ["MISSING_ORDER_ID"]),
        ("abc", ["INVALID_ORDER_ID"]),
        ("101.5", ["INVALID_ORDER_ID"]),
        ("1e2", ["INVALID_ORDER_ID"]),
        ("0", ["INVALID_ORDER_ID"]),
        ("-101", ["INVALID_ORDER_ID"]),
        (True, ["INVALID_ORDER_ID"]),
        ("9" * 39, ["INVALID_ORDER_ID"]),
    ],
)
def test_payment_reference_invalid_order_id(
    order_id,
    expected,
):
    connection = MagicMock()

    result = replay.validate_referential_integrity(
        connection,
        "RAW_PAYMENTS",
        {"order_id": order_id},
    )

    assert result == expected
    connection.cursor.assert_not_called()


@pytest.mark.parametrize(
    "order_id",
    ["101", 101, " 101 ", "000101"],
)
@pytest.mark.parametrize(
    "order_count, relationship_count, customer_count, expected",
    [
        (1, 1, 1, []),
        (0, 0, 0, ["ORDER_NOT_FOUND"]),
        (1, 0, 0, ["CUSTOMER_MISMATCH"]),
        (1, 1, 0, ["CUSTOMER_NOT_FOUND"]),
    ],
)
def test_payment_reference_lookup(
    order_id,
    order_count,
    relationship_count,
    customer_count,
    expected,
):
    connection = MagicMock()
    cursor = connection.cursor.return_value.__enter__.return_value

    cursor.fetchone.side_effect = [
        (order_count,),
        (relationship_count,),
        (customer_count,),
    ]

    result = replay.validate_referential_integrity(
        connection,
        "RAW_PAYMENTS",
        {
            "order_id": order_id,
            "customer_id": 1000001,
        },
    )

    assert result == expected

    calls = cursor.execute.call_args_list

    assert "STAGING.INT_KNOWN_ORDERS" in calls[0].args[0]
    assert calls[0].args[1] == (101,)

    if order_count == 0:
        assert len(calls) == 1
        return

    assert "STAGING.INT_KNOWN_ORDER_CUSTOMERS" in calls[1].args[0]
    assert calls[1].args[1] == (101, 1000001)

    if relationship_count == 0:
        assert len(calls) == 2
        return

    assert len(calls) == 3
    assert "STAGING.INT_KNOWN_CUSTOMERS" in calls[2].args[0]
    assert calls[2].args[1] == (1000001,)


@pytest.mark.parametrize(
    "customer_id",
    [
        None,
        "",
        " ",
        "abc",
        0,
        -1,
        1000001.5,
        "1000001.5",
        True,
        "9" * 39,
    ],
)
def test_payment_reference_invalid_customer_id(
    customer_id,
):
    connection = MagicMock()

    result = replay.validate_referential_integrity(
        connection,
        "RAW_PAYMENTS",
        {
            "order_id": "101",
            "customer_id": customer_id,
        },
    )

    assert result == ["INVALID_CUSTOMER_ID"]
    connection.cursor.assert_not_called()


def test_payment_reference_missing_customer_id():
    connection = MagicMock()

    result = replay.validate_referential_integrity(
        connection,
        "RAW_PAYMENTS",
        {"order_id": "101"},
    )

    assert result == ["INVALID_CUSTOMER_ID"]
    connection.cursor.assert_not_called()


@pytest.mark.parametrize(
    "order_id, expected",
    [
        (None, ["MISSING_ORDER_ID"]),
        ("", ["MISSING_ORDER_ID"]),
        (" ", ["MISSING_ORDER_ID"]),
        ("abc", ["INVALID_ORDER_ID"]),
        ("0", ["INVALID_ORDER_ID"]),
        ("-101", ["INVALID_ORDER_ID"]),
        ("101.5", ["INVALID_ORDER_ID"]),
        ("1e2", ["INVALID_ORDER_ID"]),
        ("9" * 39, ["INVALID_ORDER_ID"]),
        (True, ["INVALID_ORDER_ID"]),
    ],
)
def test_payment_order_id_field_validation(
    valid_payment_payload,
    order_id,
    expected,
):
    valid_payment_payload["order_id"] = order_id

    assert replay.validate_payment(valid_payment_payload) == expected


@pytest.mark.parametrize(
    "order_id",
    ["101", 101, " 101 ", "000101"],
)
def test_payment_valid_order_id_normalization(
    valid_payment_payload,
    order_id,
):
    valid_payment_payload["order_id"] = order_id

    assert replay.validate_payment(valid_payment_payload) == []


def test_payment_missing_order_id_field(
    valid_payment_payload,
):
    valid_payment_payload.pop("order_id", None)

    assert replay.validate_payment(valid_payment_payload) == ["MISSING_ORDER_ID"]


def test_order_reference_database_failure(
    order_reference_payload,
):
    connection = MagicMock()
    cursor = connection.cursor.return_value.__enter__.return_value

    cursor.execute.side_effect = RuntimeError("Snowflake lookup failed")

    with pytest.raises(
        RuntimeError,
        match="Snowflake lookup failed",
    ):
        replay.validate_referential_integrity(
            connection,
            "RAW_CDC_ORDERS",
            order_reference_payload,
        )


# ============================================================
# Order referential integrity workflow tests
# ============================================================


@pytest.fixture
def order_reference_workflow(
    workflow,
    correction,
    order_reference_payload,
    monkeypatch,
):
    connection, functions = workflow

    correction.update(
        {
            "SOURCE_TABLE": "RAW_CDC_ORDERS",
            "SOURCE_RECORD_ID": "1001",
            "SOURCE_BATCH_ID": "ecommerce.ecommerce.orders-0-100",
            "ORIGINAL_PAYLOAD": deepcopy(order_reference_payload),
            "CORRECTED_PAYLOAD": deepcopy(order_reference_payload),
        }
    )

    correction["ORIGINAL_PAYLOAD"]["payload"]["after"]["customer_id"] = 999999

    identity_mock = MagicMock()

    monkeypatch.setattr(
        replay,
        "verify_order_replay_identity",
        identity_mock,
    )

    functions["verify_order_replay_identity"] = identity_mock

    return connection, functions


@pytest.mark.parametrize("dry_run", [True, False])
def test_order_workflow_unknown_customer(
    order_reference_workflow,
    dry_run,
):
    connection, functions = order_reference_workflow

    cursor = connection.cursor.return_value.__enter__.return_value
    cursor.fetchone.return_value = (0,)

    with pytest.raises(
        ValueError,
        match="CUSTOMER_NOT_FOUND",
    ):
        replay.replay_correction(
            "correction-001",
            dry_run=dry_run,
        )

    functions["check_replay_state"].assert_not_called()
    functions["insert_replay"].assert_not_called()
    functions["verify_staging_record"].assert_not_called()
    functions["resolve_correction"].assert_not_called()

    connection.commit.assert_not_called()
    connection.rollback.assert_called_once()
    connection.close.assert_called_once()


def test_order_workflow_known_customer_dry_run(
    order_reference_workflow,
):
    connection, functions = order_reference_workflow

    cursor = connection.cursor.return_value.__enter__.return_value
    cursor.fetchone.return_value = (1,)

    result = replay.replay_correction(
        "correction-001",
        dry_run=True,
    )

    assert result == "DRY_RUN_READY_FOR_REPLAY"

    functions["check_replay_state"].assert_called_once()
    functions["insert_replay"].assert_not_called()
    functions["resolve_correction"].assert_not_called()

    connection.commit.assert_not_called()
    connection.rollback.assert_called_once()
    connection.close.assert_called_once()


def test_order_workflow_known_customer_confirmed(
    order_reference_workflow,
):
    connection, functions = order_reference_workflow

    cursor = connection.cursor.return_value.__enter__.return_value
    cursor.fetchone.return_value = (1,)

    result = replay.replay_correction(
        "correction-001",
        dry_run=False,
    )

    assert result == "RESOLVED"

    functions["insert_replay"].assert_called_once()
    functions["verify_staging_record"].assert_called_once()
    functions["resolve_correction"].assert_called_once()

    connection.commit.assert_called_once()
    connection.rollback.assert_not_called()
    connection.close.assert_called_once()


def test_order_workflow_staging_failure_rollback(
    order_reference_workflow,
):
    connection, functions = order_reference_workflow

    cursor = connection.cursor.return_value.__enter__.return_value
    cursor.fetchone.return_value = (1,)

    functions["verify_staging_record"].side_effect = RuntimeError("Staging verification failed")

    with pytest.raises(
        RuntimeError,
        match="Staging verification failed",
    ):
        replay.replay_correction(
            "correction-001",
            dry_run=False,
        )

    functions["insert_replay"].assert_called_once()
    functions["verify_staging_record"].assert_called_once()
    functions["resolve_correction"].assert_not_called()

    connection.commit.assert_not_called()
    connection.rollback.assert_called_once()
    connection.close.assert_called_once()


@pytest.fixture
def order_item_reference_payload():
    return {
        "payload": {
            "op": "c",
            "after": {
                "order_item_id": 1,
                "order_id": 101,
                "product_id": 201,
                "quantity": 2,
                "unit_price": 500,
                "discount_amount": 0,
                "tax_amount": 0,
                "shipping_amount": 0,
                "line_total": 1000,
                "created_at": "2026-11-25T09:00:00+00:00",
                "updated_at": "2026-11-25T10:00:00+00:00",
            },
        },
    }


@pytest.mark.parametrize("operation", ["c", "u", "r"])
@pytest.mark.parametrize(
    "order_count, product_count, expected",
    [
        (1, 1, []),
        (0, 1, ["ORDER_NOT_FOUND"]),
        (1, 0, ["PRODUCT_NOT_FOUND"]),
        (0, 0, ["ORDER_NOT_FOUND"]),
    ],
)
def test_order_item_reference_lookup(
    order_item_reference_payload,
    operation,
    order_count,
    product_count,
    expected,
):
    connection = MagicMock()
    cursor = connection.cursor.return_value.__enter__.return_value

    cursor.fetchone.side_effect = [
        (order_count,),
        (product_count,),
    ]

    order_item_reference_payload["payload"]["op"] = operation

    result = replay.validate_referential_integrity(
        connection,
        "RAW_CDC_ORDER_ITEMS",
        order_item_reference_payload,
    )

    assert result == expected

    expected_calls = 1 if order_count == 0 else 2

    assert cursor.execute.call_count == expected_calls
    assert cursor.fetchone.call_count == expected_calls

    order_sql, order_parameters = cursor.execute.call_args_list[0].args

    assert "STAGING.INT_KNOWN_ORDERS" in order_sql
    assert "WHERE ORDER_ID = %s" in order_sql
    assert order_parameters == (101,)

    if order_count != 0:
        product_sql, product_parameters = cursor.execute.call_args_list[1].args

        assert "STAGING.INT_KNOWN_PRODUCTS" in product_sql
        assert "WHERE PRODUCT_ID = %s" in product_sql
        assert product_parameters == (201,)


@pytest.mark.parametrize(
    "invalid_order_id",
    [
        None,
        0,
        -1,
        "abc",
        101.5,
        "",
        True,
        "NaN",
        "Infinity",
        "100000000000000000000000000",
    ],
)
def test_order_item_reference_invalid_order_id(
    order_item_reference_payload,
    invalid_order_id,
):
    connection = MagicMock()

    order_item_reference_payload["payload"]["after"]["order_id"] = invalid_order_id

    result = replay.validate_referential_integrity(
        connection,
        "RAW_CDC_ORDER_ITEMS",
        order_item_reference_payload,
    )

    assert result == ["INVALID_ORDER_ID"]

    connection.cursor.assert_not_called()


def test_order_item_reference_missing_order_id(
    order_item_reference_payload,
):
    connection = MagicMock()

    del order_item_reference_payload["payload"]["after"]["order_id"]

    result = replay.validate_referential_integrity(
        connection,
        "RAW_CDC_ORDER_ITEMS",
        order_item_reference_payload,
    )

    assert result == ["INVALID_ORDER_ID"]

    connection.cursor.assert_not_called()


@pytest.mark.parametrize(
    "before",
    [
        {"order_item_id": 1},
        {"order_item_id": 1, "order_id": 999999},
        {"order_item_id": 1, "order_id": None},
    ],
)
def test_order_item_reference_delete_operation(before):
    connection = MagicMock()

    payload = {
        "payload": {
            "op": "d",
            "before": before,
        },
    }

    result = replay.validate_referential_integrity(
        connection,
        "RAW_CDC_ORDER_ITEMS",
        payload,
    )

    assert result == []

    connection.cursor.assert_not_called()


def test_order_item_reference_database_failure(
    order_item_reference_payload,
):
    connection = MagicMock()
    cursor = connection.cursor.return_value.__enter__.return_value

    cursor.execute.side_effect = RuntimeError("Snowflake lookup failed")

    with pytest.raises(
        RuntimeError,
        match="Snowflake lookup failed",
    ):
        replay.validate_referential_integrity(
            connection,
            "RAW_CDC_ORDER_ITEMS",
            order_item_reference_payload,
        )


@pytest.mark.parametrize(
    "payload",
    [
        {},
        {"payload": {"op": "x"}},
        {"payload": {"op": "c", "after": None}},
    ],
)
def test_order_item_reference_invalid_cdc_payload(payload):
    connection = MagicMock()

    with pytest.raises(
        ValueError,
        match="INVALID_CDC_OPERATION|INVALID_ORDER_ITEM_ID",
    ):
        replay.validate_referential_integrity(
            connection,
            "RAW_CDC_ORDER_ITEMS",
            payload,
        )

    connection.cursor.assert_not_called()


# ============================================================
# Order Item referential integrity workflow tests
# ============================================================


@pytest.fixture
def order_item_reference_workflow(
    workflow,
    correction,
    order_item_reference_payload,
    monkeypatch,
):
    connection, functions = workflow

    correction.update(
        {
            "SOURCE_TABLE": "RAW_CDC_ORDER_ITEMS",
            "SOURCE_RECORD_ID": "1",
            "SOURCE_BATCH_ID": ("ecommerce.ecommerce.order_items-0-100"),
            "ORIGINAL_PAYLOAD": deepcopy(order_item_reference_payload),
            "CORRECTED_PAYLOAD": deepcopy(order_item_reference_payload),
        }
    )

    correction["ORIGINAL_PAYLOAD"]["payload"]["after"]["order_id"] = 999999

    identity_mock = MagicMock()

    monkeypatch.setattr(
        replay,
        "verify_order_item_replay_identity",
        identity_mock,
    )

    functions["verify_order_item_replay_identity"] = identity_mock

    return connection, functions


@pytest.mark.parametrize("dry_run", [True, False])
def test_order_item_workflow_unknown_order(
    order_item_reference_workflow,
    dry_run,
):
    connection, functions = order_item_reference_workflow

    cursor = connection.cursor.return_value.__enter__.return_value
    cursor.fetchone.return_value = (0,)

    with pytest.raises(
        ValueError,
        match="ORDER_NOT_FOUND",
    ):
        replay.replay_correction(
            "correction-001",
            dry_run=dry_run,
        )

    functions["verify_order_item_replay_identity"].assert_not_called()
    functions["check_replay_state"].assert_not_called()
    functions["insert_replay"].assert_not_called()
    functions["verify_staging_record"].assert_not_called()
    functions["resolve_correction"].assert_not_called()

    connection.commit.assert_not_called()
    connection.rollback.assert_called_once()
    connection.close.assert_called_once()


def test_order_item_workflow_known_order_dry_run(
    order_item_reference_workflow,
):
    connection, functions = order_item_reference_workflow

    cursor = connection.cursor.return_value.__enter__.return_value
    cursor.fetchone.return_value = (1,)

    result = replay.replay_correction(
        "correction-001",
        dry_run=True,
    )

    assert result == "DRY_RUN_READY_FOR_REPLAY"

    functions["verify_order_item_replay_identity"].assert_called_once()
    functions["check_replay_state"].assert_called_once()
    functions["insert_replay"].assert_not_called()
    functions["verify_staging_record"].assert_not_called()
    functions["resolve_correction"].assert_not_called()

    connection.commit.assert_not_called()
    connection.rollback.assert_called_once()
    connection.close.assert_called_once()


def test_order_item_workflow_known_order_confirmed(
    order_item_reference_workflow,
):
    connection, functions = order_item_reference_workflow

    cursor = connection.cursor.return_value.__enter__.return_value
    cursor.fetchone.return_value = (1,)

    result = replay.replay_correction(
        "correction-001",
        dry_run=False,
    )

    assert result == "RESOLVED"

    functions["verify_order_item_replay_identity"].assert_called_once()
    functions["check_replay_state"].assert_called_once()
    functions["insert_replay"].assert_called_once()
    functions["verify_staging_record"].assert_called_once()
    functions["resolve_correction"].assert_called_once()

    connection.commit.assert_called_once()
    connection.rollback.assert_not_called()
    connection.close.assert_called_once()


def test_order_item_workflow_staging_failure_rollback(
    order_item_reference_workflow,
):
    connection, functions = order_item_reference_workflow

    cursor = connection.cursor.return_value.__enter__.return_value
    cursor.fetchone.return_value = (1,)

    functions["verify_staging_record"].side_effect = RuntimeError("Staging verification failed")

    with pytest.raises(
        RuntimeError,
        match="Staging verification failed",
    ):
        replay.replay_correction(
            "correction-001",
            dry_run=False,
        )

    functions["insert_replay"].assert_called_once()
    functions["verify_staging_record"].assert_called_once()
    functions["resolve_correction"].assert_not_called()

    connection.commit.assert_not_called()
    connection.rollback.assert_called_once()
    connection.close.assert_called_once()


def test_order_item_workflow_reference_lookup_failure(
    order_item_reference_workflow,
):
    connection, functions = order_item_reference_workflow

    cursor = connection.cursor.return_value.__enter__.return_value

    def execute_with_reference_failure(sql, *args, **kwargs):
        if "STAGING.INT_KNOWN_ORDERS" in sql.upper():
            raise RuntimeError("Snowflake reference lookup failed")

        return None

    cursor.execute.side_effect = execute_with_reference_failure

    with pytest.raises(
        RuntimeError,
        match="Snowflake reference lookup failed",
    ):
        replay.replay_correction(
            "correction-001",
            dry_run=False,
        )

    functions["verify_order_item_replay_identity"].assert_not_called()
    functions["check_replay_state"].assert_not_called()
    functions["insert_replay"].assert_not_called()
    functions["verify_staging_record"].assert_not_called()
    functions["resolve_correction"].assert_not_called()

    connection.commit.assert_not_called()
    connection.rollback.assert_called_once()
    connection.close.assert_called_once()


@pytest.mark.parametrize(
    "invalid_product_id",
    [
        None,
        0,
        -1,
        "abc",
        201.5,
        "",
        True,
        "NaN",
        "Infinity",
        "100000000000000000000000000",
    ],
)
def test_order_item_reference_invalid_product_id(
    order_item_reference_payload,
    invalid_product_id,
):
    connection = MagicMock()

    order_item_reference_payload["payload"]["after"]["product_id"] = invalid_product_id

    result = replay.validate_referential_integrity(
        connection,
        "RAW_CDC_ORDER_ITEMS",
        order_item_reference_payload,
    )

    assert result == ["INVALID_PRODUCT_ID"]

    connection.cursor.assert_not_called()


@pytest.fixture
def order_item_product_reference_workflow(
    order_item_reference_workflow,
    correction,
):
    connection, functions = order_item_reference_workflow

    correction["ORIGINAL_PAYLOAD"]["payload"]["after"]["order_id"] = 101

    correction["ORIGINAL_PAYLOAD"]["payload"]["after"]["product_id"] = 999999

    return connection, functions


@pytest.mark.parametrize("dry_run", [True, False])
def test_payment_workflow_customer_mismatch(
    payment_workflow,
    dry_run,
):
    connection, functions = payment_workflow

    cursor = connection.cursor.return_value.__enter__.return_value

    cursor.fetchone.side_effect = [
        (1,),  # Order exists
        (0,),  # Customer does not match
    ]

    with pytest.raises(ValueError, match="CUSTOMER_MISMATCH"):
        replay.replay_correction(
            "correction-001",
            dry_run=dry_run,
        )

    functions["check_replay_state"].assert_not_called()
    functions["insert_replay"].assert_not_called()
    functions["verify_staging_record"].assert_not_called()
    functions["resolve_correction"].assert_not_called()

    connection.commit.assert_not_called()
    connection.rollback.assert_called_once()
    connection.close.assert_called_once()


@pytest.mark.parametrize("dry_run", [True, False])
def test_payment_workflow_customer_not_found(
    payment_workflow,
    dry_run,
):
    connection, functions = payment_workflow

    cursor = connection.cursor.return_value.__enter__.return_value

    cursor.fetchone.side_effect = [
        (1,),  # Order exists
        (1,),  # Order-customer relationship exists
        (0,),  # Customer does not exist
    ]

    with pytest.raises(ValueError, match="CUSTOMER_NOT_FOUND"):
        replay.replay_correction(
            "correction-001",
            dry_run=dry_run,
        )

    functions["check_replay_state"].assert_not_called()
    functions["insert_replay"].assert_not_called()
    functions["verify_staging_record"].assert_not_called()
    functions["resolve_correction"].assert_not_called()

    connection.commit.assert_not_called()
    connection.rollback.assert_called_once()
    connection.close.assert_called_once()


@pytest.mark.parametrize(
    ("field", "value", "expected_rule"),
    [
        ("spend_amount", "-0.0000000000001", "NEGATIVE_SPEND"),
        ("clicks", "50.0000000000001", "INVALID_CLICKS"),
        ("impressions", "1000.0000000000001", "INVALID_CLICKS"),
        ("conversions", "10.0000000000001", "INVALID_CONVERSIONS"),
        (
            "spend_amount",
            "9999999999999999.995",
            "SPEND_AMOUNT_OUT_OF_RANGE",
        ),
        ("spend_amount", "-1e-40", "NEGATIVE_SPEND"),
        ("clicks", "5.00000000000001e1", "INVALID_CLICKS"),
        (
            "impressions",
            "100000000000000000000000000",
            "INVALID_CLICKS",
        ),
        ("spend_amount", "NaN", "NEGATIVE_SPEND"),
        ("spend_amount", "Infinity", "NEGATIVE_SPEND"),
        ("spend_amount", True, "NEGATIVE_SPEND"),
        ("clicks", True, "INVALID_CLICKS"),
        ("conversions", "-1e-40", "INVALID_CONVERSIONS"),
    ],
)
def test_ad_spend_invalid_numeric_precision(
    valid_payload,
    field,
    value,
    expected_rule,
):
    payload = deepcopy(valid_payload)
    payload[field] = value

    assert replay.validate_ad_spend(payload) == [expected_rule]


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("spend_amount", "9999999999999999.9949999999999"),
        ("spend_amount", "500.755"),
        ("spend_amount", "-0.000"),
        ("spend_amount", "0"),
        ("clicks", "5e3"),
        ("impressions", "99999999999999999999999999"),
    ],
)
def test_ad_spend_valid_numeric_precision(
    valid_payload,
    field,
    value,
):
    payload = deepcopy(valid_payload)
    payload[field] = value

    assert replay.validate_ad_spend(payload) == []
