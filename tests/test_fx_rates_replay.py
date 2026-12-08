"""Unit tests for FX Rates quarantine replay."""

from unittest.mock import MagicMock

import pytest

from src.reprocessing.quarantine_replay import (
    SUPPORTED_SOURCES,
    generate_fx_rate_business_key,
    generate_fx_rate_source_id,
    validate_business_key,
    validate_fx_rate,
    validate_payload,
    verify_fx_rate_business_key_collision,
    verify_fx_rate_replay_identity,
    verify_staging_record,
)


@pytest.fixture
def valid_payload():
    return {
        "base_currency": "USD",
        "quote_currency": "INR",
        "exchange_rate": 93.93,
        "rate_date": "2026-11-16",
    }


@pytest.fixture
def correction(valid_payload):
    original = valid_payload.copy()
    original["exchange_rate"] = -93.93

    return {
        "CORRECTION_ID": "fx-rates-test-001",
        "SOURCE_TABLE": "RAW_FX_RATES",
        "SOURCE_RECORD_ID": "USD_INR_2026-11-16",
        "SOURCE_BATCH_ID": "fx_rates_2026-11-16",
        "ORIGINAL_PAYLOAD": original,
        "CORRECTED_PAYLOAD": valid_payload.copy(),
        "STATUS": "CORRECTED",
    }


# --------------------------------------------------
# Source registration and routing
# --------------------------------------------------


def test_fx_rates_supported_source():
    assert "RAW_FX_RATES" in SUPPORTED_SOURCES


def test_fx_rates_validator_routing(valid_payload):
    assert validate_payload("RAW_FX_RATES", valid_payload) == []


# --------------------------------------------------
# Payload validation
# --------------------------------------------------


def test_valid_fx_rate(valid_payload):
    assert validate_fx_rate(valid_payload) == []


@pytest.mark.parametrize(
    ("field", "value", "expected"),
    [
        ("base_currency", None, "MISSING_BASE_CURRENCY"),
        ("base_currency", "", "MISSING_BASE_CURRENCY"),
        ("base_currency", "   ", "MISSING_BASE_CURRENCY"),
        ("quote_currency", None, "MISSING_QUOTE_CURRENCY"),
        ("quote_currency", "", "MISSING_QUOTE_CURRENCY"),
        ("quote_currency", "   ", "MISSING_QUOTE_CURRENCY"),
        ("base_currency", "US", "INVALID_CURRENCY_CODE_LENGTH"),
        ("quote_currency", "INDIA", "INVALID_CURRENCY_CODE_LENGTH"),
        ("base_currency", "U1D", "INVALID_CURRENCY_CODE"),
        ("quote_currency", "IN1", "INVALID_CURRENCY_CODE"),
        ("quote_currency", "USD", "SAME_BASE_AND_QUOTE_CURRENCY"),
        ("quote_currency", " usd ", "SAME_BASE_AND_QUOTE_CURRENCY"),
        ("exchange_rate", -93.93, "INVALID_EXCHANGE_RATE"),
        ("exchange_rate", 0, "INVALID_EXCHANGE_RATE"),
        ("exchange_rate", None, "INVALID_EXCHANGE_RATE"),
        ("exchange_rate", "abc", "INVALID_EXCHANGE_RATE"),
        ("exchange_rate", True, "INVALID_EXCHANGE_RATE"),
        ("exchange_rate", "NaN", "INVALID_EXCHANGE_RATE"),
        ("exchange_rate", "Infinity", "INVALID_EXCHANGE_RATE"),
        ("exchange_rate", "0.000000001", "INVALID_EXCHANGE_RATE"),
        ("exchange_rate", "1000000000000", "INVALID_EXCHANGE_RATE"),
        ("rate_date", None, "INVALID_RATE_DATE"),
        ("rate_date", "", "INVALID_RATE_DATE"),
        ("rate_date", "invalid-date", "INVALID_RATE_DATE"),
        ("rate_date", "2026-02-30", "INVALID_RATE_DATE"),
        ("rate_date", "16-11-2026", "INVALID_RATE_DATE"),
    ],
)
def test_invalid_fx_rate(
    valid_payload,
    field,
    value,
    expected,
):
    valid_payload[field] = value

    assert validate_fx_rate(valid_payload) == [expected]


@pytest.mark.parametrize(
    "exchange_rate",
    [
        "0.000000005",
        "0.00000001",
        "93.12345678",
        "999999999999.99999999",
    ],
)
def test_valid_exchange_rate_precision(
    valid_payload,
    exchange_rate,
):
    valid_payload["exchange_rate"] = exchange_rate

    assert validate_fx_rate(valid_payload) == []


def test_currency_normalization(valid_payload):
    valid_payload["base_currency"] = " usd "
    valid_payload["quote_currency"] = " inr "

    assert validate_fx_rate(valid_payload) == []


# --------------------------------------------------
# Composite source identity
# --------------------------------------------------


def test_generate_source_identity(valid_payload):
    assert generate_fx_rate_source_id(valid_payload) == "USD_INR_2026-11-16"


def test_source_identity_preserves_case(valid_payload):
    valid_payload["base_currency"] = "usd"

    assert generate_fx_rate_source_id(valid_payload) == "usd_INR_2026-11-16"


def test_source_identity_missing_currency(valid_payload):
    del valid_payload["base_currency"]

    assert generate_fx_rate_source_id(valid_payload) == "NULL_INR_2026-11-16"


def test_source_identity_json_null(valid_payload):
    valid_payload["base_currency"] = None

    assert generate_fx_rate_source_id(valid_payload) == "null_INR_2026-11-16"


def test_source_identity_numeric_currency(valid_payload):
    valid_payload["base_currency"] = 123

    assert generate_fx_rate_source_id(valid_payload) == "123_INR_2026-11-16"


# --------------------------------------------------
# Normalized business key
# --------------------------------------------------


def test_generate_business_key(valid_payload):
    assert generate_fx_rate_business_key(valid_payload) == "USD|INR|2026-11-16"


def test_normalized_business_key(valid_payload):
    valid_payload["base_currency"] = " usd "
    valid_payload["quote_currency"] = " inr "

    assert generate_fx_rate_business_key(valid_payload) == "USD|INR|2026-11-16"


# --------------------------------------------------
# Business-key protection
# --------------------------------------------------


def test_exchange_rate_correction_allowed(correction):
    validate_business_key(correction)


def test_source_identity_mismatch(correction):
    correction["SOURCE_RECORD_ID"] = "EUR_INR_2026-11-16"

    with pytest.raises(ValueError, match="source identity mismatch"):
        validate_business_key(correction)


def test_missing_source_batch(correction):
    correction["SOURCE_BATCH_ID"] = ""

    with pytest.raises(ValueError, match="source batch identity"):
        validate_business_key(correction)


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("base_currency", "EUR"),
        ("quote_currency", "GBP"),
    ],
)
def test_valid_currency_change_rejected(
    correction,
    field,
    value,
):
    correction["CORRECTED_PAYLOAD"][field] = value

    with pytest.raises(ValueError, match="valid key component"):
        validate_business_key(correction)


def test_valid_date_change_rejected(correction):
    correction["CORRECTED_PAYLOAD"]["rate_date"] = "2026-11-17"

    with pytest.raises(ValueError, match="valid rate date"):
        validate_business_key(correction)


def test_missing_currency_correction_allowed(correction):
    del correction["ORIGINAL_PAYLOAD"]["base_currency"]

    correction["SOURCE_RECORD_ID"] = "NULL_INR_2026-11-16"

    validate_business_key(correction)


def test_invalid_currency_correction_allowed(correction):
    correction["ORIGINAL_PAYLOAD"]["base_currency"] = "U1D"

    correction["SOURCE_RECORD_ID"] = "U1D_INR_2026-11-16"

    validate_business_key(correction)


def test_invalid_date_correction_allowed(correction):
    correction["ORIGINAL_PAYLOAD"]["rate_date"] = "invalid-date"

    correction["SOURCE_RECORD_ID"] = "USD_INR_invalid-date"

    validate_business_key(correction)


def test_normalization_correction_allowed(correction):
    correction["CORRECTED_PAYLOAD"]["base_currency"] = " usd "

    validate_business_key(correction)


def test_invalid_corrected_payload_rejected(correction):
    correction["CORRECTED_PAYLOAD"]["exchange_rate"] = -10

    with pytest.raises(ValueError, match="payload validation failed"):
        validate_business_key(correction)


def test_same_currency_correction_rejected(correction):
    correction["ORIGINAL_PAYLOAD"]["quote_currency"] = "USD"

    correction["SOURCE_RECORD_ID"] = "USD_USD_2026-11-16"

    with pytest.raises(ValueError, match="valid key component"):
        validate_business_key(correction)


# --------------------------------------------------
# Replay identity protection
# --------------------------------------------------


def test_replay_identity_no_conflict(correction):
    connection = MagicMock()

    cursor = connection.cursor.return_value.__enter__.return_value

    cursor.fetchone.return_value = (0,)

    verify_fx_rate_replay_identity(connection, correction)

    cursor.execute.assert_called_once()


def test_replay_identity_conflict(correction):
    connection = MagicMock()

    cursor = connection.cursor.return_value.__enter__.return_value

    cursor.fetchone.return_value = (1,)

    with pytest.raises(ValueError, match="Conflicting FX Rates"):
        verify_fx_rate_replay_identity(connection, correction)


def test_replay_identity_skips_other_sources(correction):
    connection = MagicMock()

    correction["SOURCE_TABLE"] = "RAW_PAYMENTS"

    verify_fx_rate_replay_identity(connection, correction)

    connection.cursor.assert_not_called()


# --------------------------------------------------
# Business-key collision protection
# --------------------------------------------------


def test_no_business_key_collision(correction):
    connection = MagicMock()

    cursor = connection.cursor.return_value.__enter__.return_value

    cursor.fetchone.side_effect = [(0,), (0,)]

    verify_fx_rate_business_key_collision(connection, correction)

    assert cursor.execute.call_count == 2


def test_staging_business_key_collision(correction):
    connection = MagicMock()

    cursor = connection.cursor.return_value.__enter__.return_value

    cursor.fetchone.return_value = (1,)

    with pytest.raises(ValueError, match="business key collision"):
        verify_fx_rate_business_key_collision(connection, correction)


def test_replay_business_key_collision(correction):
    connection = MagicMock()

    cursor = connection.cursor.return_value.__enter__.return_value

    cursor.fetchone.side_effect = [(0,), (1,)]

    with pytest.raises(ValueError, match="replay business key"):
        verify_fx_rate_business_key_collision(connection, correction)


def test_collision_check_skips_other_sources(correction):
    connection = MagicMock()

    correction["SOURCE_TABLE"] = "RAW_PAYMENTS"

    verify_fx_rate_business_key_collision(connection, correction)

    connection.cursor.assert_not_called()


# --------------------------------------------------
# Staging verification
# --------------------------------------------------


def test_verify_fx_rate_staging_success(correction):
    connection = MagicMock()

    cursor = connection.cursor.return_value.__enter__.return_value

    cursor.fetchone.return_value = (1,)

    verify_staging_record(connection, correction)

    cursor.execute.assert_called_once()

    sql, params = cursor.execute.call_args.args

    assert "STAGING.STG_FX_RATES" in sql
    assert "REPLAY_BATCH_ID" in sql
    assert "FX_RATE_KEY" in sql
    assert "quarantine_replay" in sql

    assert params == (
        "USD|INR|2026-11-16",
        "fx_rates_2026-11-16",
        "replay_fx-rates-test-001",
        "USD",
        "INR",
        "93.93",
        "2026-11-16",
    )


@pytest.mark.parametrize("record_count", [0, 2])
def test_verify_fx_rate_staging_failure(
    correction,
    record_count,
):
    connection = MagicMock()

    cursor = connection.cursor.return_value.__enter__.return_value

    cursor.fetchone.return_value = (record_count,)

    with pytest.raises(RuntimeError, match="Staging verification failed"):
        verify_staging_record(connection, correction)
