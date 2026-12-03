from copy import deepcopy
from unittest.mock import MagicMock

import pytest

from src.reprocessing import quarantine_replay as replay


@pytest.fixture
def order_payload():
    return {
        "payload": {
            "op": "c",
            "before": None,
            "after": {
                "order_id": 1000001,
                "customer_id": 1000002,
                "order_status": "COMPLETED",
                "total_amount": "1500.00",
                "created_at": "2026-11-17T10:00:00Z",
                "updated_at": "2026-11-17T11:00:00Z",
            },
            "source": {
                "file": "mysql-bin.000003",
                "pos": 5000,
                "row": 0,
            },
            "ts_ms": 1794900000000,
        }
    }


@pytest.mark.parametrize("operation", ["c", "u", "r", "d"])
def test_valid_order_operations(order_payload, operation):
    envelope = order_payload["payload"]
    envelope["op"] = operation

    if operation == "d":
        envelope["before"] = envelope["after"]
        envelope["after"] = None

    assert replay.validate_order(order_payload) == []


@pytest.mark.parametrize(
    "field,value,expected",
    [
        ("order_id", 0, "INVALID_ORDER_ID"),
        ("order_id", -1, "INVALID_ORDER_ID"),
        ("order_id", 1.5, "INVALID_ORDER_ID"),
        ("customer_id", 0, "INVALID_CUSTOMER_ID"),
        ("customer_id", 1.5, "INVALID_CUSTOMER_ID"),
        ("order_status", "", "INVALID_ORDER_STATUS"),
        ("order_status", None, "INVALID_ORDER_STATUS"),
        ("total_amount", -100, "INVALID_TOTAL_AMOUNT"),
        ("total_amount", "abc", "INVALID_TOTAL_AMOUNT"),
        ("total_amount", None, "INVALID_TOTAL_AMOUNT"),
        ("created_at", "invalid", "INVALID_CREATED_AT"),
        ("updated_at", "invalid", "INVALID_UPDATED_AT"),
        (
            "updated_at",
            "2026-11-16T10:00:00Z",
            "INVALID_TIMESTAMP_SEQUENCE",
        ),
    ],
)
def test_invalid_order_fields(
    order_payload,
    field,
    value,
    expected,
):
    order_payload["payload"]["after"][field] = value

    assert replay.validate_order(order_payload) == [expected]


@pytest.fixture
def order_correction(order_payload):
    original = deepcopy(order_payload)
    original["payload"]["after"]["total_amount"] = "-100"

    return {
        "CORRECTION_ID": "order-test-001",
        "SOURCE_TABLE": "RAW_CDC_ORDERS",
        "SOURCE_RECORD_ID": "1000001",
        "SOURCE_BATCH_ID": "ecommerce.ecommerce.orders-0-100",
        "ORIGINAL_PAYLOAD": original,
        "CORRECTED_PAYLOAD": deepcopy(order_payload),
    }


def test_order_source_registration(order_payload):
    assert "RAW_CDC_ORDERS" in replay.SUPPORTED_SOURCES

    assert (
        replay.validate_payload(
            "RAW_CDC_ORDERS",
            order_payload,
        )
        == []
    )


def test_valid_order_business_key(order_correction):
    replay.validate_business_key(order_correction)


def test_changed_order_business_key(order_correction):
    order_correction["CORRECTED_PAYLOAD"]["payload"]["after"]["order_id"] = 999

    with pytest.raises(ValueError, match="business key mismatch"):
        replay.validate_business_key(order_correction)


def test_changed_order_metadata(order_correction):
    order_correction["CORRECTED_PAYLOAD"]["payload"]["source"]["pos"] = 999

    with pytest.raises(ValueError, match="metadata cannot be modified"):
        replay.validate_business_key(order_correction)


def test_invalid_order_kafka_identity(order_correction):
    order_correction["SOURCE_BATCH_ID"] = "ecommerce.ecommerce.customers-0-100"

    with pytest.raises(ValueError, match="Invalid Order CDC"):
        replay.validate_business_key(order_correction)


@pytest.mark.parametrize("count", [1, 2])
def test_conflicting_order_replay(order_correction, count):
    connection = MagicMock()
    cursor = connection.cursor.return_value.__enter__.return_value
    cursor.fetchone.return_value = (count,)

    with pytest.raises(ValueError, match="Conflicting Order CDC"):
        replay.verify_order_replay_identity(
            connection,
            order_correction,
        )


def test_no_conflicting_order_replay(order_correction):
    connection = MagicMock()
    cursor = connection.cursor.return_value.__enter__.return_value
    cursor.fetchone.return_value = (0,)

    replay.verify_order_replay_identity(
        connection,
        order_correction,
    )


def test_order_staging_verification(order_correction):
    connection = MagicMock()
    cursor = connection.cursor.return_value.__enter__.return_value
    cursor.fetchone.return_value = (1,)

    replay.verify_staging_record(
        connection,
        order_correction,
    )

    sql, params = cursor.execute.call_args.args

    assert "INT_ORDER_CDC_HISTORY" in sql
    assert "REPLAY_BATCH_ID" in sql
    assert "TOTAL_AMOUNT" in sql
    assert params[0] == 1000001


@pytest.mark.parametrize("count", [0, 2])
def test_failed_order_staging_verification(
    order_correction,
    count,
):
    connection = MagicMock()
    cursor = connection.cursor.return_value.__enter__.return_value
    cursor.fetchone.return_value = (count,)

    with pytest.raises(RuntimeError, match="Staging verification failed"):
        replay.verify_staging_record(
            connection,
            order_correction,
        )
