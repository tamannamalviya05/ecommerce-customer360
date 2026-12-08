"""Unit tests for Order Items CDC quarantine replay."""

from copy import deepcopy
from unittest.mock import MagicMock

import pytest

from src.reprocessing.quarantine_replay import (
    SOURCE_CONFIG,
    get_order_item_cdc_data,
    validate_business_key,
    validate_order_item,
    verify_order_item_replay_identity,
    verify_staging_record,
)


@pytest.fixture
def valid_payload():
    """Return a valid Order Items CDC event."""

    return {
        "payload": {
            "before": None,
            "after": {
                "order_item_id": 1000001,
                "order_id": 1000002,
                "product_id": 101,
                "quantity": 2,
                "unit_price": "500.00",
                "discount_amount": "50.00",
                "tax_amount": "100.00",
                "shipping_amount": "20.00",
                "line_total": "1070.00",
                "created_at": "2026-11-27T10:00:00+00:00",
                "updated_at": "2026-11-27T10:00:00+00:00",
            },
            "op": "c",
            "source": {
                "file": "mysql-bin.000001",
                "pos": 100,
                "row": 0,
                "ts_ns": 1795773600000000000,
            },
            "ts_ms": 1795773600000,
        }
    }


@pytest.fixture
def correction(valid_payload):
    """Return a corrected Order Items CDC event."""

    original = deepcopy(valid_payload)
    original["payload"]["after"]["quantity"] = -1

    return {
        "CORRECTION_ID": "order-item-test-001",
        "SOURCE_TABLE": "RAW_CDC_ORDER_ITEMS",
        "SOURCE_RECORD_ID": "1000001",
        "SOURCE_BATCH_ID": ("ecommerce.ecommerce.order_items-0-100"),
        "ORIGINAL_PAYLOAD": original,
        "CORRECTED_PAYLOAD": deepcopy(valid_payload),
    }


def test_source_registration():
    assert SOURCE_CONFIG["RAW_CDC_ORDER_ITEMS"] == {
        "business_key": "order_item_id",
        "staging_table": "INT_ORDER_ITEM_CDC_HISTORY",
    }


@pytest.mark.parametrize("operation", ["c", "u", "r"])
def test_valid_cdc_operations(valid_payload, operation):
    valid_payload["payload"]["op"] = operation

    assert validate_order_item(valid_payload) == []


def test_valid_delete_operation(valid_payload):
    valid_payload["payload"]["op"] = "d"

    valid_payload["payload"]["before"] = {"order_item_id": 1000001}

    valid_payload["payload"]["after"] = None

    assert validate_order_item(valid_payload) == []


def test_extract_delete_image(valid_payload):
    valid_payload["payload"]["op"] = "d"

    valid_payload["payload"]["before"] = {"order_item_id": 1000001}

    valid_payload["payload"]["after"] = None

    operation, item = get_order_item_cdc_data(valid_payload)

    assert operation == "d"
    assert item["order_item_id"] == 1000001


def test_invalid_cdc_operation(valid_payload):
    valid_payload["payload"]["op"] = "x"

    assert validate_order_item(valid_payload) == ["INVALID_CDC_OPERATION"]


def test_missing_record_image(valid_payload):
    valid_payload["payload"]["after"] = None

    assert validate_order_item(valid_payload) == ["INVALID_ORDER_ITEM_ID"]


@pytest.mark.parametrize(
    "field,value,expected_rule",
    [
        ("order_item_id", None, "INVALID_ORDER_ITEM_ID"),
        ("order_item_id", -1, "INVALID_ORDER_ITEM_ID"),
        ("order_item_id", 1.5, "INVALID_ORDER_ITEM_ID"),
        ("order_id", None, "INVALID_ORDER_ID"),
        ("order_id", -1, "INVALID_ORDER_ID"),
        ("order_id", 1.5, "INVALID_ORDER_ID"),
        ("product_id", None, "INVALID_PRODUCT_ID"),
        ("product_id", 0, "INVALID_PRODUCT_ID"),
        ("product_id", 1.5, "INVALID_PRODUCT_ID"),
        ("quantity", None, "INVALID_QUANTITY"),
        ("quantity", 0, "INVALID_QUANTITY"),
        ("quantity", -1, "INVALID_QUANTITY"),
        ("quantity", 1.5, "INVALID_QUANTITY"),
        ("quantity", True, "INVALID_QUANTITY"),
        ("unit_price", "-100.00", "INVALID_UNIT_PRICE"),
        ("unit_price", None, "INVALID_UNIT_PRICE"),
        ("unit_price", "NaN", "INVALID_UNIT_PRICE"),
        (
            "discount_amount",
            "-10.00",
            "INVALID_DISCOUNT_AMOUNT",
        ),
        ("tax_amount", "-10.00", "INVALID_TAX_AMOUNT"),
        (
            "shipping_amount",
            "-10.00",
            "INVALID_SHIPPING_AMOUNT",
        ),
        ("line_total", "-100.00", "INVALID_LINE_TOTAL"),
        ("created_at", None, "INVALID_CREATED_AT"),
        ("created_at", "invalid", "INVALID_CREATED_AT"),
        ("updated_at", None, "INVALID_UPDATED_AT"),
        ("updated_at", "invalid", "INVALID_UPDATED_AT"),
        (
            "updated_at",
            "2026-11-26T10:00:00+00:00",
            "INVALID_TIMESTAMP_SEQUENCE",
        ),
    ],
)
def test_invalid_order_item_fields(
    valid_payload,
    field,
    value,
    expected_rule,
):
    valid_payload["payload"]["after"][field] = value

    assert validate_order_item(valid_payload) == [expected_rule]


def test_zero_monetary_values(valid_payload):
    item = valid_payload["payload"]["after"]

    for field in (
        "unit_price",
        "discount_amount",
        "tax_amount",
        "shipping_amount",
        "line_total",
    ):
        item[field] = "0.00"

    assert validate_order_item(valid_payload) == []


def test_valid_business_key(correction):
    validate_business_key(correction)


def test_changed_business_key(correction):
    correction["CORRECTED_PAYLOAD"]["payload"]["after"]["order_item_id"] = 999999

    with pytest.raises(
        ValueError,
        match="Corrected business key mismatch",
    ):
        validate_business_key(correction)


def test_changed_cdc_operation(correction):
    correction["CORRECTED_PAYLOAD"]["payload"]["op"] = "u"

    with pytest.raises(
        ValueError,
        match="CDC operation cannot be modified",
    ):
        validate_business_key(correction)


def test_changed_cdc_metadata(correction):
    correction["CORRECTED_PAYLOAD"]["payload"]["source"]["pos"] = 999

    with pytest.raises(
        ValueError,
        match="CDC event metadata cannot be modified",
    ):
        validate_business_key(correction)


def test_changed_outer_metadata(correction):
    correction["CORRECTED_PAYLOAD"]["unexpected"] = "value"

    with pytest.raises(
        ValueError,
        match="CDC envelope metadata cannot be modified",
    ):
        validate_business_key(correction)


@pytest.mark.parametrize(
    "batch_id",
    [
        "invalid-batch",
        "ecommerce.ecommerce.orders-0-100",
        "ecommerce.ecommerce.customers-0-100",
        "ecommerce.ecommerce.order_items-x-100",
        "ecommerce.ecommerce.order_items-0-x",
    ],
)
def test_invalid_kafka_identity(correction, batch_id):
    correction["SOURCE_BATCH_ID"] = batch_id

    with pytest.raises(
        ValueError,
        match="Invalid Order Item CDC event identity",
    ):
        validate_business_key(correction)


def test_no_conflicting_replay(correction):
    connection = MagicMock()

    cursor = connection.cursor.return_value.__enter__.return_value

    cursor.fetchone.return_value = (0,)

    verify_order_item_replay_identity(connection, correction)

    cursor.execute.assert_called_once()

    sql, params = cursor.execute.call_args.args

    assert "RAW_CDC_ORDER_ITEMS" in sql
    assert "SOURCE_BATCH_ID" in sql
    assert "CORRECTION_ID IS NULL" in sql

    assert params == (
        correction["SOURCE_BATCH_ID"],
        correction["CORRECTION_ID"],
    )


@pytest.mark.parametrize("count", [1, 2])
def test_conflicting_replay(correction, count):
    connection = MagicMock()

    cursor = connection.cursor.return_value.__enter__.return_value

    cursor.fetchone.return_value = (count,)

    with pytest.raises(
        ValueError,
        match="Conflicting Order Items CDC Kafka identity",
    ):
        verify_order_item_replay_identity(
            connection,
            correction,
        )


def test_skip_non_order_item_source(correction):
    connection = MagicMock()

    correction["SOURCE_TABLE"] = "RAW_CDC_ORDERS"

    verify_order_item_replay_identity(connection, correction)

    connection.cursor.assert_not_called()


def test_verify_order_item_staging_success(correction):
    connection = MagicMock()

    cursor = connection.cursor.return_value.__enter__.return_value
    cursor.fetchone.return_value = (1,)

    verify_staging_record(connection, correction)

    cursor.execute.assert_called_once()

    sql, params = cursor.execute.call_args.args

    assert "INT_ORDER_ITEM_CDC_HISTORY" in sql
    assert "ORDER_ITEM_ID = %s" in sql
    assert "CDC_EVENT_ID = %s" in sql
    assert "REPLAY_BATCH_ID = %s" in sql
    assert "IS_REPLAYED = TRUE" in sql
    assert "KAFKA_TOPIC = %s" in sql
    assert "KAFKA_PARTITION = %s" in sql
    assert "KAFKA_OFFSET = %s" in sql
    assert "TRY_TO_DECIMAL(TO_VARCHAR(%s)" in sql

    assert params == (
        1000001,
        correction["SOURCE_BATCH_ID"],
        correction["SOURCE_BATCH_ID"],
        "replay_order-item-test-001",
        "c",
        False,
        "ecommerce.ecommerce.order_items",
        0,
        100,
        1000002,
        101,
        2,
        "500.00",
        "50.00",
        "100.00",
        "20.00",
        "1070.00",
        "2026-11-27T10:00:00+00:00",
        "2026-11-27T10:00:00+00:00",
    )


@pytest.mark.parametrize("count", [0, 2])
def test_verify_order_item_staging_failure(
    correction,
    count,
):
    connection = MagicMock()

    cursor = connection.cursor.return_value.__enter__.return_value
    cursor.fetchone.return_value = (count,)

    with pytest.raises(
        RuntimeError,
        match=f"Staging verification failed: found {count} records",
    ):
        verify_staging_record(connection, correction)


def test_verify_order_item_delete_staging(correction):
    connection = MagicMock()

    cursor = connection.cursor.return_value.__enter__.return_value
    cursor.fetchone.return_value = (1,)

    payload = correction["CORRECTED_PAYLOAD"]["payload"]

    payload["op"] = "d"
    payload["before"] = payload["after"]
    payload["after"] = None

    verify_staging_record(connection, correction)

    sql, params = cursor.execute.call_args.args

    assert "IS_DELETED = %s" in sql
    assert params[4] == "d"
    assert params[5] is True
