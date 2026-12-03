import json
from datetime import datetime, timezone

import pytest
from fastapi.testclient import TestClient

from src.api import payment_api
from src.api.payment_api import app, generate_payments
from src.ingestion.payment_api_ingestor import (
    append_bronze_record,
    load_existing_payment_ids,
)

FIXED_TIME = datetime(2026, 1, 1, tzinfo=timezone.utc)

client = TestClient(app)


@pytest.fixture
def reference_orders():
    """Provide sample MySQL order reference records."""
    return [
        {
            "order_id": 1000000,
            "customer_id": 1000000,
            "order_status": "COMPLETED",
            "total_amount": "500.00",
            "created_at": "2025-12-01T10:00:00",
        },
        {
            "order_id": 1000001,
            "customer_id": 1000001,
            "order_status": "COMPLETED",
            "total_amount": "1250.50",
            "created_at": "2025-12-02T12:00:00",
        },
        {
            "order_id": 1000002,
            "customer_id": 1000000,
            "order_status": "PENDING",
            "total_amount": "750.00",
            "created_at": "2025-12-03T14:00:00",
        },
    ]


@pytest.fixture(autouse=True)
def mock_reference_data(monkeypatch, reference_orders):
    """Isolate tests from local reference files."""
    monkeypatch.setattr(
        payment_api,
        "load_reference_data",
        lambda dataset: reference_orders,
    )

    monkeypatch.setattr(payment_api, "PAYMENTS", None)


def test_health_endpoint():
    response = client.get("/health")

    assert response.status_code == 200
    assert response.json()["status"] == "healthy"


def test_payment_pagination():
    response = client.get("/payments", params={"limit": 5, "offset": 0})

    assert response.status_code == 200
    assert len(response.json()["data"]) == 5
    assert response.json()["total"] == 5000


def test_payment_lookup():
    response = client.get("/payments/PAY000001")

    assert response.status_code == 200
    assert response.json()["payment_id"] == "PAY000001"


def test_payment_not_found():
    response = client.get("/payments/INVALID")

    assert response.status_code == 404


def test_invalid_pagination():
    response = client.get("/payments", params={"limit": 0})

    assert response.status_code == 422


def test_generate_payments_is_deterministic():
    first = generate_payments(
        count=100,
        seed=42,
        base_time=FIXED_TIME,
    )

    second = generate_payments(
        count=100,
        seed=42,
        base_time=FIXED_TIME,
    )

    assert first == second


def test_generate_payments_injects_invalid_records():
    payments = generate_payments(count=100, seed=42)

    invalid_records = [
        payment
        for payment in payments
        if (
            "order_id" not in payment
            or payment["amount"] < 0
            or payment["payment_status"] == "UNKNOWN"
        )
    ]

    assert len(invalid_records) == 2


def test_payment_order_reference_integrity(reference_orders):
    valid_order_ids = {str(order["order_id"]) for order in reference_orders}

    payments = generate_payments(count=5000, seed=42)

    for payment in payments:
        if "order_id" in payment:
            assert payment["order_id"] in valid_order_ids


def test_payment_customer_reference_integrity(reference_orders):
    order_customer_mapping = {
        str(order["order_id"]): order["customer_id"] for order in reference_orders
    }

    payments = generate_payments(count=5000, seed=42)

    for payment in payments:
        if "order_id" in payment:
            assert payment["customer_id"] == order_customer_mapping[payment["order_id"]]


def test_payment_amount_matches_order(reference_orders):
    order_amount_mapping = {
        str(order["order_id"]): float(order["total_amount"]) for order in reference_orders
    }

    payments = generate_payments(count=5000, seed=42)

    for payment in payments:
        if "order_id" in payment and payment["amount"] >= 0:
            assert payment["amount"] == order_amount_mapping[payment["order_id"]]


def test_payment_timestamp_is_valid(reference_orders):
    order_timestamp_mapping = {
        str(order["order_id"]): datetime.fromisoformat(order["created_at"]).replace(
            tzinfo=timezone.utc
        )
        for order in reference_orders
    }

    payments = generate_payments(
        count=5000,
        seed=42,
        base_time=FIXED_TIME,
    )

    for payment in payments:
        if "order_id" not in payment:
            continue

        payment_timestamp = datetime.fromisoformat(payment["transaction_timestamp"])

        order_timestamp = order_timestamp_mapping[payment["order_id"]]

        assert order_timestamp <= payment_timestamp <= FIXED_TIME


def test_generate_payments_rejects_empty_reference():
    with pytest.raises(
        ValueError,
        match="Order reference data cannot be empty",
    ):
        generate_payments(count=100, orders=[])


def test_append_bronze_record(tmp_path):
    payment = {
        "payment_id": "PAYTEST001",
        "order_id": "ORDTEST001",
        "amount": 500.0,
        "currency": "INR",
    }

    seen_ids = set()

    result = append_bronze_record(
        payment,
        tmp_path,
        "test-batch",
        seen_ids,
    )

    assert result is True

    output_file = tmp_path / "raw_payments.jsonl"
    record = json.loads(output_file.read_text(encoding="utf-8"))

    assert record["_source_system"] == "payment_api"
    assert record["_batch_id"] == "test-batch"
    assert record["_source_record_id"] == "PAYTEST001"
    assert record["raw_payload"] == payment


def test_duplicate_payment_is_skipped(tmp_path):
    payment = {"payment_id": "PAYTEST002"}
    seen_ids = set()

    first = append_bronze_record(payment, tmp_path, "batch-1", seen_ids)

    second = append_bronze_record(payment, tmp_path, "batch-1", seen_ids)

    assert first is True
    assert second is False

    output_file = tmp_path / "raw_payments.jsonl"

    assert len(output_file.read_text(encoding="utf-8").splitlines()) == 1


def test_load_existing_payment_ids(tmp_path):
    output_file = tmp_path / "raw_payments.jsonl"

    output_file.write_text(
        '{"_source_record_id":"PAYTEST003"}\n',
        encoding="utf-8",
    )

    existing_ids = load_existing_payment_ids(tmp_path)

    assert "PAYTEST003" in existing_ids
