import json
from datetime import datetime, timezone

import pytest

from src.ingestion import vendor_catalog_generator
from src.ingestion.vendor_catalog_generator import (
    generate_vendor_catalog,
    write_vendor_catalog,
)

FIXED_TIME = datetime(2026, 11, 1, tzinfo=timezone.utc)


@pytest.fixture
def reference_products():
    """Provide mock MySQL product reference data."""
    return [
        {
            "product_id": 1000000 + i,
            "product_name": f"Product {i}",
            "category": "electronics",
            "price": "1500.00",
            "stock_quantity": 100,
        }
        for i in range(5000)
    ]


@pytest.fixture(autouse=True)
def mock_reference_data(monkeypatch, reference_products):
    """Prevent tests from depending on local reference files."""
    monkeypatch.setattr(
        vendor_catalog_generator,
        "load_reference_data",
        lambda dataset: reference_products,
    )


def test_generate_catalog_returns_requested_count():
    records = generate_vendor_catalog(count=5000)

    assert len(records) == 5000


def test_generate_catalog_has_unique_product_ids():
    records = generate_vendor_catalog(count=5000)

    product_ids = {record["product_id"] for record in records}

    assert len(product_ids) == 5000


def test_product_reference_integrity(reference_products):
    valid_ids = {str(product["product_id"]) for product in reference_products}

    records = generate_vendor_catalog(count=5000)

    assert all(record["product_id"] in valid_ids for record in records)


def test_product_attributes_match_reference(reference_products):
    products = {str(product["product_id"]): product for product in reference_products}

    records = generate_vendor_catalog(count=5000)

    for record in records:
        source = products[record["product_id"]]

        assert record["product_name"] == source["product_name"]
        assert record["category"] == source["category"]

        if record["list_price"] >= 0:
            assert record["list_price"] == float(source["price"])

        if record["stock_quantity"] >= 0:
            assert record["stock_quantity"] == source["stock_quantity"]


def test_generate_catalog_is_deterministic():
    first = generate_vendor_catalog(
        count=5000,
        seed=42,
        base_time=FIXED_TIME,
    )

    second = generate_vendor_catalog(
        count=5000,
        seed=42,
        base_time=FIXED_TIME,
    )

    assert first == second


def test_invalid_record_distribution():
    records = generate_vendor_catalog(count=5000)

    invalid_currency = sum(record["currency"] != "INR" for record in records)

    invalid_price = sum(record["list_price"] < 0 for record in records)

    invalid_stock = sum(record["stock_quantity"] < 0 for record in records)

    missing_sku = sum(not record.get("sku") for record in records)

    assert invalid_currency == 25
    assert invalid_price == 25
    assert invalid_stock == 25
    assert missing_sku == 25


def test_generate_catalog_has_4900_valid_records():
    records = generate_vendor_catalog(count=5000)

    valid_records = [
        record
        for record in records
        if (
            record["currency"] == "INR"
            and record["list_price"] >= 0
            and record["stock_quantity"] >= 0
            and record.get("sku")
        )
    ]

    assert len(valid_records) == 4900


def test_rejects_zero_count():
    with pytest.raises(
        ValueError,
        match="count must be at least 1",
    ):
        generate_vendor_catalog(count=0)


def test_rejects_empty_reference():
    with pytest.raises(
        ValueError,
        match="Product reference data cannot be empty",
    ):
        generate_vendor_catalog(products=[])


def test_rejects_duplicate_reference_ids(reference_products):
    products = [
        reference_products[0],
        reference_products[0],
    ]

    with pytest.raises(
        ValueError,
        match="Duplicate product IDs",
    ):
        generate_vendor_catalog(count=2, products=products)


def test_rejects_count_above_available_products():
    with pytest.raises(
        ValueError,
        match="reference products are available",
    ):
        generate_vendor_catalog(count=5001)


def test_write_vendor_catalog(tmp_path):
    output_file = tmp_path / "vendor_catalog.json"

    result = write_vendor_catalog(
        output_file=output_file,
        count=5000,
    )

    records = json.loads(output_file.read_text(encoding="utf-8"))

    assert output_file.exists()
    assert len(records) == 5000
    assert result["records_generated"] == 5000
    assert result["invalid_records_injected"] == 100


def test_prevents_accidental_overwrite(tmp_path):
    output_file = tmp_path / "vendor_catalog.json"
    output_file.write_text("[]", encoding="utf-8")

    with pytest.raises(FileExistsError):
        write_vendor_catalog(output_file=output_file)

    assert output_file.read_text(encoding="utf-8") == "[]"


def test_allows_explicit_overwrite(tmp_path):
    output_file = tmp_path / "vendor_catalog.json"
    output_file.write_text("[]", encoding="utf-8")

    write_vendor_catalog(
        output_file=output_file,
        count=100,
        overwrite=True,
    )

    records = json.loads(output_file.read_text(encoding="utf-8"))

    assert len(records) == 100
