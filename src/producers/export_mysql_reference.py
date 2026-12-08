"""Export shared MySQL reference data for synthetic source generators."""

from __future__ import annotations

import json
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path

from src.producers.mysql_data_generator import get_connection

PROJECT_ROOT = Path(__file__).resolve().parents[2]
OUTPUT_DIR = PROJECT_ROOT / "data" / "reference"

QUERIES = {
    "customers": """
        SELECT customer_id, created_at
        FROM customers
        ORDER BY customer_id
    """,
    "orders": """
        SELECT
            order_id,
            customer_id,
            order_status,
            total_amount,
            created_at
        FROM orders
        ORDER BY order_id
    """,
    "products": """
        SELECT
            product_id,
            product_name,
            category,
            price,
            stock_quantity
        FROM products
        ORDER BY product_id
    """,
    "order_items": """
        SELECT order_item_id, order_id, product_id
        FROM order_items
        ORDER BY order_item_id
    """,
}


def serialize_value(value):
    """Convert MySQL values into JSON-compatible values."""
    if isinstance(value, Decimal):
        return str(value)

    if isinstance(value, (datetime, date)):
        return value.isoformat()

    raise TypeError(f"Unsupported type: {type(value).__name__}")


def export_reference_data(
    output_dir: Path = OUTPUT_DIR,
) -> dict[str, int]:
    """Export existing MySQL records without modifying source tables."""
    output_dir.mkdir(parents=True, exist_ok=True)

    connection = get_connection()
    cursor = connection.cursor(dictionary=True)
    counts = {}

    try:
        connection.start_transaction(
            consistent_snapshot=True,
            isolation_level="REPEATABLE READ",
            readonly=True,
        )

        for name, query in QUERIES.items():
            cursor.execute(query)
            records = cursor.fetchall()

            output_file = output_dir / f"{name}.json"

            with output_file.open("w", encoding="utf-8") as file:
                json.dump(
                    records,
                    file,
                    indent=2,
                    ensure_ascii=False,
                    default=serialize_value,
                )

            counts[name] = len(records)

            print(f"{name}: {len(records)} records exported")

        connection.commit()

        return counts

    finally:
        cursor.close()
        connection.close()


if __name__ == "__main__":
    result = export_reference_data()

    print("\nReference export completed successfully.")
    print(json.dumps(result, indent=2))
