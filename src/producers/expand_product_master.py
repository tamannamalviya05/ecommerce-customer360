"""Safely expand the MySQL product master to 5000 products."""

import argparse
import random
from decimal import Decimal

from src.producers.mysql_data_generator import get_connection

TARGET_COUNT = 5000
EXPECTED_EXISTING_COUNT = 201
START_PRODUCT_ID = 1000200

CATEGORIES = (
    "Accessories",
    "beauty",
    "books",
    "electronics",
    "fashion",
    "home",
    "kitchen",
    "sports",
)


def expand_product_master(confirm: bool = False, seed: int = 42):
    """Insert additional products without modifying existing records."""
    connection = get_connection()
    cursor = connection.cursor()

    try:
        cursor.execute("SELECT COUNT(*) FROM products")
        existing_count = cursor.fetchone()[0]

        if existing_count == TARGET_COUNT:
            print("Product master already contains 5000 products.")
            return

        if existing_count != EXPECTED_EXISTING_COUNT:
            raise ValueError(f"Unexpected existing product count: {existing_count}")

        additional_count = TARGET_COUNT - existing_count
        end_product_id = START_PRODUCT_ID + additional_count - 1

        cursor.execute(
            """
            SELECT COUNT(*)
            FROM products
            WHERE product_id BETWEEN %s AND %s
            """,
            (START_PRODUCT_ID, end_product_id),
        )

        if cursor.fetchone()[0] > 0:
            raise ValueError("Proposed product ID range is occupied")

        print("Existing products:", existing_count)
        print("Additional products:", additional_count)
        print("Starting product ID:", START_PRODUCT_ID)
        print("Ending product ID:", end_product_id)
        print("Target product count:", TARGET_COUNT)

        if not confirm:
            print("Dry run only. No records inserted.")
            print("Use --confirm to execute the insertion.")
            return

        rng = random.Random(seed)
        records = []

        for product_id in range(START_PRODUCT_ID, end_product_id + 1):
            category = rng.choice(CATEGORIES)

            product_name = f"{category} product {product_id}"

            price = Decimal(rng.randint(10000, 2000000)) / Decimal("100")

            stock_quantity = rng.randint(0, 1000)

            records.append(
                (
                    product_id,
                    product_name,
                    category,
                    price,
                    stock_quantity,
                )
            )

        cursor.executemany(
            """
            INSERT INTO products (
                product_id,
                product_name,
                category,
                price,
                stock_quantity
            )
            VALUES (%s, %s, %s, %s, %s)
            """,
            records,
        )

        cursor.execute("SELECT COUNT(*) FROM products")
        final_count = cursor.fetchone()[0]

        if final_count != TARGET_COUNT:
            raise ValueError(f"Unexpected final product count: {final_count}")

        connection.commit()

        print("Products inserted:", len(records))
        print("Final product count:", final_count)
        print("Product master expansion completed successfully.")

    except Exception:
        connection.rollback()
        raise

    finally:
        cursor.close()
        connection.close()


def main():
    parser = argparse.ArgumentParser(description="Expand MySQL product master")

    parser.add_argument(
        "--confirm",
        action="store_true",
    )

    parser.add_argument(
        "--seed",
        type=int,
        default=42,
    )

    args = parser.parse_args()

    expand_product_master(
        confirm=args.confirm,
        seed=args.seed,
    )


if __name__ == "__main__":
    main()
