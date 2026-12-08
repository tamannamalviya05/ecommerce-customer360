"""Generate vendor catalog data using shared MySQL product references."""

import argparse
import json
import random
from datetime import datetime, timezone
from pathlib import Path

from src.common.reference_data import load_reference_data

DEFAULT_OUTPUT_FILE = Path("data/vendor/vendor_catalog.json")

BRANDS = (
    "Zenith",
    "Aura",
    "Nova",
    "Prime",
    "Orbit",
)


def generate_vendor_catalog(
    count: int = 5000,
    seed: int = 42,
    products: list[dict] | None = None,
    base_time: datetime | None = None,
) -> list[dict]:
    """Generate catalog records using actual MySQL product IDs."""
    if count < 1:
        raise ValueError("count must be at least 1")

    if products is None:
        products = load_reference_data("products")

    if not products:
        raise ValueError("Product reference data cannot be empty")

    product_ids = [str(p["product_id"]) for p in products]

    if len(product_ids) != len(set(product_ids)):
        raise ValueError("Duplicate product IDs in reference data")

    if count > len(products):
        raise ValueError(
            f"Requested {count} products, but only {len(products)} reference products are available"
        )

    rng = random.Random(seed)
    base_time = base_time or datetime.now(timezone.utc)

    selected_products = rng.sample(products, count)

    records = []

    for number, source in enumerate(selected_products, start=1):
        product_id = str(source["product_id"])

        product = {
            "product_id": product_id,
            "sku": f"SKU{product_id}",
            "product_name": source["product_name"],
            "category": source["category"],
            "brand": rng.choice(BRANDS),
            "vendor_id": f"VEN{rng.randint(1, 20):03d}",
            "list_price": float(source["price"]),
            "currency": "INR",
            "stock_quantity": int(source["stock_quantity"]),
            "updated_at": base_time.isoformat(),
        }

        # Inject invalid records at a controlled 2% rate.
        if number % 50 == 0:
            defect = (number // 50 - 1) % 4

            if defect == 0:
                product["currency"] = "XXX"

            elif defect == 1:
                product["list_price"] = -max(abs(product["list_price"]), 1.0)

            elif defect == 2:
                product["stock_quantity"] = -1

            else:
                product.pop("sku")

        records.append(product)

    return records


def write_vendor_catalog(
    output_file: Path = DEFAULT_OUTPUT_FILE,
    count: int = 5000,
    seed: int = 42,
    overwrite: bool = False,
) -> dict:
    """Write generated catalog records safely."""
    output_file = Path(output_file)

    if output_file.exists() and not overwrite:
        raise FileExistsError(
            f"File already exists: {output_file}. Use --overwrite only if replacement is intended."
        )

    records = generate_vendor_catalog(
        count=count,
        seed=seed,
    )

    output_file.parent.mkdir(
        parents=True,
        exist_ok=True,
    )

    with output_file.open("w", encoding="utf-8") as file:
        json.dump(
            records,
            file,
            indent=2,
            ensure_ascii=False,
        )

    return {
        "records_generated": len(records),
        "invalid_records_injected": count // 50,
        "output_file": str(output_file),
    }


def main():
    parser = argparse.ArgumentParser(description="Generate synthetic vendor catalog products")

    parser.add_argument("--count", type=int, default=5000)
    parser.add_argument("--seed", type=int, default=42)

    parser.add_argument(
        "--output-file",
        type=Path,
        default=DEFAULT_OUTPUT_FILE,
    )

    parser.add_argument(
        "--overwrite",
        action="store_true",
    )

    args = parser.parse_args()

    result = write_vendor_catalog(
        output_file=args.output_file,
        count=args.count,
        seed=args.seed,
        overwrite=args.overwrite,
    )

    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
