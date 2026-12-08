"""Load shared reference data for synthetic source generators."""

from __future__ import annotations

import json
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]
REFERENCE_DIR = PROJECT_ROOT / "data" / "reference"

SUPPORTED_DATASETS = {
    "customers",
    "orders",
    "products",
    "order_items",
}


def load_reference_data(
    dataset: str,
    reference_dir: Path = REFERENCE_DIR,
) -> list[dict]:
    """Load a shared reference dataset."""

    if dataset not in SUPPORTED_DATASETS:
        raise ValueError(f"Unsupported reference dataset: {dataset}")

    file_path = reference_dir / f"{dataset}.json"

    if not file_path.exists():
        raise FileNotFoundError(
            f"Reference file not found: {file_path}. "
            "Run python -m src.producers.export_mysql_reference first."
        )

    with file_path.open("r", encoding="utf-8") as file:
        records = json.load(file)

    if not isinstance(records, list) or not records:
        raise ValueError(f"Invalid or empty reference dataset: {dataset}")

    if not all(isinstance(record, dict) for record in records):
        raise ValueError(f"Invalid records in reference dataset: {dataset}")

    return records
