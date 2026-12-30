"""Consume Debezium MySQL CDC events and persist raw Bronze JSONL records."""

from __future__ import annotations

import base64
import json
import logging
import os
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any

LOGGER = logging.getLogger(__name__)

TOPICS = (
    "ecommerce.ecommerce.customers",
    "ecommerce.ecommerce.orders",
    "ecommerce.ecommerce.order_items",
)

EventIdentity = tuple[str, int, int]


def decode_connect_decimal(value: str | bytes, scale: int = 2) -> str:
    """Decode a Kafka Connect Decimal value encoded as base64 bytes."""
    raw = base64.b64decode(value) if isinstance(value, str) else value
    unscaled = int.from_bytes(raw, byteorder="big", signed=True)
    return str(Decimal(unscaled).scaleb(-scale))


def normalize_decimal_fields(record: dict[str, Any]) -> dict[str, Any]:
    """Decode known MySQL DECIMAL fields in a Debezium record."""
    normalized = dict(record)
    payload = normalized.get("payload")

    if not isinstance(payload, dict):
        return normalized

    payload = dict(payload)

    decimal_fields = (
        "price",
        "total_amount",
        "unit_price",
        "discount_amount",
        "tax_amount",
        "shipping_amount",
        "line_total",
    )

    for image in ("after", "before"):
        row = payload.get(image)

        if isinstance(row, dict):
            row = dict(row)

            for field in decimal_fields:
                value = row.get(field)

                if isinstance(value, str):
                    row[field] = decode_connect_decimal(value)

            payload[image] = row

    normalized["payload"] = payload

    return normalized


def deserialize_value(value: bytes | None) -> Any:
    """Deserialize Kafka values while safely handling tombstones."""
    if value is None:
        return None

    return json.loads(value.decode("utf-8"))


def prepare_bronze_record(
    event: dict[str, Any],
    topic: str,
    partition: int,
    offset: int,
) -> dict[str, Any]:
    """Add ingestion metadata while preserving the original CDC envelope."""
    return {
        "_ingested_at": datetime.now(timezone.utc).isoformat(),
        "_source_system": "mysql_debezium",
        "_topic": topic,
        "_partition": partition,
        "_offset": offset,
        "_batch_id": f"{topic}-{partition}-{offset}",
        "raw_payload": event,
    }


def load_existing_event_ids(output_dir: Path) -> set[EventIdentity]:
    """Load previously persisted Kafka event identities from Bronze JSONL."""
    existing_ids: set[EventIdentity] = set()

    if not output_dir.exists():
        return existing_ids

    for file_path in output_dir.glob("*.jsonl"):
        with file_path.open("r", encoding="utf-8") as file:
            for line_number, line in enumerate(file, start=1):
                if not line.strip():
                    continue

                try:
                    record = json.loads(line)

                    identity = (
                        str(record["_topic"]),
                        int(record["_partition"]),
                        int(record["_offset"]),
                    )

                except (json.JSONDecodeError, KeyError, TypeError, ValueError) as exc:
                    raise ValueError(
                        f"Invalid Bronze record in {file_path}, line {line_number}"
                    ) from exc

                existing_ids.add(identity)

    return existing_ids


def append_bronze_record(
    record: dict[str, Any],
    output_dir: Path,
    seen_event_ids: set[EventIdentity] | None = None,
) -> Path:
    """Append an event once, using its Kafka identity for replay protection."""
    output_dir.mkdir(parents=True, exist_ok=True)

    topic = str(record["_topic"]).replace(".", "_")
    output_path = output_dir / f"{topic}.jsonl"

    identity = (
        str(record["_topic"]),
        int(record["_partition"]),
        int(record["_offset"]),
    )

    if seen_event_ids is None:
        seen_event_ids = load_existing_event_ids(output_dir)

    if identity in seen_event_ids:
        LOGGER.info(
            "Skipping previously stored CDC event: %s",
            record["_batch_id"],
        )
        return output_path

    with output_path.open("a", encoding="utf-8") as file:
        file.write(json.dumps(record, ensure_ascii=False) + "\n")

        # Flush buffered data before allowing Kafka offset commit.
        file.flush()
        os.fsync(file.fileno())

    # Register the event only after successful persistence.
    seen_event_ids.add(identity)

    return output_path


def commit_message_offset(consumer: Any, message: Any) -> None:
    """Commit only the processed message partition's next offset."""
    from kafka.structs import OffsetAndMetadata, TopicPartition

    topic_partition = TopicPartition(
        message.topic,
        message.partition,
    )

    consumer.commit(
        offsets={
            topic_partition: OffsetAndMetadata(
                message.offset + 1,
                "",
                -1,
            )
        }
    )


def consume(
    bootstrap_servers: str | None = None,
    output_dir: Path = Path("data/bronze/mysql_cdc"),
) -> None:
    """Consume CDC messages continuously and append them idempotently to Bronze."""
    from kafka import KafkaConsumer

    bootstrap_servers = bootstrap_servers or os.getenv(
        "KAFKA_BOOTSTRAP_SERVERS",
        "localhost:29092",
    )

    seen_event_ids = load_existing_event_ids(output_dir)

    LOGGER.info(
        "Loaded %s existing Bronze event identities",
        len(seen_event_ids),
    )

    consumer = KafkaConsumer(
        *TOPICS,
        bootstrap_servers=bootstrap_servers,
        auto_offset_reset="earliest",
        enable_auto_commit=False,
        value_deserializer=deserialize_value,
        key_deserializer=deserialize_value,
        group_id="ecommerce-mysql-cdc-bronze",
    )

    LOGGER.info("Listening to MySQL CDC topics: %s", TOPICS)

    try:
        for message in consumer:
            event = message.value

            # Skip genuine Kafka tombstones safely.
            if event is None and message.serialized_value_size == -1:
                LOGGER.info(
                    "Skipping Kafka tombstone at %s:%s:%s",
                    message.topic,
                    message.partition,
                    message.offset,
                )

                commit_message_offset(consumer, message)
                continue

            # Fail explicitly instead of silently losing invalid events.
            if not isinstance(event, dict):
                raise ValueError(
                    f"Unexpected CDC event at {message.topic}:{message.partition}:{message.offset}"
                )

            # Normalize decimal fields and preserve the CDC envelope.
            event = normalize_decimal_fields(event)

            record = prepare_bronze_record(
                event=event,
                topic=message.topic,
                partition=message.partition,
                offset=message.offset,
            )

            # Persist the event with Kafka identity-based deduplication.
            append_bronze_record(
                record,
                output_dir,
                seen_event_ids,
            )

            # Commit only after successful persistence or duplicate detection.
            commit_message_offset(consumer, message)

            LOGGER.info(
                "Processed CDC event: %s",
                record["_batch_id"],
            )

    except KeyboardInterrupt:
        LOGGER.info("CDC consumer stopped by user.")

    except Exception:
        LOGGER.exception("CDC consumer failed. Uncommitted events may be replayed.")
        raise

    finally:
        consumer.close()
        LOGGER.info("Kafka consumer connection closed.")


if __name__ == "__main__":
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )

    consume()
