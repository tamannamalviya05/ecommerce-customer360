"""Consume Kafka clickstream events and persist raw Bronze JSONL records."""

from __future__ import annotations

import argparse
import json
import logging
import os
import signal
import time
from datetime import datetime, timezone
from pathlib import Path
from threading import Event
from typing import Any

from kafka import KafkaConsumer
from kafka.errors import KafkaError, UnknownError
from kafka.structs import OffsetAndMetadata, TopicPartition

LOGGER = logging.getLogger(__name__)

DEFAULT_TOPIC = "ecommerce.clickstream"
DEFAULT_OUTPUT_DIR = Path("data/bronze/clickstream")
DEFAULT_GROUP_ID = "ecommerce-clickstream-bronze"
DEFAULT_COMMIT_BATCH_SIZE = 500
DEFAULT_COMMIT_INTERVAL_SECONDS = 30
DEFAULT_POLL_TIMEOUT_MS = 1000
MAX_COMMIT_RETRIES = 3
COMMIT_RETRY_DELAY = 2


def prepare_bronze_record(
    event: dict[str, Any],
    topic: str,
    partition: int,
    offset: int,
) -> dict[str, Any]:
    """Add ingestion metadata while preserving the original clickstream event."""
    event_id = event.get("event_id")

    if not isinstance(event_id, str) or not event_id.strip():
        raise ValueError("Clickstream event must contain a non-empty event_id")

    return {
        "_ingested_at": datetime.now(timezone.utc).isoformat(),
        "_source_system": "kafka_clickstream",
        "_topic": topic,
        "_partition": partition,
        "_offset": offset,
        "_batch_id": f"{topic}-{partition}-{offset}",
        "_event_id": event_id,
        "raw_payload": event,
    }


def load_existing_event_ids(output_dir: Path) -> set[str]:
    """Load previously persisted clickstream event IDs from Bronze JSONL."""
    existing_ids: set[str] = set()

    if not output_dir.exists():
        return existing_ids

    for file_path in output_dir.glob("*.jsonl"):
        with file_path.open("r", encoding="utf-8") as file:
            for line_number, line in enumerate(file, start=1):
                if not line.strip():
                    continue

                try:
                    record = json.loads(line)
                    event_id = record["_event_id"]

                    if not isinstance(event_id, str) or not event_id.strip():
                        raise ValueError("Invalid event ID")

                except (json.JSONDecodeError, KeyError, TypeError, ValueError) as exc:
                    raise ValueError(
                        f"Invalid Bronze record in {file_path}, line {line_number}"
                    ) from exc

                existing_ids.add(event_id)

    return existing_ids


def append_bronze_record(
    record: dict[str, Any],
    output_dir: Path,
    seen_event_ids: set[str] | None = None,
) -> Path:
    """Append an event once, using its event ID for replay protection."""
    output_dir.mkdir(parents=True, exist_ok=True)
    output_path = output_dir / "clickstream_events.jsonl"
    event_id = str(record["_event_id"])

    if seen_event_ids is not None and event_id in seen_event_ids:
        LOGGER.info("Skipping previously stored clickstream event: %s", event_id)
        return output_path

    with output_path.open("a", encoding="utf-8") as file:
        file.write(json.dumps(record, ensure_ascii=False) + "\n")

    if seen_event_ids is not None:
        seen_event_ids.add(event_id)

    return output_path


def sync_bronze_file(output_dir: Path) -> None:
    """Synchronize persisted Bronze records to disk before offset commits."""
    output_path = output_dir / "clickstream_events.jsonl"

    with output_path.open("ab") as file:
        file.flush()
        os.fsync(file.fileno())


def commit_offsets_with_retry(
    consumer: KafkaConsumer,
    offsets: dict[TopicPartition, OffsetAndMetadata],
    max_retries: int = MAX_COMMIT_RETRIES,
) -> None:
    """Commit persisted offsets with bounded retries."""
    if not offsets:
        return

    for attempt in range(1, max_retries + 1):
        try:
            consumer.commit(offsets=offsets.copy())

            LOGGER.info(
                "Successfully committed offsets: %s",
                offsets,
            )
            return

        except KafkaError as exc:
            if not (exc.retriable or isinstance(exc, UnknownError)):
                raise

            if attempt == max_retries:
                LOGGER.error(
                    "Offset commit failed after %s attempts",
                    max_retries,
                )
                raise

            delay = COMMIT_RETRY_DELAY * (2 ** (attempt - 1))

            LOGGER.warning(
                "Offset commit attempt %s/%s failed: %s. Retrying in %s seconds.",
                attempt,
                max_retries,
                exc,
                delay,
            )

            time.sleep(delay)


def consume(
    bootstrap_servers: str = "localhost:29092",
    topic: str = DEFAULT_TOPIC,
    output_dir: Path = DEFAULT_OUTPUT_DIR,
    group_id: str = DEFAULT_GROUP_ID,
    max_messages: int | None = None,
    commit_batch_size: int = DEFAULT_COMMIT_BATCH_SIZE,
    commit_interval_seconds: int = DEFAULT_COMMIT_INTERVAL_SECONDS,
    shutdown_event: Event | None = None,
) -> int:
    """Consume events with batch-based and time-based offset commits."""

    if max_messages is not None and max_messages < 1:
        raise ValueError("max_messages must be at least 1")

    if commit_batch_size < 1:
        raise ValueError("commit_batch_size must be at least 1")

    if commit_interval_seconds < 1:
        raise ValueError("commit_interval_seconds must be at least 1")

    if shutdown_event is None:
        shutdown_event = Event()

    seen_event_ids = load_existing_event_ids(output_dir)

    LOGGER.info(
        "Loaded %s existing Bronze event IDs",
        len(seen_event_ids),
    )

    consumer = KafkaConsumer(
        topic,
        bootstrap_servers=bootstrap_servers,
        auto_offset_reset="earliest",
        enable_auto_commit=False,
        value_deserializer=lambda value: json.loads(value.decode("utf-8")),
        group_id=group_id,
    )

    processed = 0
    batch_count = 0
    last_commit_time = time.monotonic()

    pending_offsets: dict[TopicPartition, OffsetAndMetadata] = {}

    LOGGER.info("Listening to clickstream topic: %s", topic)

    def flush_pending_offsets() -> None:
        """Synchronize Bronze records before committing pending offsets."""
        nonlocal batch_count, last_commit_time

        if not pending_offsets:
            return

        sync_bronze_file(output_dir)

        commit_offsets_with_retry(
            consumer,
            pending_offsets,
        )

        pending_offsets.clear()
        batch_count = 0
        last_commit_time = time.monotonic()

        LOGGER.info(
            "Processed %s clickstream messages",
            processed,
        )

    try:
        while not shutdown_event.is_set() and (max_messages is None or processed < max_messages):
            records = consumer.poll(
                timeout_ms=DEFAULT_POLL_TIMEOUT_MS,
                max_records=commit_batch_size,
            )

            for messages in records.values():
                for message in messages:
                    if shutdown_event.is_set():
                        break

                    event = message.value

                    if not isinstance(event, dict):
                        raise ValueError(
                            f"Expected JSON object at "
                            f"{message.topic}:{message.partition}:{message.offset}"
                        )

                    record = prepare_bronze_record(
                        event=event,
                        topic=message.topic,
                        partition=message.partition,
                        offset=message.offset,
                    )

                    append_bronze_record(
                        record,
                        output_dir,
                        seen_event_ids,
                    )

                    topic_partition = TopicPartition(
                        message.topic,
                        message.partition,
                    )

                    if not pending_offsets:
                        last_commit_time = time.monotonic()

                    pending_offsets[topic_partition] = OffsetAndMetadata(
                        message.offset + 1,
                        "",
                        -1,
                    )

                    processed += 1
                    batch_count += 1

                    if (
                        batch_count >= commit_batch_size
                        or time.monotonic() - last_commit_time >= commit_interval_seconds
                    ):
                        flush_pending_offsets()

                    if max_messages is not None and processed >= max_messages:
                        break

                if shutdown_event.is_set() or (
                    max_messages is not None and processed >= max_messages
                ):
                    break

            if pending_offsets and time.monotonic() - last_commit_time >= commit_interval_seconds:
                flush_pending_offsets()

    except KeyboardInterrupt:
        LOGGER.info("Clickstream consumer stopped by user.")
        flush_pending_offsets()

    else:
        flush_pending_offsets()

    finally:
        consumer.close()

    LOGGER.info(
        "Processed %s clickstream messages",
        processed,
    )

    return processed


def main() -> None:
    parser = argparse.ArgumentParser(description="Consume Kafka clickstream events into Bronze.")

    parser.add_argument("--max-messages", type=int, default=None)
    parser.add_argument("--bootstrap-servers", default="localhost:29092")
    parser.add_argument("--topic", default=DEFAULT_TOPIC)
    parser.add_argument("--output-dir", type=Path, default=DEFAULT_OUTPUT_DIR)
    parser.add_argument("--group-id", default=DEFAULT_GROUP_ID)

    parser.add_argument(
        "--commit-batch-size",
        type=int,
        default=DEFAULT_COMMIT_BATCH_SIZE,
    )

    parser.add_argument(
        "--commit-interval-seconds",
        type=int,
        default=DEFAULT_COMMIT_INTERVAL_SECONDS,
    )

    args = parser.parse_args()

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )

    shutdown_event = Event()

    def request_shutdown(signum: int, _frame: Any) -> None:
        shutdown_event.set()

    signal.signal(signal.SIGTERM, request_shutdown)
    signal.signal(signal.SIGINT, request_shutdown)

    processed = consume(
        bootstrap_servers=args.bootstrap_servers,
        topic=args.topic,
        output_dir=args.output_dir,
        group_id=args.group_id,
        max_messages=args.max_messages,
        commit_batch_size=args.commit_batch_size,
        commit_interval_seconds=args.commit_interval_seconds,
        shutdown_event=shutdown_event,
    )

    print(f"Processed {processed} clickstream messages.")


if __name__ == "__main__":
    main()
