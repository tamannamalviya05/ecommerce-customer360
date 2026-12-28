import base64
import json
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest

from src.ingestion.mysql_cdc_consumer import (
    append_bronze_record,
    consume,
    decode_connect_decimal,
    deserialize_value,
    normalize_decimal_fields,
    prepare_bronze_record,
)


def test_decode_connect_decimal():
    encoded = base64.b64encode((99900).to_bytes(3, "big", signed=True)).decode()
    assert decode_connect_decimal(encoded) == "999.00"


def test_normalize_decimal_fields():
    event = {
        "payload": {
            "after": {"price": "AYY8", "total_amount": "AYY8"},
            "before": None,
        }
    }

    result = normalize_decimal_fields(event)

    assert result["payload"]["after"]["price"] == "999.00"
    assert result["payload"]["after"]["total_amount"] == "999.00"


def test_prepare_bronze_record():
    event = {"payload": {"op": "c"}}

    record = prepare_bronze_record(
        event,
        "ecommerce.ecommerce.customers",
        0,
        12,
    )

    assert record["_source_system"] == "mysql_debezium"
    assert record["_topic"] == "ecommerce.ecommerce.customers"
    assert record["_partition"] == 0
    assert record["_offset"] == 12
    assert record["_batch_id"] == "ecommerce.ecommerce.customers-0-12"
    assert record["raw_payload"] == event
    assert "_ingested_at" in record


def test_append_bronze_record(tmp_path):
    record = {
        "_topic": "ecommerce.ecommerce.customers",
        "_partition": 0,
        "_offset": 12,
        "_batch_id": "ecommerce.ecommerce.customers-0-12",
        "raw_payload": {"payload": {"op": "c"}},
    }

    output_path = append_bronze_record(record, tmp_path)

    assert output_path.exists()
    saved_record = json.loads(output_path.read_text(encoding="utf-8"))
    assert saved_record == record


def test_load_existing_event_ids(tmp_path):
    from src.ingestion.mysql_cdc_consumer import load_existing_event_ids

    record = {
        "_topic": "ecommerce.ecommerce.customers",
        "_partition": 0,
        "_offset": 12,
    }
    (tmp_path / "customers.jsonl").write_text(
        json.dumps(record) + "\n",
        encoding="utf-8",
    )

    assert load_existing_event_ids(tmp_path) == {("ecommerce.ecommerce.customers", 0, 12)}


def test_append_bronze_record_skips_duplicate(tmp_path):
    from src.ingestion.mysql_cdc_consumer import load_existing_event_ids

    record = {
        "_topic": "ecommerce.ecommerce.customers",
        "_partition": 0,
        "_offset": 12,
        "_batch_id": "ecommerce.ecommerce.customers-0-12",
        "raw_payload": {"payload": {"op": "c"}},
    }
    seen_event_ids = set()

    append_bronze_record(record, tmp_path, seen_event_ids)
    append_bronze_record(record, tmp_path, seen_event_ids)

    output_path = tmp_path / "ecommerce_ecommerce_customers.jsonl"
    assert len(output_path.read_text(encoding="utf-8").splitlines()) == 1
    assert load_existing_event_ids(tmp_path) == {("ecommerce.ecommerce.customers", 0, 12)}


def make_message(value, offset=12, serialized_value_size=100):
    """Create a mock Kafka message."""
    return SimpleNamespace(
        topic="ecommerce.ecommerce.customers",
        partition=0,
        offset=offset,
        value=value,
        serialized_value_size=serialized_value_size,
    )


def test_deserialize_tombstone():
    """Kafka tombstones should deserialize safely."""
    assert deserialize_value(None) is None


def test_deserialize_valid_event():
    """Valid Kafka JSON should deserialize correctly."""
    event = {"payload": {"op": "r"}}

    result = deserialize_value(json.dumps(event).encode("utf-8"))

    assert result == event


def test_snapshot_event_processing(tmp_path):
    """Snapshot events should be persisted and committed."""
    event = {
        "payload": {
            "op": "r",
            "before": None,
            "after": {
                "customer_id": 101,
                "first_name": "Test",
            },
        }
    }

    message = make_message(event)
    consumer = MagicMock()
    consumer.__iter__.return_value = iter([message])

    with patch("kafka.KafkaConsumer", return_value=consumer):
        consume(output_dir=tmp_path)

    output_path = tmp_path / "ecommerce_ecommerce_customers.jsonl"

    assert output_path.exists()

    record = json.loads(output_path.read_text(encoding="utf-8"))

    assert record["raw_payload"]["payload"]["op"] == "r"
    assert record["raw_payload"]["payload"]["after"]["customer_id"] == 101

    consumer.commit.assert_called_once()
    consumer.close.assert_called_once()


def test_idempotency_after_restart(tmp_path):
    """Replayed Kafka events should not create duplicate records."""
    event = {
        "payload": {
            "op": "r",
            "after": {"customer_id": 101},
        }
    }

    record = prepare_bronze_record(
        event,
        "ecommerce.ecommerce.customers",
        0,
        12,
    )

    append_bronze_record(record, tmp_path)

    replayed_record = prepare_bronze_record(
        event,
        "ecommerce.ecommerce.customers",
        0,
        12,
    )

    append_bronze_record(replayed_record, tmp_path)

    output_path = tmp_path / "ecommerce_ecommerce_customers.jsonl"

    records = output_path.read_text(encoding="utf-8").splitlines()

    assert len(records) == 1
    assert json.loads(records[0]) == record


def test_consumer_skips_tombstone(tmp_path):
    """Tombstones should be skipped and their offsets committed."""
    message = make_message(
        value=None,
        offset=15,
        serialized_value_size=-1,
    )

    consumer = MagicMock()
    consumer.__iter__.return_value = iter([message])

    with patch("kafka.KafkaConsumer", return_value=consumer):
        consume(output_dir=tmp_path)

    assert list(tmp_path.glob("*.jsonl")) == []

    consumer.commit.assert_called_once()

    committed_offsets = consumer.commit.call_args.kwargs["offsets"]

    assert len(committed_offsets) == 1

    partition, metadata = next(iter(committed_offsets.items()))

    assert partition.topic == message.topic
    assert partition.partition == 0
    assert metadata.offset == 16

    consumer.close.assert_called_once()


def test_persistence_failure_does_not_commit(tmp_path):
    """Failed Bronze persistence must not commit Kafka offsets."""
    message = make_message(
        {"payload": {"op": "c"}},
    )

    consumer = MagicMock()
    consumer.__iter__.return_value = iter([message])

    with (
        patch("kafka.KafkaConsumer", return_value=consumer),
        patch(
            "src.ingestion.mysql_cdc_consumer.append_bronze_record",
            side_effect=OSError("Simulated disk write failure"),
        ),
        pytest.raises(OSError, match="Simulated disk write failure"),
    ):
        consume(output_dir=tmp_path)

    consumer.commit.assert_not_called()
    consumer.close.assert_called_once()


def test_invalid_event_does_not_commit(tmp_path):
    """Unexpected non-object events must fail without committing."""
    message = make_message(["invalid", "event"])

    consumer = MagicMock()
    consumer.__iter__.return_value = iter([message])

    with (
        patch("kafka.KafkaConsumer", return_value=consumer),
        pytest.raises(ValueError, match="Unexpected CDC event"),
    ):
        consume(output_dir=tmp_path)

    consumer.commit.assert_not_called()
    consumer.close.assert_called_once()


def test_offset_commit_after_persistence(tmp_path):
    """Kafka offsets should be committed only after file persistence."""
    message = make_message(
        {"payload": {"op": "c"}},
        offset=20,
    )

    consumer = MagicMock()
    consumer.__iter__.return_value = iter([message])

    output_path = tmp_path / "ecommerce_ecommerce_customers.jsonl"

    def verify_persistence(offsets):
        assert output_path.exists()

        record = json.loads(output_path.read_text(encoding="utf-8"))

        assert record["_offset"] == 20
        assert len(offsets) == 1

        partition, metadata = next(iter(offsets.items()))

        assert partition.topic == message.topic
        assert partition.partition == 0
        assert metadata.offset == 21

    consumer.commit.side_effect = verify_persistence

    with patch("kafka.KafkaConsumer", return_value=consumer):
        consume(output_dir=tmp_path)

    consumer.commit.assert_called_once()
    consumer.close.assert_called_once()
