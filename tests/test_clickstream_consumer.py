import json
from threading import Event
from unittest.mock import MagicMock

import pytest
from kafka import TopicPartition
from kafka.errors import UnknownError
from kafka.structs import OffsetAndMetadata

from src.ingestion import clickstream_consumer
from src.ingestion.clickstream_consumer import (
    commit_offsets_with_retry,
    consume,
)


@pytest.fixture
def offsets():
    return {TopicPartition("ecommerce.clickstream", 0): OffsetAndMetadata(501, "", -1)}


def test_commit_offsets_success(offsets):
    consumer = MagicMock()

    commit_offsets_with_retry(consumer, offsets)

    consumer.commit.assert_called_once_with(offsets=offsets)


def test_commit_empty_offsets():
    consumer = MagicMock()

    commit_offsets_with_retry(consumer, {})

    consumer.commit.assert_not_called()


def test_commit_retries_transient_error(monkeypatch, offsets):
    consumer = MagicMock()
    consumer.commit.side_effect = [
        UnknownError(),
        None,
    ]

    sleep = MagicMock()
    monkeypatch.setattr(clickstream_consumer.time, "sleep", sleep)

    commit_offsets_with_retry(consumer, offsets)

    assert consumer.commit.call_count == 2
    sleep.assert_called_once_with(2)


def test_commit_fails_after_max_retries(monkeypatch, offsets):
    consumer = MagicMock()
    consumer.commit.side_effect = UnknownError()

    sleep = MagicMock()
    monkeypatch.setattr(clickstream_consumer.time, "sleep", sleep)

    with pytest.raises(UnknownError):
        commit_offsets_with_retry(consumer, offsets, max_retries=3)

    assert consumer.commit.call_count == 3
    assert sleep.call_count == 2


def test_consume_batch_and_final_commit(monkeypatch, tmp_path):
    consumer = MagicMock()
    messages = []

    for offset in range(5):
        message = MagicMock()
        message.topic = "ecommerce.clickstream"
        message.partition = 0
        message.offset = offset
        message.value = {
            "event_id": f"event-{offset}",
            "event_type": "page_view",
        }
        messages.append(message)

    partition = TopicPartition("ecommerce.clickstream", 0)

    consumer.poll.side_effect = [
        {partition: messages[:2]},
        {partition: messages[2:4]},
        {partition: messages[4:]},
    ]

    monkeypatch.setattr(
        clickstream_consumer,
        "KafkaConsumer",
        MagicMock(return_value=consumer),
    )

    processed = consume(
        output_dir=tmp_path,
        max_messages=5,
        commit_batch_size=2,
    )

    assert processed == 5
    assert consumer.commit.call_count == 3

    partition = TopicPartition("ecommerce.clickstream", 0)

    committed_offsets = [
        call.kwargs["offsets"][partition].offset for call in consumer.commit.call_args_list
    ]

    assert committed_offsets == [2, 4, 5]

    output_file = tmp_path / "clickstream_events.jsonl"

    assert len(output_file.read_text(encoding="utf-8").splitlines()) == 5

    consumer.close.assert_called_once()


def test_consume_rejects_invalid_batch_size(tmp_path):
    with pytest.raises(
        ValueError,
        match="commit_batch_size must be at least 1",
    ):
        consume(
            output_dir=tmp_path,
            commit_batch_size=0,
        )


def create_mock_message(offset, partition=0):
    """Create a mock Kafka clickstream message."""
    message = MagicMock()
    message.topic = "ecommerce.clickstream"
    message.partition = partition
    message.offset = offset
    message.value = {
        "event_id": f"event-{partition}-{offset}",
        "event_type": "page_view",
    }
    return message


def test_time_based_commit_during_inactivity(monkeypatch, tmp_path):
    consumer = MagicMock()
    shutdown_event = Event()
    partition = TopicPartition("ecommerce.clickstream", 0)
    clock = [0]

    monkeypatch.setattr(
        clickstream_consumer.time,
        "monotonic",
        lambda: clock[0],
    )

    def poll(*args, **kwargs):
        clock[0] += 10

        if clock[0] == 10:
            return {partition: [create_mock_message(0)]}

        if clock[0] == 50:
            shutdown_event.set()

        return {}

    consumer.poll.side_effect = poll

    monkeypatch.setattr(
        clickstream_consumer,
        "KafkaConsumer",
        MagicMock(return_value=consumer),
    )

    commit_times = []

    def commit(*args, **kwargs):
        commit_times.append(clock[0])

    consumer.commit.side_effect = commit

    processed = consume(
        output_dir=tmp_path,
        commit_batch_size=500,
        commit_interval_seconds=30,
        shutdown_event=shutdown_event,
    )

    assert processed == 1
    assert commit_times == [40]

    consumer.commit.assert_called_once_with(
        offsets={
            partition: OffsetAndMetadata(1, "", -1),
        }
    )


def test_graceful_shutdown_commits_processed_messages(monkeypatch, tmp_path):
    consumer = MagicMock()
    shutdown_event = Event()
    partition = TopicPartition("ecommerce.clickstream", 0)

    consumer.poll.return_value = {
        partition: [
            create_mock_message(0),
            create_mock_message(1),
            create_mock_message(2),
        ]
    }

    monkeypatch.setattr(
        clickstream_consumer,
        "KafkaConsumer",
        MagicMock(return_value=consumer),
    )

    original_append = clickstream_consumer.append_bronze_record

    def append_and_shutdown(*args, **kwargs):
        result = original_append(*args, **kwargs)
        shutdown_event.set()
        return result

    monkeypatch.setattr(
        clickstream_consumer,
        "append_bronze_record",
        append_and_shutdown,
    )

    processed = consume(
        output_dir=tmp_path,
        shutdown_event=shutdown_event,
    )

    assert processed == 1

    consumer.commit.assert_called_once_with(
        offsets={
            partition: OffsetAndMetadata(1, "", -1),
        }
    )

    output_file = tmp_path / "clickstream_events.jsonl"

    records = [json.loads(line) for line in output_file.read_text(encoding="utf-8").splitlines()]

    assert len(records) == 1
    assert records[0]["_offset"] == 0

    consumer.close.assert_called_once()


def test_file_sync_occurs_before_offset_commit(monkeypatch, tmp_path):
    consumer = MagicMock()
    partition = TopicPartition("ecommerce.clickstream", 0)
    operations = []

    consumer.poll.return_value = {partition: [create_mock_message(0)]}

    monkeypatch.setattr(
        clickstream_consumer,
        "KafkaConsumer",
        MagicMock(return_value=consumer),
    )

    original_sync = clickstream_consumer.sync_bronze_file

    def sync_file(output_dir):
        original_sync(output_dir)
        operations.append("sync")

    def commit(*args, **kwargs):
        operations.append("commit")

    monkeypatch.setattr(
        clickstream_consumer,
        "sync_bronze_file",
        sync_file,
    )

    consumer.commit.side_effect = commit

    processed = consume(
        output_dir=tmp_path,
        max_messages=1,
        commit_batch_size=1,
    )

    assert processed == 1
    assert operations == ["sync", "commit"]


def test_sync_failure_prevents_offset_commit(monkeypatch, tmp_path):
    consumer = MagicMock()
    partition = TopicPartition("ecommerce.clickstream", 0)

    consumer.poll.return_value = {partition: [create_mock_message(0)]}

    monkeypatch.setattr(
        clickstream_consumer,
        "KafkaConsumer",
        MagicMock(return_value=consumer),
    )

    monkeypatch.setattr(
        clickstream_consumer.os,
        "fsync",
        MagicMock(side_effect=OSError("Disk synchronization failed")),
    )

    with pytest.raises(
        OSError,
        match="Disk synchronization failed",
    ):
        consume(
            output_dir=tmp_path,
            max_messages=1,
            commit_batch_size=1,
        )

    consumer.commit.assert_not_called()
    consumer.close.assert_called_once()


def test_write_failure_prevents_offset_commit(monkeypatch, tmp_path):
    consumer = MagicMock()
    partition = TopicPartition("ecommerce.clickstream", 0)

    consumer.poll.return_value = {
        partition: [
            create_mock_message(0),
            create_mock_message(1),
        ]
    }

    monkeypatch.setattr(
        clickstream_consumer,
        "KafkaConsumer",
        MagicMock(return_value=consumer),
    )

    original_append = clickstream_consumer.append_bronze_record

    def append_with_failure(record, output_dir, seen_event_ids):
        if record["_offset"] == 1:
            raise OSError("Bronze write failed")

        return original_append(
            record,
            output_dir,
            seen_event_ids,
        )

    monkeypatch.setattr(
        clickstream_consumer,
        "append_bronze_record",
        append_with_failure,
    )

    with pytest.raises(
        OSError,
        match="Bronze write failed",
    ):
        consume(
            output_dir=tmp_path,
            max_messages=2,
            commit_batch_size=500,
        )

    consumer.commit.assert_not_called()
    consumer.close.assert_called_once()


def test_replayed_events_are_not_duplicated(monkeypatch, tmp_path):
    partition = TopicPartition("ecommerce.clickstream", 0)

    first_consumer = MagicMock()
    second_consumer = MagicMock()

    first_consumer.poll.return_value = {
        partition: [
            create_mock_message(0),
            create_mock_message(1),
        ]
    }

    second_consumer.poll.return_value = {
        partition: [
            create_mock_message(0),
            create_mock_message(1),
        ]
    }

    monkeypatch.setattr(
        clickstream_consumer,
        "KafkaConsumer",
        MagicMock(
            side_effect=[
                first_consumer,
                second_consumer,
            ]
        ),
    )

    first_processed = consume(
        output_dir=tmp_path,
        max_messages=2,
    )

    second_processed = consume(
        output_dir=tmp_path,
        max_messages=2,
    )

    output_file = tmp_path / "clickstream_events.jsonl"

    records = [json.loads(line) for line in output_file.read_text(encoding="utf-8").splitlines()]

    assert first_processed == 2
    assert second_processed == 2
    assert len(records) == 2

    assert {record["_event_id"] for record in records} == {
        "event-0-0",
        "event-0-1",
    }

    second_consumer.commit.assert_called_once_with(
        offsets={
            partition: OffsetAndMetadata(2, "", -1),
        }
    )


def test_consume_respects_max_messages(monkeypatch, tmp_path):
    consumer = MagicMock()
    partition = TopicPartition("ecommerce.clickstream", 0)

    consumer.poll.return_value = {
        partition: [
            create_mock_message(0),
            create_mock_message(1),
            create_mock_message(2),
            create_mock_message(3),
            create_mock_message(4),
        ]
    }

    monkeypatch.setattr(
        clickstream_consumer,
        "KafkaConsumer",
        MagicMock(return_value=consumer),
    )

    processed = consume(
        output_dir=tmp_path,
        max_messages=2,
        commit_batch_size=500,
    )

    output_file = tmp_path / "clickstream_events.jsonl"

    records = [json.loads(line) for line in output_file.read_text(encoding="utf-8").splitlines()]

    assert processed == 2
    assert len(records) == 2
    assert [record["_offset"] for record in records] == [0, 1]

    consumer.commit.assert_called_once_with(
        offsets={
            partition: OffsetAndMetadata(2, "", -1),
        }
    )


def test_consume_rejects_invalid_commit_interval(tmp_path):
    with pytest.raises(
        ValueError,
        match="commit_interval_seconds must be at least 1",
    ):
        consume(
            output_dir=tmp_path,
            commit_interval_seconds=0,
        )
