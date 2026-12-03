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

    consumer.__iter__.return_value = iter(messages)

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
