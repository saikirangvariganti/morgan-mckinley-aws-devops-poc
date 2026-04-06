"""Unit tests for Kinesis consumer — runs without AWS credentials (mock mode)."""
import sys
import os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "kinesis_app"))

import pytest
from models import PlatformEvent, ConsumerCheckpoint
from consumer import KinesisConsumer


class TestConsumerCheckpoint:
    def test_checkpoint_creation(self):
        cp = ConsumerCheckpoint(
            stream_name="test-stream",
            shard_id="shardId-000",
            sequence_number="49590338271490256608559692538361571095921575989136588898",
        )
        assert cp.stream_name == "test-stream"
        assert cp.sub_sequence_number == 0

    def test_checkpoint_has_timestamp(self):
        cp = ConsumerCheckpoint(
            stream_name="s",
            shard_id="shard-0",
            sequence_number="123",
        )
        assert cp.updated_at
        assert "T" in cp.updated_at  # ISO format


class TestKinesisConsumerMock:
    def _make_consumer(self):
        return KinesisConsumer("test-stream", consumer_group="test-group", mock=True)

    def test_mock_consumer_init(self):
        consumer = self._make_consumer()
        assert consumer.mock is True
        assert consumer.client is None
        assert consumer.records_processed == 0

    def test_get_shards_mock(self):
        consumer = self._make_consumer()
        shards = consumer._get_shards()
        assert len(shards) == 2
        assert all("shardId" in s for s in shards)

    def test_get_shard_iterator_mock(self):
        consumer = self._make_consumer()
        it = consumer._get_shard_iterator("shardId-000000000000")
        assert it is not None
        assert "mock-iterator" in it

    def test_consume_mock_processes_records(self):
        consumer = self._make_consumer()
        received = []
        consumer.consume(handler=lambda e: received.append(e), max_iterations=1)
        # 2 shards * 3 mock records = 6
        assert len(received) == 6
        assert consumer.records_processed == 6

    def test_consume_returns_summary(self):
        consumer = self._make_consumer()
        summary = consumer.consume(handler=lambda e: None, max_iterations=1)
        assert "records_processed" in summary
        assert "errors" in summary
        assert "shards" in summary

    def test_consume_handler_receives_events(self):
        consumer = self._make_consumer()
        events_seen = []
        consumer.consume(handler=lambda e: events_seen.append(e), max_iterations=1)
        for event in events_seen:
            assert isinstance(event, PlatformEvent)
            assert event.event_id

    def test_consume_errors_start_at_zero(self):
        consumer = self._make_consumer()
        consumer.consume(handler=lambda e: None, max_iterations=1)
        assert consumer.errors == 0

    def test_consume_multiple_iterations(self):
        consumer = self._make_consumer()
        consumer.consume(handler=lambda e: None, max_iterations=3)
        # Each iteration processes 6 records (2 shards * 3 events)
        # but after first iteration next_iterator is None so stops
        assert consumer.records_processed >= 6
