"""Unit tests for Kinesis producer — runs without AWS credentials (mock mode)."""
import sys
import os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "kinesis_app"))

import pytest
from models import PlatformEvent, ProducerMetrics
from producer import KinesisProducer, MAX_BATCH_SIZE


class TestPlatformEvent:
    def test_event_creation_defaults(self):
        event = PlatformEvent()
        assert event.event_id
        assert event.schema_version == "1.0"
        assert event.event_type == "platform.event"

    def test_event_serialise_deserialise(self):
        event = PlatformEvent(
            event_type="payment.initiated",
            source_service="payment-service",
            payload={"amount": 100, "currency": "GBP"},
        )
        data = event.to_bytes()
        recovered = PlatformEvent.from_bytes(data)
        assert recovered.event_id == event.event_id
        assert recovered.event_type == event.event_type
        assert recovered.payload["amount"] == 100

    def test_event_json_round_trip(self):
        event = PlatformEvent(source_service="auth-service")
        json_str = event.to_json()
        recovered = PlatformEvent.from_json(json_str)
        assert recovered.event_id == event.event_id

    def test_event_to_bytes_is_utf8(self):
        event = PlatformEvent()
        data = event.to_bytes()
        assert isinstance(data, bytes)
        # Should decode back to valid JSON
        import json
        decoded = json.loads(data.decode("utf-8"))
        assert decoded["event_id"] == event.event_id


class TestProducerMetrics:
    def test_avg_latency_no_batches(self):
        m = ProducerMetrics()
        assert m.avg_latency_ms == 0.0

    def test_avg_latency_with_batches(self):
        m = ProducerMetrics(batches_sent=4, total_latency_ms=400.0)
        assert m.avg_latency_ms == 100.0

    def test_success_rate_all_success(self):
        m = ProducerMetrics(events_sent=100, events_failed=0)
        assert m.success_rate == 1.0

    def test_success_rate_partial_failure(self):
        m = ProducerMetrics(events_sent=80, events_failed=20)
        assert m.success_rate == pytest.approx(0.8)

    def test_success_rate_no_events(self):
        m = ProducerMetrics()
        assert m.success_rate == 1.0


class TestKinesisProducerMock:
    def test_mock_producer_init(self):
        producer = KinesisProducer("test-stream", mock=True)
        assert producer.mock is True
        assert producer.client is None

    def test_mock_send_events(self):
        producer = KinesisProducer("test-stream", mock=True)
        events = [PlatformEvent(source_service="svc-a") for _ in range(50)]
        metrics = producer.send_events(events)
        assert metrics.events_sent == 50
        assert metrics.events_failed == 0
        assert metrics.batches_sent >= 1

    def test_mock_send_large_batch(self):
        producer = KinesisProducer("test-stream", mock=True)
        # Over one batch worth to test chunking
        events = [PlatformEvent() for _ in range(MAX_BATCH_SIZE + 100)]
        metrics = producer.send_events(events)
        assert metrics.events_sent == MAX_BATCH_SIZE + 100

    def test_generate_synthetic_events(self):
        producer = KinesisProducer("test-stream", mock=True)
        events = producer.generate_synthetic_events(100)
        assert len(events) == 100
        # Check variety of services
        services = {e.source_service for e in events}
        assert len(services) > 1

    def test_generate_events_have_payload(self):
        producer = KinesisProducer("test-stream", mock=True)
        events = producer.generate_synthetic_events(10, event_type="platform.metric")
        for event in events:
            assert event.event_type == "platform.metric"
            assert "metric" in event.payload
            assert "value" in event.payload

    def test_build_records_format(self):
        producer = KinesisProducer("test-stream", mock=True)
        events = [PlatformEvent(source_service="svc") for _ in range(5)]
        records = producer._build_records(events)
        assert len(records) == 5
        for record in records:
            assert "Data" in record
            assert "PartitionKey" in record
            assert isinstance(record["Data"], bytes)

    def test_bytes_tracked_in_metrics(self):
        producer = KinesisProducer("test-stream", mock=True)
        events = [PlatformEvent() for _ in range(10)]
        metrics = producer.send_events(events)
        assert metrics.bytes_sent > 0
