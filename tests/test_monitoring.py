"""Unit tests for Kinesis monitoring module."""
import sys
import os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "kinesis_app"))

import pytest
from monitoring import KinesisMonitor


class TestKinesisMonitor:
    def _make_monitor(self):
        return KinesisMonitor("test-stream", port=9090)

    def test_monitor_init(self):
        monitor = self._make_monitor()
        assert monitor.stream_name == "test-stream"
        assert monitor.port == 9090
        assert monitor._running is False

    def test_get_summary(self):
        monitor = self._make_monitor()
        summary = monitor.get_summary()
        assert summary["stream"] == "test-stream"
        assert "prometheus_available" in summary
        assert summary["metrics_port"] == 9090

    def test_record_produce_no_error(self):
        monitor = self._make_monitor()
        # Should not raise even without prometheus
        monitor.record_produce("payment-service", 100, 0.05)

    def test_record_consume_no_error(self):
        monitor = self._make_monitor()
        monitor.record_consume("analytics-group", 50, 0.03, shard="shard-0")

    def test_record_failure_no_error(self):
        monitor = self._make_monitor()
        monitor.record_failure("PutRecords", count=5)

    def test_update_throughput_no_error(self):
        monitor = self._make_monitor()
        monitor.update_throughput(10000.0)

    def test_update_consumer_lag_no_error(self):
        monitor = self._make_monitor()
        monitor.update_consumer_lag("shard-0", "analytics-group", 150.0)

    def test_update_shard_utilisation_no_error(self):
        monitor = self._make_monitor()
        monitor.update_shard_utilisation("shard-0", 45.5)

    def test_running_state_before_start(self):
        monitor = self._make_monitor()
        assert not monitor._running
