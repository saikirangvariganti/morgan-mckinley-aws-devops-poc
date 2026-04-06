"""
Prometheus metrics exporter for Kinesis stream health monitoring.
Exposes throughput, consumer lag, error rate, and latency percentiles.
"""
import logging
import time
from typing import Optional

try:
    from prometheus_client import (
        Counter,
        Gauge,
        Histogram,
        start_http_server,
        REGISTRY,
    )
    PROMETHEUS_AVAILABLE = True
except ImportError:
    PROMETHEUS_AVAILABLE = False

log = logging.getLogger(__name__)

# ── Metrics Definitions ───────────────────────────────────────────────────────

if PROMETHEUS_AVAILABLE:
    EVENTS_PRODUCED_TOTAL = Counter(
        "kinesis_events_produced_total",
        "Total number of events sent to Kinesis",
        ["stream", "service"],
    )
    EVENTS_CONSUMED_TOTAL = Counter(
        "kinesis_events_consumed_total",
        "Total number of events consumed from Kinesis",
        ["stream", "consumer_group"],
    )
    EVENTS_FAILED_TOTAL = Counter(
        "kinesis_events_failed_total",
        "Total number of failed Kinesis put/get operations",
        ["stream", "operation"],
    )
    PRODUCER_THROUGHPUT = Gauge(
        "kinesis_producer_throughput_events_per_second",
        "Current producer throughput in events per second",
        ["stream"],
    )
    CONSUMER_LAG = Gauge(
        "kinesis_consumer_lag_milliseconds",
        "Estimated consumer lag in milliseconds",
        ["stream", "shard", "consumer_group"],
    )
    SHARD_UTILISATION = Gauge(
        "kinesis_shard_utilisation_percent",
        "Estimated shard utilisation percentage",
        ["stream", "shard"],
    )
    PUT_LATENCY = Histogram(
        "kinesis_put_latency_seconds",
        "Latency of PutRecords API calls",
        ["stream"],
        buckets=[0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5],
    )
    GET_LATENCY = Histogram(
        "kinesis_get_latency_seconds",
        "Latency of GetRecords API calls",
        ["stream", "shard"],
        buckets=[0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0],
    )


class KinesisMonitor:
    """Collects and exposes Kinesis health metrics via Prometheus."""

    def __init__(self, stream_name: str, port: int = 8000):
        self.stream_name = stream_name
        self.port = port
        self._running = False

    def record_produce(self, service: str, count: int, latency_s: float) -> None:
        if not PROMETHEUS_AVAILABLE:
            return
        EVENTS_PRODUCED_TOTAL.labels(stream=self.stream_name, service=service).inc(count)
        PUT_LATENCY.labels(stream=self.stream_name).observe(latency_s)

    def record_consume(self, consumer_group: str, count: int, latency_s: float, shard: str = "unknown") -> None:
        if not PROMETHEUS_AVAILABLE:
            return
        EVENTS_CONSUMED_TOTAL.labels(stream=self.stream_name, consumer_group=consumer_group).inc(count)
        GET_LATENCY.labels(stream=self.stream_name, shard=shard).observe(latency_s)

    def record_failure(self, operation: str, count: int = 1) -> None:
        if not PROMETHEUS_AVAILABLE:
            return
        EVENTS_FAILED_TOTAL.labels(stream=self.stream_name, operation=operation).inc(count)

    def update_throughput(self, events_per_second: float) -> None:
        if not PROMETHEUS_AVAILABLE:
            return
        PRODUCER_THROUGHPUT.labels(stream=self.stream_name).set(events_per_second)

    def update_consumer_lag(self, shard: str, consumer_group: str, lag_ms: float) -> None:
        if not PROMETHEUS_AVAILABLE:
            return
        CONSUMER_LAG.labels(
            stream=self.stream_name, shard=shard, consumer_group=consumer_group
        ).set(lag_ms)

    def update_shard_utilisation(self, shard: str, utilisation_pct: float) -> None:
        if not PROMETHEUS_AVAILABLE:
            return
        SHARD_UTILISATION.labels(stream=self.stream_name, shard=shard).set(utilisation_pct)

    def start(self) -> None:
        """Start the Prometheus HTTP metrics server."""
        if not PROMETHEUS_AVAILABLE:
            log.warning("prometheus_client not installed, metrics server not started")
            return
        log.info("Starting Prometheus metrics server on port %d", self.port)
        start_http_server(self.port)
        self._running = True

    def get_summary(self) -> dict:
        """Return a text summary of current metric state (for testing)."""
        return {
            "stream": self.stream_name,
            "prometheus_available": PROMETHEUS_AVAILABLE,
            "metrics_port": self.port,
            "running": self._running,
        }
