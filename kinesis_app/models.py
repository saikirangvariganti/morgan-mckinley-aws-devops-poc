"""Event data models for Kinesis producer/consumer."""
from dataclasses import dataclass, field, asdict
from datetime import datetime, timezone
from typing import Optional
import json
import uuid


@dataclass
class PlatformEvent:
    """Represents a platform event for Kinesis streaming."""
    event_id: str = field(default_factory=lambda: str(uuid.uuid4()))
    event_type: str = "platform.event"
    source_service: str = "unknown"
    payload: dict = field(default_factory=dict)
    timestamp: str = field(
        default_factory=lambda: datetime.now(timezone.utc).isoformat()
    )
    schema_version: str = "1.0"

    def to_json(self) -> str:
        return json.dumps(asdict(self))

    def to_bytes(self) -> bytes:
        return self.to_json().encode("utf-8")

    @classmethod
    def from_bytes(cls, data: bytes) -> "PlatformEvent":
        d = json.loads(data.decode("utf-8"))
        return cls(**d)

    @classmethod
    def from_json(cls, data: str) -> "PlatformEvent":
        return cls(**json.loads(data))


@dataclass
class KinesisRecord:
    """Wrapper for a Kinesis stream record."""
    sequence_number: str
    approximate_arrival_timestamp: float
    data: bytes
    partition_key: str
    shard_id: Optional[str] = None

    def decode_event(self) -> PlatformEvent:
        return PlatformEvent.from_bytes(self.data)


@dataclass
class ProducerMetrics:
    """Metrics collected during Kinesis production."""
    events_sent: int = 0
    events_failed: int = 0
    bytes_sent: int = 0
    batches_sent: int = 0
    total_latency_ms: float = 0.0

    @property
    def avg_latency_ms(self) -> float:
        if self.batches_sent == 0:
            return 0.0
        return self.total_latency_ms / self.batches_sent

    @property
    def success_rate(self) -> float:
        total = self.events_sent + self.events_failed
        if total == 0:
            return 1.0
        return self.events_sent / total


@dataclass
class ConsumerCheckpoint:
    """Checkpoint for a Kinesis consumer shard."""
    stream_name: str
    shard_id: str
    sequence_number: str
    sub_sequence_number: int = 0
    updated_at: str = field(
        default_factory=lambda: datetime.now(timezone.utc).isoformat()
    )
