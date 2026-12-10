"""The message model and the two contracts every source and destination follows."""

from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Protocol


@dataclass(frozen=True, slots=True)
class Message:
    source_id: str  # the source's name in the config
    topic: str  # MQTT topic, OPC UA node id or HTTP path
    payload: bytes
    timestamp: datetime = field(default_factory=lambda: datetime.now(timezone.utc))
    metadata: dict[str, str] = field(default_factory=dict)  # sent to Pulsar as message properties


Emit = Callable[[Message], None]  # hands a message to every destination of the source's pipelines


class Source(Protocol):
    """Built as `cls(source_id, config, emit)`; calls `emit` from its own thread for every message."""

    def start(self) -> None:
        """Starts receiving in the background; raises on a configuration or bind error."""

    def stop(self) -> None:
        """Stops receiving; returns once no more `emit` calls will happen."""


class Destination(Protocol):
    """Built as `cls(config)`; `publish` may be called from several source threads at once."""

    def connect(self) -> None:
        """Raises if the destination cannot be used."""

    def publish(self, message: Message) -> None:
        """Hands the message over without waiting for delivery; blocks only when full (backpressure)."""

    def stop(self) -> None:
        """Delivers what is in flight (bounded in time), then releases resources."""
