from __future__ import annotations

from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any
import uuid

from .constants import PROTOCOL_VERSION


class ProtocolValidationError(ValueError):
    """Raised when an AstrBar Protocol envelope is malformed."""


def utc_now_iso() -> str:
    return datetime.now(UTC).isoformat()


def new_event_id(prefix: str = "evt") -> str:
    return f"{prefix}_{uuid.uuid4().hex}"


@dataclass(slots=True)
class Envelope:
    type: str
    payload: dict[str, Any] = field(default_factory=dict)
    id: str = field(default_factory=new_event_id)
    protocol: str = PROTOCOL_VERSION
    timestamp: str = field(default_factory=utc_now_iso)
    session_id: str | None = None
    user_id: str | None = None
    device_id: str | None = None
    correlation_id: str | None = None
    requires_ack: bool = False
    sequence: int | None = None

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "Envelope":
        if not isinstance(data, dict):
            raise ProtocolValidationError("Envelope must be a JSON object")
        protocol = str(data.get("protocol", ""))
        if protocol != PROTOCOL_VERSION:
            raise ProtocolValidationError(
                f"Unsupported protocol {protocol!r}; expected {PROTOCOL_VERSION!r}"
            )
        event_type = str(data.get("type", "")).strip()
        if not event_type:
            raise ProtocolValidationError("Missing envelope.type")
        event_id = str(data.get("id", "")).strip() or new_event_id()
        payload = data.get("payload", {})
        if payload is None:
            payload = {}
        if not isinstance(payload, dict):
            raise ProtocolValidationError("envelope.payload must be an object")
        sequence = data.get("sequence")
        if sequence is not None and not isinstance(sequence, int):
            raise ProtocolValidationError("envelope.sequence must be an integer")
        return cls(
            protocol=protocol,
            id=event_id,
            type=event_type,
            timestamp=str(data.get("timestamp") or utc_now_iso()),
            session_id=_optional_text(data.get("session_id")),
            user_id=_optional_text(data.get("user_id")),
            device_id=_optional_text(data.get("device_id")),
            correlation_id=_optional_text(data.get("correlation_id")),
            requires_ack=bool(data.get("requires_ack", False)),
            sequence=sequence,
            payload=payload,
        )

    @classmethod
    def create(cls, event_type: str, **kwargs: Any) -> "Envelope":
        return cls(type=event_type, **kwargs)

    def to_dict(self) -> dict[str, Any]:
        result: dict[str, Any] = {
            "protocol": self.protocol,
            "id": self.id,
            "type": self.type,
            "timestamp": self.timestamp,
            "requires_ack": self.requires_ack,
            "payload": self.payload,
        }
        for key in (
            "session_id",
            "user_id",
            "device_id",
            "correlation_id",
            "sequence",
        ):
            value = getattr(self, key)
            if value is not None:
                result[key] = value
        return result


def _optional_text(value: Any) -> str | None:
    if value is None:
        return None
    text = str(value).strip()
    return text or None
