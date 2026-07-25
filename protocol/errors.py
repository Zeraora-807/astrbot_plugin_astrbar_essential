from __future__ import annotations

from typing import Any

from .envelope import Envelope


def error_envelope(
    code: str,
    message: str,
    *,
    correlation_id: str | None = None,
    retryable: bool = False,
    details: dict[str, Any] | None = None,
) -> Envelope:
    payload: dict[str, Any] = {
        "code": code,
        "message": message,
        "retryable": retryable,
    }
    if details:
        payload["details"] = details
    return Envelope.create(
        "error",
        correlation_id=correlation_id,
        payload=payload,
    )
