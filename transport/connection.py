from __future__ import annotations

import asyncio
from dataclasses import dataclass, field
import time
from typing import Any

from aiohttp import web

from ..protocol.envelope import Envelope


@dataclass(slots=True)
class AstrBarConnection:
    websocket: web.WebSocketResponse
    device_id: str
    user_id: str
    device_name: str
    client_version: str
    capabilities: set[str]
    sessions: set[str] = field(default_factory=set)
    presence: dict[str, Any] = field(default_factory=dict)
    connected_at: float = field(default_factory=time.monotonic)
    last_seen: float = field(default_factory=time.monotonic)
    replay_queue: asyncio.Queue[tuple[set[str], int]] = field(default_factory=asyncio.Queue)
    _sequence: int = 0
    _send_lock: asyncio.Lock = field(default_factory=asyncio.Lock)

    async def send(self, envelope: Envelope) -> None:
        async with self._send_lock:
            self._sequence += 1
            envelope.sequence = self._sequence
            envelope.device_id = envelope.device_id or self.device_id
            await self.websocket.send_json(envelope.to_dict())

    def touch(self) -> None:
        self.last_seen = time.monotonic()

    async def close(self, *, code: int = 1000, message: bytes = b"") -> None:
        if not self.websocket.closed:
            await self.websocket.close(code=code, message=message)
