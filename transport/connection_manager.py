from __future__ import annotations

import asyncio
from datetime import UTC, datetime, timedelta
from typing import Any

from astrbot.api import logger

from ..protocol.envelope import Envelope
from .connection import AstrBarConnection
from .storage import AstrBarStorage


class ConnectionManager:
    def __init__(
        self,
        storage: AstrBarStorage,
        *,
        delivery_ttl_hours: int,
    ):
        self.storage = storage
        self.delivery_ttl_hours = delivery_ttl_hours
        self._connections: dict[str, AstrBarConnection] = {}
        self._lock = asyncio.Lock()

    async def register(self, connection: AstrBarConnection) -> None:
        async with self._lock:
            old = self._connections.get(connection.device_id)
            self._connections[connection.device_id] = connection
        if old and old is not connection:
            await old.close(code=4001, message=b"replaced by a new connection")
        await self.storage.upsert_device(
            device_id=connection.device_id,
            user_id=connection.user_id,
            device_name=connection.device_name,
            client_version=connection.client_version,
            protocol_version="astrbar/1.0",
            capabilities=sorted(connection.capabilities),
            presence=connection.presence,
            connected=True,
        )

    async def unregister(self, connection: AstrBarConnection) -> None:
        async with self._lock:
            if self._connections.get(connection.device_id) is connection:
                self._connections.pop(connection.device_id, None)
        await self.storage.set_device_connected(connection.device_id, False)

    async def update_presence(
        self,
        connection: AstrBarConnection,
        presence: dict[str, Any],
    ) -> None:
        connection.presence = dict(presence)
        connection.touch()
        await self.storage.upsert_device(
            device_id=connection.device_id,
            user_id=connection.user_id,
            device_name=connection.device_name,
            client_version=connection.client_version,
            protocol_version="astrbar/1.0",
            capabilities=sorted(connection.capabilities),
            presence=connection.presence,
            connected=True,
        )

    def bind_session(self, connection: AstrBarConnection, session_id: str) -> None:
        if session_id:
            connection.sessions.add(session_id)

    async def send_to_device(
        self,
        device_id: str,
        envelope: Envelope,
        *,
        persist: bool = True,
    ) -> bool:
        async with self._lock:
            connection = self._connections.get(device_id)
        if persist and envelope.requires_ack and envelope.session_id:
            await self._persist_delivery(envelope, device_id=device_id)
        if not connection:
            return False
        try:
            await connection.send(envelope)
            if envelope.requires_ack:
                await self.storage.increment_delivery_attempt(envelope.id, device_id)
            return True
        except Exception as exc:
            logger.warning("AstrBar send_to_device failed: %s", exc)
            return False

    async def send_to_session(
        self,
        session_id: str,
        envelope: Envelope,
        *,
        persist_if_offline: bool = True,
    ) -> int:
        envelope.session_id = session_id
        async with self._lock:
            targets = [
                conn for conn in self._connections.values() if session_id in conn.sessions
            ]
        if not targets:
            if persist_if_offline and envelope.requires_ack:
                await self._persist_delivery(envelope, device_id="")
            return 0
        sent = 0
        for connection in targets:
            cloned = Envelope.from_dict(envelope.to_dict())
            if await self.send_to_device(connection.device_id, cloned):
                sent += 1
        return sent

    async def replay_pending(
        self, connection: AstrBarConnection, sessions: set[str] | None = None,
        *, through: int | None = None,
    ) -> int:
        targets = set(connection.sessions if sessions is None else sessions)
        if not targets:
            return 0
        if through is None:
            through = await self.storage.delivery_high_water()
        after = None
        sent = 0
        while not connection.websocket.closed:
            rows = await self.storage.pending_deliveries(
                device_id=connection.device_id, sessions=targets,
                through=through, after=after,
            )
            if not rows:
                break
            # Advance even if a malformed envelope cannot be delivered.
            after = rows[-1]["cursor"]
            for row in rows:
                if connection.websocket.closed:
                    return sent
                try:
                    envelope = Envelope.from_dict(row["envelope"])
                    envelope.payload = {
                        **envelope.payload,
                        "delivery": {
                            **dict(envelope.payload.get("delivery") or {}),
                            "replayed": True,
                        },
                    }
                    await connection.send(envelope)
                    await self.storage.increment_delivery_attempt(
                        envelope.id,
                        row["device_id"],
                    )
                    sent += 1
                except Exception as exc:
                    logger.warning("Failed to replay AstrBar event %s: %s", row["event_id"], exc)
        return sent

    async def acknowledge(self, event_id: str, device_id: str) -> None:
        await self.storage.ack_delivery(event_id, device_id)

    async def close_stale(self, stale_after_seconds: int) -> int:
        import time
        async with self._lock:
            stale = [
                connection
                for connection in self._connections.values()
                if time.monotonic() - connection.last_seen > stale_after_seconds
            ]
        for connection in stale:
            await connection.close(code=4002, message=b"heartbeat timeout")
        return len(stale)

    async def close_all(self) -> None:
        async with self._lock:
            connections = list(self._connections.values())
        for connection in connections:
            await connection.close(code=1001, message=b"server shutdown")

    async def snapshot(self) -> dict[str, Any]:
        async with self._lock:
            online = [
                {
                    "device_id": connection.device_id,
                    "user_id": connection.user_id,
                    "device_name": connection.device_name,
                    "client_version": connection.client_version,
                    "sessions": sorted(connection.sessions),
                    "capabilities": sorted(connection.capabilities),
                    "presence": connection.presence,
                }
                for connection in self._connections.values()
            ]
        return {"online": online, "online_count": len(online)}

    async def _persist_delivery(self, envelope: Envelope, *, device_id: str) -> None:
        expires_at = (
            datetime.now(UTC) + timedelta(hours=self.delivery_ttl_hours)
        ).isoformat()
        await self.storage.queue_delivery(
            event_id=envelope.id,
            device_id=device_id,
            session_id=envelope.session_id or "",
            envelope=envelope.to_dict(),
            expires_at=expires_at,
        )
