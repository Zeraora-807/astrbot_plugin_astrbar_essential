from __future__ import annotations

import asyncio
from datetime import UTC, datetime
import json
from pathlib import Path
import sqlite3
from typing import Any


def _now_iso() -> str:
    return datetime.now(UTC).isoformat()


class AstrBarStorage:
    """Small SQLite persistence layer for devices, deliveries and attachments."""

    def __init__(self, database_path: Path):
        self.database_path = database_path
        self.database_path.parent.mkdir(parents=True, exist_ok=True)
        self._lock = asyncio.Lock()

    async def initialize(self) -> None:
        async with self._lock:
            await asyncio.to_thread(self._initialize_sync)

    def _connect(self) -> sqlite3.Connection:
        connection = sqlite3.connect(self.database_path)
        connection.row_factory = sqlite3.Row
        return connection

    def _initialize_sync(self) -> None:
        with self._connect() as db:
            db.executescript(
                """
                PRAGMA journal_mode=WAL;
                CREATE TABLE IF NOT EXISTS devices (
                    device_id TEXT PRIMARY KEY,
                    user_id TEXT NOT NULL,
                    device_name TEXT NOT NULL,
                    client_version TEXT NOT NULL,
                    protocol_version TEXT NOT NULL,
                    capabilities_json TEXT NOT NULL,
                    presence_json TEXT NOT NULL,
                    connected INTEGER NOT NULL DEFAULT 0,
                    last_seen TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS deliveries (
                    event_id TEXT NOT NULL,
                    device_id TEXT NOT NULL DEFAULT '',
                    session_id TEXT NOT NULL,
                    envelope_json TEXT NOT NULL,
                    status TEXT NOT NULL,
                    attempts INTEGER NOT NULL DEFAULT 0,
                    expires_at TEXT,
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL,
                    PRIMARY KEY (event_id, device_id)
                );
                CREATE TABLE IF NOT EXISTS attachments (
                    attachment_id TEXT PRIMARY KEY,
                    path TEXT NOT NULL,
                    filename TEXT NOT NULL,
                    mime_type TEXT NOT NULL,
                    part_type TEXT NOT NULL,
                    size INTEGER NOT NULL,
                    expires_at TEXT,
                    created_at TEXT NOT NULL
                );
                CREATE INDEX IF NOT EXISTS idx_deliveries_session_status
                    ON deliveries(session_id, status);
                CREATE INDEX IF NOT EXISTS idx_deliveries_replay
                    ON deliveries(created_at, event_id, device_id) WHERE status='pending';
                """
            )

    async def upsert_device(
        self,
        *,
        device_id: str,
        user_id: str,
        device_name: str,
        client_version: str,
        protocol_version: str,
        capabilities: list[str],
        presence: dict[str, Any],
        connected: bool,
    ) -> None:
        async with self._lock:
            await asyncio.to_thread(
                self._upsert_device_sync,
                device_id,
                user_id,
                device_name,
                client_version,
                protocol_version,
                capabilities,
                presence,
                connected,
            )

    def _upsert_device_sync(
        self,
        device_id: str,
        user_id: str,
        device_name: str,
        client_version: str,
        protocol_version: str,
        capabilities: list[str],
        presence: dict[str, Any],
        connected: bool,
    ) -> None:
        with self._connect() as db:
            db.execute(
                """
                INSERT INTO devices(
                    device_id, user_id, device_name, client_version,
                    protocol_version, capabilities_json, presence_json,
                    connected, last_seen
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(device_id) DO UPDATE SET
                    user_id=excluded.user_id,
                    device_name=excluded.device_name,
                    client_version=excluded.client_version,
                    protocol_version=excluded.protocol_version,
                    capabilities_json=excluded.capabilities_json,
                    presence_json=excluded.presence_json,
                    connected=excluded.connected,
                    last_seen=excluded.last_seen
                """,
                (
                    device_id,
                    user_id,
                    device_name,
                    client_version,
                    protocol_version,
                    json.dumps(capabilities, ensure_ascii=False),
                    json.dumps(presence, ensure_ascii=False),
                    int(connected),
                    _now_iso(),
                ),
            )

    async def set_device_connected(self, device_id: str, connected: bool) -> None:
        async with self._lock:
            await asyncio.to_thread(self._set_device_connected_sync, device_id, connected)

    def _set_device_connected_sync(self, device_id: str, connected: bool) -> None:
        with self._connect() as db:
            db.execute(
                "UPDATE devices SET connected=?, last_seen=? WHERE device_id=?",
                (int(connected), _now_iso(), device_id),
            )

    async def queue_delivery(
        self,
        *,
        event_id: str,
        device_id: str,
        session_id: str,
        envelope: dict[str, Any],
        expires_at: str | None,
    ) -> None:
        async with self._lock:
            await asyncio.to_thread(
                self._queue_delivery_sync,
                event_id,
                device_id,
                session_id,
                envelope,
                expires_at,
            )

    def _queue_delivery_sync(
        self,
        event_id: str,
        device_id: str,
        session_id: str,
        envelope: dict[str, Any],
        expires_at: str | None,
    ) -> None:
        now = _now_iso()
        with self._connect() as db:
            db.execute(
                """
                INSERT OR REPLACE INTO deliveries(
                    event_id, device_id, session_id, envelope_json,
                    status, attempts, expires_at, created_at, updated_at
                ) VALUES (?, ?, ?, ?, 'pending', 0, ?, ?, ?)
                """,
                (
                    event_id,
                    device_id,
                    session_id,
                    json.dumps(envelope, ensure_ascii=False),
                    expires_at,
                    now,
                    now,
                ),
            )

    async def increment_delivery_attempt(self, event_id: str, device_id: str) -> None:
        async with self._lock:
            await asyncio.to_thread(
                self._increment_delivery_attempt_sync,
                event_id,
                device_id,
            )

    def _increment_delivery_attempt_sync(self, event_id: str, device_id: str) -> None:
        with self._connect() as db:
            db.execute(
                """
                UPDATE deliveries
                SET attempts=attempts+1, updated_at=?
                WHERE event_id=? AND device_id=?
                """,
                (_now_iso(), event_id, device_id),
            )

    async def ack_delivery(self, event_id: str, device_id: str) -> None:
        async with self._lock:
            await asyncio.to_thread(self._ack_delivery_sync, event_id, device_id)

    def _ack_delivery_sync(self, event_id: str, device_id: str) -> None:
        with self._connect() as db:
            db.execute(
                """
                UPDATE deliveries SET status='acked', updated_at=?
                WHERE event_id=? AND device_id IN (?, '')
                """,
                (_now_iso(), event_id, device_id),
            )

    async def delivery_high_water(self) -> int:
        """Bound a reconnect pass even if senders keep adding new messages."""
        async with self._lock:
            return await asyncio.to_thread(self._delivery_high_water_sync)

    def _delivery_high_water_sync(self) -> int:
        with self._connect() as db:
            return db.execute("SELECT COALESCE(MAX(rowid), 0) FROM deliveries").fetchone()[0]

    async def pending_deliveries(
        self,
        *,
        device_id: str,
        sessions: set[str],
        limit: int = 200,
        after: tuple[str, str, str] | None = None,
        through: int | None = None,
    ) -> list[dict[str, Any]]:
        if not sessions:
            return []
        async with self._lock:
            return await asyncio.to_thread(
                self._pending_deliveries_sync,
                device_id,
                sorted(sessions),
                limit,
                after,
                through,
            )

    def _pending_deliveries_sync(
        self,
        device_id: str,
        sessions: list[str],
        limit: int,
        after: tuple[str, str, str] | None,
        through: int | None,
    ) -> list[dict[str, Any]]:
        placeholders = ",".join("?" for _ in sessions)
        now = _now_iso()
        query = f"""
            SELECT event_id, device_id, session_id, envelope_json, attempts, created_at
            FROM deliveries
            WHERE status='pending'
              AND device_id IN (?, '')
              AND session_id IN ({placeholders})
              AND (expires_at IS NULL OR expires_at > ?)
              AND rowid <= ?
              AND (created_at, event_id, device_id) > (?, ?, ?)
            ORDER BY created_at, event_id, device_id
            LIMIT ?
        """
        with self._connect() as db:
            rows = db.execute(
                query,
                [device_id, *sessions, now, through if through is not None else 2**63 - 1,
                 *(after or ("", "", "")), limit],
            ).fetchall()
        return [
            {
                "cursor": (row["created_at"], row["event_id"], row["device_id"]),
                "event_id": row["event_id"],
                "device_id": row["device_id"],
                "session_id": row["session_id"],
                "envelope": json.loads(row["envelope_json"]),
                "attempts": row["attempts"],
            }
            for row in rows
        ]

    async def add_attachment(self, metadata: dict[str, Any]) -> None:
        async with self._lock:
            await asyncio.to_thread(self._add_attachment_sync, metadata)

    def _add_attachment_sync(self, metadata: dict[str, Any]) -> None:
        with self._connect() as db:
            db.execute(
                """
                INSERT OR REPLACE INTO attachments(
                    attachment_id, path, filename, mime_type, part_type,
                    size, expires_at, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    metadata["attachment_id"],
                    metadata["path"],
                    metadata["filename"],
                    metadata["mime_type"],
                    metadata["part_type"],
                    metadata["size"],
                    metadata.get("expires_at"),
                    metadata.get("created_at", _now_iso()),
                ),
            )

    async def get_attachment(self, attachment_id: str) -> dict[str, Any] | None:
        async with self._lock:
            return await asyncio.to_thread(self._get_attachment_sync, attachment_id)

    def _get_attachment_sync(self, attachment_id: str) -> dict[str, Any] | None:
        with self._connect() as db:
            row = db.execute(
                "SELECT * FROM attachments WHERE attachment_id=?",
                (attachment_id,),
            ).fetchone()
        return dict(row) if row else None

    async def state_snapshot(self) -> dict[str, Any]:
        async with self._lock:
            return await asyncio.to_thread(self._state_snapshot_sync)

    def _state_snapshot_sync(self) -> dict[str, Any]:
        with self._connect() as db:
            devices = [dict(row) for row in db.execute(
                "SELECT device_id, user_id, device_name, client_version, connected, last_seen FROM devices ORDER BY last_seen DESC"
            ).fetchall()]
            pending = db.execute(
                "SELECT COUNT(*) AS count FROM deliveries WHERE status='pending'"
            ).fetchone()["count"]
            acked = db.execute(
                "SELECT COUNT(*) AS count FROM deliveries WHERE status='acked'"
            ).fetchone()["count"]
            attachments = db.execute(
                "SELECT COUNT(*) AS count FROM attachments"
            ).fetchone()["count"]
        return {
            "devices": devices,
            "deliveries": {"pending": pending, "acked": acked},
            "attachments": attachments,
        }
