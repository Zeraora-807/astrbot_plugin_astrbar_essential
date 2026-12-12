import asyncio
import json
import logging
import sqlite3
import sys
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from astrbot_plugin_astrbar_essential.protocol.envelope import Envelope
from astrbot_plugin_astrbar_essential.transport.connection import AstrBarConnection

with patch.dict(sys.modules, {"astrbot.api": SimpleNamespace(logger=logging.getLogger("test"))}):
    from astrbot_plugin_astrbar_essential.transport.gateway import AstrBarGateway


class ReplayTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.gateway = AstrBarGateway(
            None, host="localhost", port=0, token="", data_dir=Path(tmp.name),
            heartbeat_interval=10, max_attachment_bytes=1000, attachment_ttl_hours=1,
            delivery_ttl_hours=1,
        )
        self.store = self.gateway.storage
        await self.store.initialize()
        self.manager = self.gateway.connections
        self.frames = []
        self.ws = SimpleNamespace(closed=False, send_json=AsyncMock(side_effect=self.frames.append))
        self.conn = AstrBarConnection(self.ws, "pc", "user", "pc", "1", set(), {"main"})

    def seed(self, count):
        with sqlite3.connect(self.store.database_path) as db:
            for i in range(count):
                event = Envelope.create("message.send", id=f"evt_{i:04}", session_id="main")
                db.execute(
                    """INSERT INTO deliveries VALUES (?, ?, 'main', ?, 'pending', 0,
                       NULL, '2026-01-01', '2026-01-01')""",
                    (event.id, "pc" if i % 2 else "", json.dumps(event.to_dict())),
                )

    async def test_tied_pages_skip_acked_rows_and_exclude_late_writes(self):
        self.seed(450)
        async def receive(frame):
            self.frames.append(frame)
            if len(self.frames) == 1:
                await self.manager.acknowledge("evt_0210", "pc")
                await self.manager.acknowledge("evt_0210", "pc")
                await self.manager.send_to_session(
                    "main", Envelope.create("message.send", id="late", requires_ack=True)
                )
        self.ws.send_json.side_effect = receive
        self.assertEqual(await self.manager.replay_pending(self.conn), 449)
        self.assertEqual([f["id"] for f in self.frames],
                         [f"evt_{i:04}" for i in range(450) if i != 210])
        self.assertTrue(all(f["payload"]["delivery"]["replayed"] for f in self.frames))

    async def test_restart_retries_only_unconfirmed_visible_rows(self):
        self.seed(201)
        with sqlite3.connect(self.store.database_path) as db:
            db.execute("UPDATE deliveries SET expires_at='2000' WHERE event_id='evt_0000'")
            db.execute("UPDATE deliveries SET session_id='other' WHERE event_id='evt_0001'")
            db.execute("UPDATE deliveries SET device_id='other' WHERE event_id='evt_0002'")
        self.assertEqual(await self.manager.replay_pending(self.conn), 198)
        await self.manager.acknowledge("evt_0004", "pc")
        self.manager.storage = type(self.store)(self.store.database_path)
        self.frames.clear()
        self.assertEqual(await self.manager.replay_pending(self.conn), 197)
        self.assertNotIn("evt_0004", {f["id"] for f in self.frames})

    async def test_bind_schedules_only_new_sessions_and_replay_can_stop(self):
        self.seed(200)
        self.conn.sessions.clear()
        bind = Envelope.create("session.bind", session_id="main").to_dict()
        for _ in range(2):
            await self.gateway._handle_client_event(self.conn, bind)
        self.assertEqual(self.conn.replay_queue.qsize(), 1)
        first = asyncio.Event()
        def stop(frame):
            self.ws.closed = True
            first.set()
        self.ws.send_json.side_effect = stop
        worker = asyncio.create_task(self.gateway._replay(self.conn))
        try:
            await asyncio.wait_for(first.wait(), 3)
        finally:
            worker.cancel()
            await asyncio.gather(worker, return_exceptions=True)
        self.ws.send_json.assert_awaited_once()

    async def test_page_boundaries(self):
        self.seed(201)
        for count in (201, 200, 199):
            self.frames.clear()
            self.assertEqual(await self.manager.replay_pending(self.conn), count)
            self.assertEqual(len({f["id"] for f in self.frames}), count)
            await self.manager.acknowledge(self.frames[-1]["id"], "pc")
