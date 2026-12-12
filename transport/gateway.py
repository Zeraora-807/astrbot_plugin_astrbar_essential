from __future__ import annotations

import asyncio
import hmac
from pathlib import Path
from typing import Any, TYPE_CHECKING

from aiohttp import WSMsgType, web

from astrbot.api import logger

from ..protocol.constants import PROTOCOL_VERSION, SERVER_CAPABILITIES
from ..protocol.envelope import Envelope, ProtocolValidationError
from ..protocol.errors import error_envelope
from .attachment_store import AttachmentStore
from .connection import AstrBarConnection
from .connection_manager import ConnectionManager
from .storage import AstrBarStorage

if TYPE_CHECKING:
    from ..adapter.platform_adapter import AstrBarPlatformAdapter


class AstrBarGateway:
    def __init__(
        self,
        adapter: "AstrBarPlatformAdapter",
        *,
        host: str,
        port: int,
        token: str,
        data_dir: Path,
        heartbeat_interval: int,
        max_attachment_bytes: int,
        attachment_ttl_hours: int,
        delivery_ttl_hours: int,
    ):
        self.adapter = adapter
        self.host = host
        self.port = port
        self.token = token
        self.heartbeat_interval = heartbeat_interval
        self.storage = AstrBarStorage(data_dir / "astrbar.db")
        self.attachment_store = AttachmentStore(
            data_dir / "attachments",
            self.storage,
            max_bytes=max_attachment_bytes,
            ttl_hours=attachment_ttl_hours,
        )
        self.connections = ConnectionManager(
            self.storage,
            delivery_ttl_hours=delivery_ttl_hours,
        )
        self._runner: web.AppRunner | None = None
        self._site: web.TCPSite | None = None
        self._heartbeat_task: asyncio.Task | None = None

    async def start(self) -> None:
        await self.storage.initialize()
        app = web.Application(client_max_size=self.attachment_store.max_bytes)
        app.add_routes(
            [
                web.get("/astrbar/v1/ws", self.websocket_handler),
                web.get("/astrbar/v1/health", self.health_handler),
                web.get("/astrbar/v1/state", self.state_handler),
                web.post("/astrbar/v1/attachments", self.upload_handler),
                web.get(
                    "/astrbar/v1/attachments/{attachment_id}",
                    self.download_handler,
                ),
            ]
        )
        self._runner = web.AppRunner(app, access_log=None)
        await self._runner.setup()
        self._site = web.TCPSite(self._runner, self.host, self.port)
        await self._site.start()
        self._heartbeat_task = asyncio.create_task(
            self._heartbeat_loop(),
            name="astrbar-heartbeat",
        )
        logger.info(
            "AstrBar Protocol gateway listening on %s:%s (ws=/astrbar/v1/ws)",
            self.host,
            self.port,
        )

    async def stop(self) -> None:
        if self._heartbeat_task:
            self._heartbeat_task.cancel()
            await asyncio.gather(self._heartbeat_task, return_exceptions=True)
        await self.connections.close_all()
        if self._runner:
            await self._runner.cleanup()

    async def websocket_handler(self, request: web.Request) -> web.StreamResponse:
        self._require_auth(request)
        websocket = web.WebSocketResponse(
            heartbeat=None,
            max_msg_size=2 * 1024 * 1024,
        )
        await websocket.prepare(request)
        connection: AstrBarConnection | None = None
        replay: asyncio.Task | None = None
        try:
            first = await asyncio.wait_for(websocket.receive(), timeout=10)
            if first.type != WSMsgType.TEXT:
                raise ProtocolValidationError("client.hello must be the first text frame")
            hello = Envelope.from_dict(first.json())
            if hello.type != "client.hello":
                raise ProtocolValidationError("client.hello must be the first event")
            connection = self._connection_from_hello(websocket, hello)
            await self.connections.register(connection)
            await self._queue_replay(connection, set(connection.sessions))
            await connection.send(
                Envelope.create(
                    "server.welcome",
                    correlation_id=hello.id,
                    device_id=connection.device_id,
                    user_id=connection.user_id,
                    payload={
                        "selected_protocol": PROTOCOL_VERSION,
                        "adapter_id": self.adapter.meta().id,
                        "server_version": "1.0.0",
                        "heartbeat_interval": self.heartbeat_interval,
                        "capabilities": SERVER_CAPABILITIES,
                    },
                )
            )
            # Keep reading ACKs and heartbeats while draining a large backlog.
            replay = asyncio.create_task(self._replay(connection))
            async for message in websocket:
                if message.type == WSMsgType.TEXT:
                    connection.touch()
                    await self._handle_client_event(connection, message.json())
                elif message.type in {WSMsgType.CLOSE, WSMsgType.CLOSED, WSMsgType.ERROR}:
                    break
        except asyncio.TimeoutError:
            await websocket.close(code=4000, message=b"hello timeout")
        except (ProtocolValidationError, ValueError) as exc:
            try:
                await websocket.send_json(
                    error_envelope("PROTOCOL_ERROR", str(exc)).to_dict()
                )
            finally:
                await websocket.close(code=4000, message=b"protocol error")
        except Exception as exc:
            logger.exception("AstrBar WebSocket connection failed: %s", exc)
            await websocket.close(code=1011, message=b"server error")
        finally:
            if replay is not None:
                replay.cancel()
                await asyncio.gather(replay, return_exceptions=True)
            if connection:
                await self.connections.unregister(connection)
        return websocket

    async def _queue_replay(self, connection: AstrBarConnection, sessions: set[str]) -> None:
        if sessions:
            through = await self.storage.delivery_high_water()
            connection.replay_queue.put_nowait((sessions, through))

    async def _replay(self, connection: AstrBarConnection) -> None:
        try:
            while True:
                sessions, through = await connection.replay_queue.get()
                await self.connections.replay_pending(connection, sessions, through=through)
        except Exception:
            logger.exception("AstrBar offline replay failed")
            await connection.close(code=1011, message=b"offline replay failed")

    async def _handle_client_event(
        self,
        connection: AstrBarConnection,
        raw: dict[str, Any],
    ) -> None:
        try:
            envelope = Envelope.from_dict(raw)
            if envelope.device_id and envelope.device_id != connection.device_id:
                raise ProtocolValidationError("device_id does not match connection")
            envelope.device_id = connection.device_id
            envelope.user_id = envelope.user_id or connection.user_id
            if envelope.requires_ack:
                await connection.send(
                    Envelope.create(
                        "ack",
                        correlation_id=envelope.id,
                        device_id=connection.device_id,
                    )
                )
            match envelope.type:
                case "ping":
                    await connection.send(
                        Envelope.create(
                            "pong",
                            correlation_id=envelope.id,
                            payload={"server_time": Envelope.create("noop").timestamp},
                        )
                    )
                case "pong":
                    connection.touch()
                case "ack":
                    target_id = envelope.correlation_id or str(
                        envelope.payload.get("event_id", "")
                    )
                    if target_id:
                        await self.connections.acknowledge(
                            target_id,
                            connection.device_id,
                        )
                case "client.presence":
                    await self.connections.update_presence(
                        connection,
                        envelope.payload,
                    )
                case "session.bind":
                    session_id = envelope.session_id or str(
                        envelope.payload.get("session_id", "")
                    )
                    if not session_id:
                        raise ProtocolValidationError("session.bind requires session_id")
                    if session_id not in connection.sessions:
                        self.connections.bind_session(connection, session_id)
                        await self._queue_replay(connection, {session_id})
                case "message.send":
                    if not envelope.session_id:
                        raise ProtocolValidationError("message.send requires session_id")
                    if envelope.session_id not in connection.sessions:
                        self.connections.bind_session(connection, envelope.session_id)
                        await self._queue_replay(connection, {envelope.session_id})
                    await connection.send(
                        Envelope.create(
                            "message.accepted",
                            correlation_id=envelope.id,
                            session_id=envelope.session_id,
                            payload={"status": "queued"},
                        )
                    )
                    await self.adapter.accept_inbound(envelope, connection)
                case "message.cancel":
                    await connection.send(
                        error_envelope(
                            "CANCEL_NOT_AVAILABLE",
                            "AstrBot 当前事件生命周期没有向平台适配器暴露稳定的按请求取消接口。",
                            correlation_id=envelope.id,
                            retryable=False,
                        )
                    )
                case _:
                    raise ProtocolValidationError(
                        f"Unsupported client event type: {envelope.type}"
                    )
        except (ProtocolValidationError, ValueError) as exc:
            await connection.send(
                error_envelope(
                    "PROTOCOL_ERROR",
                    str(exc),
                    correlation_id=str(raw.get("id", "")) or None,
                )
            )

    async def health_handler(self, request: web.Request) -> web.Response:
        snapshot = await self.connections.snapshot()
        return web.json_response(
            {
                "status": "ok",
                "protocol": PROTOCOL_VERSION,
                "adapter_id": self.adapter.meta().id,
                "online_devices": snapshot["online_count"],
            }
        )

    async def state_handler(self, request: web.Request) -> web.Response:
        self._require_auth(request)
        return web.json_response(
            {
                "connections": await self.connections.snapshot(),
                "storage": await self.storage.state_snapshot(),
            }
        )

    async def upload_handler(self, request: web.Request) -> web.Response:
        self._require_auth(request)
        metadata = await self.attachment_store.save_multipart_upload(request)
        return web.json_response({"status": "ok", "attachment": metadata})

    async def download_handler(self, request: web.Request) -> web.StreamResponse:
        self._require_auth(request)
        attachment_id = request.match_info["attachment_id"]
        metadata = await self.attachment_store.resolve(attachment_id)
        if not metadata:
            raise web.HTTPNotFound(text="attachment not found or expired")
        return web.FileResponse(
            metadata["path"],
            headers={
                "Content-Type": metadata["mime_type"],
                "Content-Disposition": f'attachment; filename="{metadata["filename"]}"',
            },
        )

    def _connection_from_hello(
        self,
        websocket: web.WebSocketResponse,
        hello: Envelope,
    ) -> AstrBarConnection:
        payload = hello.payload
        device_id = str(payload.get("device_id") or hello.device_id or "").strip()
        user_id = str(payload.get("user_id") or hello.user_id or "").strip()
        if not device_id or not user_id:
            raise ProtocolValidationError("client.hello requires device_id and user_id")
        capabilities = payload.get("capabilities") or []
        sessions = payload.get("sessions") or []
        if not isinstance(capabilities, list) or not isinstance(sessions, list):
            raise ProtocolValidationError("capabilities and sessions must be arrays")
        return AstrBarConnection(
            websocket=websocket,
            device_id=device_id,
            user_id=user_id,
            device_name=str(payload.get("device_name") or device_id),
            client_version=str(payload.get("client_version") or "unknown"),
            capabilities={str(item) for item in capabilities},
            sessions={str(item) for item in sessions if str(item).strip()},
            presence=dict(payload.get("presence") or {}),
        )

    async def _heartbeat_loop(self) -> None:
        while True:
            await asyncio.sleep(self.heartbeat_interval)
            snapshot = await self.connections.snapshot()
            for device in snapshot["online"]:
                await self.connections.send_to_device(
                    device["device_id"],
                    Envelope.create("ping", payload={"source": "server"}),
                    persist=False,
                )
            await self.connections.close_stale(self.heartbeat_interval * 3)

    def _require_auth(self, request: web.Request) -> None:
        if not self.token:
            return
        header = request.headers.get("Authorization", "")
        supplied = header.removeprefix("Bearer ").strip()
        if not supplied:
            supplied = request.query.get("token", "")
        if not hmac.compare_digest(supplied, self.token):
            raise web.HTTPUnauthorized(text="invalid AstrBar token")
