from __future__ import annotations

import asyncio
from pathlib import Path
from typing import cast

from astrbot.api import logger
from astrbot.api.event import MessageChain
from astrbot.api.platform import (
    AstrBotMessage,
    Platform,
    PlatformMetadata,
    register_platform_adapter,
)
from astrbot.core.platform.astr_message_event import MessageSesion
from astrbot.core.utils.astrbot_path import get_astrbot_data_path

from ..protocol.envelope import Envelope
from ..transport.connection import AstrBarConnection
from ..transport.gateway import AstrBarGateway
from .inbound_converter import InboundConverter
from .outbound_converter import OutboundConverter
from .platform_event import AstrBarPlatformEvent


ASTRBAR_CONFIG_METADATA = {
    "host": {
        "description": "监听地址",
        "type": "string",
        "hint": "Docker 中建议使用 0.0.0.0，并且不要直接暴露公网端口。",
    },
    "port": {
        "description": "AstrBar Protocol 端口",
        "type": "int",
        "hint": "客户端通过 SSH 隧道转发此端口，默认 6190。",
    },
    "token": {
        "description": "连接令牌",
        "type": "string",
        "hint": "客户端和附件接口共同使用。请设置高强度随机值。",
    },
    "heartbeat_interval": {
        "description": "心跳间隔（秒）",
        "type": "int",
        "hint": "连续三个心跳周期无活动时断开连接。",
    },
    "max_attachment_mb": {
        "description": "单附件大小上限（MB）",
        "type": "int",
    },
    "attachment_ttl_hours": {
        "description": "附件保留时间（小时）",
        "type": "int",
    },
    "delivery_ttl_hours": {
        "description": "离线消息保留时间（小时）",
        "type": "int",
    },
}


@register_platform_adapter(
    "astrbar",
    "AstrBar Windows 桌面客户端平台适配器",
    default_config_tmpl={
        "host": "0.0.0.0",
        "port": 6190,
        "token": "change-this-token",
        "heartbeat_interval": 20,
        "max_attachment_mb": 128,
        "attachment_ttl_hours": 24,
        "delivery_ttl_hours": 72,
    },
    adapter_display_name="AstrBar",
    support_streaming_message=True,
    config_metadata=ASTRBAR_CONFIG_METADATA,
)
class AstrBarPlatformAdapter(Platform):
    """Transparent AstrBot platform adapter for AstrBar Protocol v1."""

    def __init__(
        self,
        platform_config: dict,
        platform_settings: dict,
        event_queue: asyncio.Queue,
    ) -> None:
        super().__init__(platform_config, event_queue)
        self.settings = platform_settings
        self.shutdown_event = asyncio.Event()
        token = str(platform_config.get("token", "")).strip()
        if not token or token == "change-this-token":
            raise ValueError("AstrBar 适配器必须配置非默认 token。")
        data_dir = Path(get_astrbot_data_path()) / "astrbar_essential" / self.meta().id
        self.gateway = AstrBarGateway(
            self,
            host=str(platform_config.get("host", "0.0.0.0")),
            port=int(platform_config.get("port", 6190)),
            token=token,
            data_dir=data_dir,
            heartbeat_interval=max(5, int(platform_config.get("heartbeat_interval", 20))),
            max_attachment_bytes=max(
                1,
                int(platform_config.get("max_attachment_mb", 128)),
            )
            * 1024
            * 1024,
            attachment_ttl_hours=max(
                1,
                int(platform_config.get("attachment_ttl_hours", 24)),
            ),
            delivery_ttl_hours=max(
                1,
                int(platform_config.get("delivery_ttl_hours", 72)),
            ),
        )
        self.attachment_store = self.gateway.attachment_store
        self.inbound_converter = InboundConverter(
            self.attachment_store,
            bot_id=self.meta().id,
        )
        self.outbound_converter = OutboundConverter(self.attachment_store)

    def meta(self) -> PlatformMetadata:
        return PlatformMetadata(
            name="astrbar",
            description="AstrBar Windows 桌面客户端平台适配器",
            id=cast(str, self.config.get("id", "astrbar")),
            adapter_display_name="AstrBar",
            support_streaming_message=True,
            support_proactive_message=True,
        )

    async def run(self) -> None:
        await self.gateway.start()
        await self.shutdown_event.wait()

    async def terminate(self) -> None:
        self.shutdown_event.set()
        await self.gateway.stop()

    def get_client(self) -> object:
        return self.gateway

    async def accept_inbound(
        self,
        envelope: Envelope,
        connection: AstrBarConnection,
    ) -> None:
        message = await self.inbound_converter.convert(
            envelope,
            fallback_user_id=connection.user_id,
            fallback_user_name=connection.device_name,
        )
        event = AstrBarPlatformEvent(
            message_str=message.message_str,
            message_obj=message,
            platform_meta=self.meta(),
            session_id=message.session_id,
            adapter=self,
            request_id=envelope.id,
            source_device_id=connection.device_id,
        )
        self.commit_event(event)

    async def send_response(
        self,
        *,
        session_id: str,
        device_id: str,
        request_id: str,
        event_type: str,
        parts: list[dict],
        requires_ack: bool,
        elapsed_ms: int | None = None,
    ) -> None:
        payload = {
            "origin": "response",
            "reply_to": request_id,
            "parts": parts,
            "delivery": {
                "notify": "auto",
                "priority": "normal",
            },
            "trace": {
                "elapsed_ms": elapsed_ms,
            },
        }
        envelope = Envelope.create(
            event_type,
            session_id=session_id,
            device_id=device_id,
            correlation_id=request_id,
            requires_ack=requires_ack,
            payload=payload,
        )
        await self.gateway.connections.send_to_device(device_id, envelope)

    async def send_by_session(
        self,
        session: MessageSesion,
        message_chain: MessageChain,
    ) -> None:
        parts = await self.outbound_converter.convert(message_chain)
        envelope = Envelope.create(
            "message.complete",
            session_id=session.session_id,
            requires_ack=True,
            payload={
                "origin": "proactive",
                "reply_to": None,
                "parts": parts,
                "delivery": {
                    "notify": "auto",
                    "priority": "normal",
                },
                "trace": {
                    "source": "astrbot.send_by_session",
                },
            },
        )
        sent = await self.gateway.connections.send_to_session(
            session.session_id,
            envelope,
            persist_if_offline=True,
        )
        logger.debug(
            "AstrBar proactive message routed: session=%s online_targets=%s",
            session.session_id,
            sent,
        )
        await super().send_by_session(session, message_chain)

    def create_event(self, message: AstrBotMessage) -> AstrBarPlatformEvent:
        raw = message.raw_message if isinstance(message.raw_message, dict) else {}
        request_id = str(raw.get("id") or message.message_id)
        device_id = str(raw.get("device_id") or "")
        return AstrBarPlatformEvent(
            message_str=message.message_str,
            message_obj=message,
            platform_meta=self.meta(),
            session_id=message.session_id,
            adapter=self,
            request_id=request_id,
            source_device_id=device_id,
        )

    def get_stats(self) -> dict:
        stats = super().get_stats()
        stats["gateway"] = {
            "host": self.gateway.host,
            "port": self.gateway.port,
            "protocol": "astrbar/1.0",
        }
        return stats
