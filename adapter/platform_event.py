from __future__ import annotations

from collections.abc import AsyncGenerator
import time

from astrbot.api.event import AstrMessageEvent, MessageChain
from astrbot.api.platform import AstrBotMessage, PlatformMetadata

from ..protocol.envelope import Envelope
from .outbound_converter import OutboundConverter, merge_stream_parts


class AstrBarPlatformEvent(AstrMessageEvent):
    def __init__(
        self,
        *,
        message_str: str,
        message_obj: AstrBotMessage,
        platform_meta: PlatformMetadata,
        session_id: str,
        adapter,
        request_id: str,
        source_device_id: str,
    ):
        super().__init__(message_str, message_obj, platform_meta, session_id)
        self.adapter = adapter
        self.request_id = request_id
        self.source_device_id = source_device_id
        self.request_started_at = time.monotonic()
        self.converter = OutboundConverter(adapter.attachment_store)
        self.set_extra("astrbar.request_id", request_id)
        self.set_extra("astrbar.device_id", source_device_id)

    async def send(self, message: MessageChain) -> None:
        parts = await self.converter.convert(message)
        await self.adapter.send_response(
            session_id=self.session_id,
            device_id=self.source_device_id,
            request_id=self.request_id,
            event_type="message.complete",
            parts=parts,
            elapsed_ms=int((time.monotonic() - self.request_started_at) * 1000),
            requires_ack=True,
        )
        await super().send(message)

    async def send_streaming(
        self,
        generator: AsyncGenerator[MessageChain, None],
        use_fallback: bool = False,
    ) -> None:
        await super().send_streaming(generator, use_fallback)
        await self.adapter.send_response(
            session_id=self.session_id,
            device_id=self.source_device_id,
            request_id=self.request_id,
            event_type="message.start",
            parts=[],
            requires_ack=False,
        )
        accumulated: list[dict] = []
        async for chunk in generator:
            parts = await self.converter.convert(chunk)
            merge_stream_parts(accumulated, parts)
            await self.adapter.send_response(
                session_id=self.session_id,
                device_id=self.source_device_id,
                request_id=self.request_id,
                event_type="message.delta",
                parts=parts,
                requires_ack=False,
            )
        await self.adapter.send_response(
            session_id=self.session_id,
            device_id=self.source_device_id,
            request_id=self.request_id,
            event_type="message.complete",
            parts=accumulated,
            elapsed_ms=int((time.monotonic() - self.request_started_at) * 1000),
            requires_ack=True,
        )

    async def send_typing(self) -> None:
        await self.adapter.send_response(
            session_id=self.session_id,
            device_id=self.source_device_id,
            request_id=self.request_id,
            event_type="typing.start",
            parts=[],
            requires_ack=False,
        )

    async def stop_typing(self) -> None:
        await self.adapter.send_response(
            session_id=self.session_id,
            device_id=self.source_device_id,
            request_id=self.request_id,
            event_type="typing.stop",
            parts=[],
            requires_ack=False,
        )
