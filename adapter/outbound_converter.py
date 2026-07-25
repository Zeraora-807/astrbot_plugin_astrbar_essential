from __future__ import annotations

from typing import Any

from astrbot.api import logger
from astrbot.api.event import MessageChain
from astrbot.api.message_components import (
    At,
    AtAll,
    File,
    Image,
    Plain,
    Record,
    Reply,
    Video,
)

from ..transport.attachment_store import AttachmentStore


class OutboundConverter:
    def __init__(self, attachment_store: AttachmentStore):
        self.attachment_store = attachment_store

    async def convert(self, message_chain: MessageChain) -> list[dict[str, Any]]:
        parts: list[dict[str, Any]] = []
        for component in message_chain.chain or []:
            try:
                part = await self._convert_component(component)
            except Exception as exc:
                logger.exception("Failed to convert AstrBar outbound component: %s", exc)
                part = {
                    "type": "text",
                    "text": f"[消息组件发送失败: {type(component).__name__}]",
                }
            if part is None:
                continue
            if isinstance(part, list):
                parts.extend(part)
            else:
                parts.append(part)
        return parts

    async def _convert_component(self, component: Any) -> dict[str, Any] | list[dict[str, Any]] | None:
        if isinstance(component, Plain):
            return {"type": "text", "text": component.text}
        if isinstance(component, Image):
            path = await component.convert_to_file_path()
            metadata = await self.attachment_store.publish_local_file(
                path,
                display_name="image" + _suffix(path),
                part_type="image",
            )
            return {"type": "image", **metadata}
        if isinstance(component, Record):
            path = await component.convert_to_file_path()
            metadata = await self.attachment_store.publish_local_file(
                path,
                display_name=(component.text or "audio") + _suffix(path),
                part_type="audio",
            )
            return {"type": "audio", **metadata}
        if isinstance(component, Video):
            path = await component.convert_to_file_path()
            metadata = await self.attachment_store.publish_local_file(
                path,
                display_name="video" + _suffix(path),
                part_type="video",
            )
            return {"type": "video", **metadata}
        if isinstance(component, File):
            path = await component.get_file()
            if not path:
                return {
                    "type": "text",
                    "text": f"[文件不可用: {component.name or 'file'}]",
                }
            metadata = await self.attachment_store.publish_local_file(
                path,
                display_name=component.name or None,
                part_type="file",
            )
            return {"type": "file", **metadata}
        if isinstance(component, Reply):
            return {
                "type": "reply",
                "message_id": str(component.id),
                "text": component.message_str or "",
                "sender_id": str(component.sender_id or ""),
                "sender_name": component.sender_nickname or "",
            }
        if isinstance(component, AtAll):
            return {"type": "mention_all"}
        if isinstance(component, At):
            return {
                "type": "mention",
                "user_id": str(component.qq),
                "name": component.name or "",
            }
        component_type = getattr(component, "type", type(component).__name__)
        return {"type": "text", "text": f"[暂不支持的消息组件: {component_type}]"}


def _suffix(path: str) -> str:
    from pathlib import Path
    return Path(path).suffix


def merge_stream_parts(
    accumulated: list[dict[str, Any]],
    incoming: list[dict[str, Any]],
) -> None:
    for part in incoming:
        if (
            part.get("type") == "text"
            and accumulated
            and accumulated[-1].get("type") == "text"
        ):
            accumulated[-1]["text"] = (
                str(accumulated[-1].get("text", ""))
                + str(part.get("text", ""))
            )
        else:
            accumulated.append(dict(part))
