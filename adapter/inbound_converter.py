from __future__ import annotations

import time
from typing import Any

from astrbot.api.message_components import File, Image, Plain, Record, Reply, Video
from astrbot.api.platform import AstrBotMessage, MessageMember, MessageType

from ..protocol.envelope import Envelope, ProtocolValidationError
from ..transport.attachment_store import AttachmentStore


class InboundConverter:
    def __init__(self, attachment_store: AttachmentStore, *, bot_id: str):
        self.attachment_store = attachment_store
        self.bot_id = bot_id

    async def convert(
        self,
        envelope: Envelope,
        *,
        fallback_user_id: str,
        fallback_user_name: str,
    ) -> AstrBotMessage:
        payload = envelope.payload
        parts = payload.get("parts")
        if not isinstance(parts, list):
            raise ProtocolValidationError("message.send payload.parts must be an array")
        session_id = envelope.session_id or _text(payload.get("session_id"))
        if not session_id:
            raise ProtocolValidationError("message.send requires session_id")
        user_id = envelope.user_id or fallback_user_id
        nickname = _text(payload.get("user_name")) or fallback_user_name or user_id

        components: list[Any] = []
        plain_texts: list[str] = []
        for part in parts:
            if not isinstance(part, dict):
                continue
            part_type = _text(part.get("type")).lower()
            if part_type in {"text", "plain"}:
                text = str(part.get("text", ""))
                if text:
                    components.append(Plain(text=text))
                    plain_texts.append(text)
                continue
            if part_type == "reply":
                message_id = part.get("message_id")
                if message_id is not None:
                    components.append(
                        Reply(
                            id=str(message_id),
                            message_str=str(part.get("text", "")),
                            chain=[],
                        )
                    )
                continue
            if part_type not in {"image", "audio", "record", "video", "file"}:
                continue
            attachment_id = _text(part.get("attachment_id"))
            if not attachment_id:
                raise ProtocolValidationError(
                    f"{part_type} part requires attachment_id"
                )
            attachment = await self.attachment_store.resolve(attachment_id)
            if not attachment:
                raise ProtocolValidationError(
                    f"Attachment not found or expired: {attachment_id}"
                )
            path = attachment["path"]
            actual_type = attachment["part_type"]
            if actual_type == "image":
                components.append(Image.fromFileSystem(path))
            elif actual_type in {"audio", "record"}:
                components.append(Record.fromFileSystem(path))
            elif actual_type == "video":
                components.append(Video.fromFileSystem(path))
            else:
                components.append(
                    File(
                        name=str(part.get("filename") or attachment["filename"]),
                        file=path,
                    )
                )

        if not components:
            raise ProtocolValidationError("Message content is empty")

        message = AstrBotMessage()
        message.type = MessageType.FRIEND_MESSAGE
        message.message_str = "".join(plain_texts)
        message.sender = MessageMember(user_id=user_id, nickname=nickname)
        message.message = components
        message.raw_message = envelope.to_dict()
        message.self_id = self.bot_id
        message.session_id = session_id
        message.message_id = envelope.id
        message.timestamp = int(time.time())
        return message


def _text(value: Any) -> str:
    return str(value or "").strip()
