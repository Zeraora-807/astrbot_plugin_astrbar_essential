from __future__ import annotations

from datetime import UTC, datetime, timedelta
import mimetypes
from pathlib import Path, PurePosixPath
import shutil
from typing import Any
import uuid

from aiohttp import web

from .storage import AstrBarStorage


class AttachmentStore:
    def __init__(
        self,
        root: Path,
        storage: AstrBarStorage,
        *,
        max_bytes: int,
        ttl_hours: int,
    ):
        self.root = root
        self.root.mkdir(parents=True, exist_ok=True)
        self.storage = storage
        self.max_bytes = max_bytes
        self.ttl_hours = ttl_hours

    async def save_multipart_upload(self, request: web.Request) -> dict[str, Any]:
        reader = await request.multipart()
        field = await reader.next()
        if field is None or field.name != "file":
            raise web.HTTPBadRequest(text="multipart field 'file' is required")
        filename = _safe_filename(field.filename)
        suffix = Path(filename).suffix[:16]
        attachment_id = f"att_{uuid.uuid4().hex}"
        target = self.root / f"{attachment_id}{suffix}"
        size = 0
        with target.open("wb") as output:
            while True:
                chunk = await field.read_chunk(size=1024 * 1024)
                if not chunk:
                    break
                size += len(chunk)
                if size > self.max_bytes:
                    output.close()
                    target.unlink(missing_ok=True)
                    raise web.HTTPRequestEntityTooLarge(
                        max_size=self.max_bytes,
                        actual_size=size,
                    )
                output.write(chunk)
        mime_type = field.headers.get("Content-Type") or mimetypes.guess_type(filename)[0] or "application/octet-stream"
        return await self._register(
            attachment_id=attachment_id,
            path=target,
            filename=filename,
            mime_type=mime_type,
            part_type=_part_type_for_mime(mime_type),
            size=size,
        )

    async def publish_local_file(
        self,
        source_path: str,
        *,
        display_name: str | None = None,
        part_type: str = "file",
        mime_type: str | None = None,
    ) -> dict[str, Any]:
        source = Path(source_path).resolve(strict=True)
        filename = _safe_filename(display_name or source.name)
        suffix = source.suffix[:16]
        attachment_id = f"att_{uuid.uuid4().hex}"
        target = self.root / f"{attachment_id}{suffix}"
        await _copy_file(source, target)
        size = target.stat().st_size
        guessed_mime = mime_type or mimetypes.guess_type(filename)[0] or "application/octet-stream"
        return await self._register(
            attachment_id=attachment_id,
            path=target,
            filename=filename,
            mime_type=guessed_mime,
            part_type=part_type,
            size=size,
        )

    async def _register(
        self,
        *,
        attachment_id: str,
        path: Path,
        filename: str,
        mime_type: str,
        part_type: str,
        size: int,
    ) -> dict[str, Any]:
        now = datetime.now(UTC)
        metadata = {
            "attachment_id": attachment_id,
            "path": str(path),
            "filename": filename,
            "mime_type": mime_type,
            "part_type": part_type,
            "size": size,
            "created_at": now.isoformat(),
            "expires_at": (now + timedelta(hours=self.ttl_hours)).isoformat(),
        }
        await self.storage.add_attachment(metadata)
        return self.public_metadata(metadata)

    async def resolve(self, attachment_id: str) -> dict[str, Any] | None:
        metadata = await self.storage.get_attachment(attachment_id)
        if not metadata:
            return None
        path = Path(metadata["path"])
        if not path.exists():
            return None
        expires_at = metadata.get("expires_at")
        if expires_at and datetime.fromisoformat(expires_at) <= datetime.now(UTC):
            return None
        return metadata

    @staticmethod
    def public_metadata(metadata: dict[str, Any]) -> dict[str, Any]:
        return {
            "attachment_id": metadata["attachment_id"],
            "filename": metadata["filename"],
            "mime_type": metadata["mime_type"],
            "part_type": metadata["part_type"],
            "size": metadata["size"],
            "expires_at": metadata.get("expires_at"),
            "download_path": f"/astrbar/v1/attachments/{metadata['attachment_id']}",
        }


async def _copy_file(source: Path, target: Path) -> None:
    import asyncio
    await asyncio.to_thread(shutil.copy2, source, target)


def _safe_filename(filename: str | None) -> str:
    if not filename:
        return "file"
    normalized = str(filename).replace("\\", "/")
    basename = PurePosixPath(normalized).name.replace("\x00", "").strip()
    for char in ':*?"<>|':
        basename = basename.replace(char, "_")
    return basename if basename not in {"", ".", ".."} else "file"


def _part_type_for_mime(mime_type: str) -> str:
    if mime_type.startswith("image/"):
        return "image"
    if mime_type.startswith("audio/"):
        return "audio"
    if mime_type.startswith("video/"):
        return "video"
    return "file"
