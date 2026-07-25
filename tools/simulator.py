from __future__ import annotations

import argparse
import asyncio
from datetime import UTC, datetime
import json
import uuid

import aiohttp


def envelope(event_type: str, **kwargs):
    result = {
        "protocol": "astrbar/1.0",
        "id": f"sim_{uuid.uuid4().hex}",
        "type": event_type,
        "timestamp": datetime.now(UTC).isoformat(),
        "requires_ack": False,
        "payload": {},
    }
    result.update(kwargs)
    return result


async def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--url", default="ws://127.0.0.1:6190/astrbar/v1/ws")
    parser.add_argument("--token", required=True)
    parser.add_argument("--message", default="/help")
    args = parser.parse_args()

    headers = {"Authorization": f"Bearer {args.token}"}
    async with aiohttp.ClientSession(headers=headers) as session:
        async with session.ws_connect(args.url) as ws:
            await ws.send_json(
                envelope(
                    "client.hello",
                    payload={
                        "device_id": "simulator",
                        "device_name": "AstrBar Protocol Simulator",
                        "user_id": "simulator-user",
                        "client_version": "1.0.0",
                        "sessions": ["simulator-main"],
                        "capabilities": ["message.streaming", "attachment.http"],
                        "presence": {
                            "window_visible": True,
                            "window_focused": True,
                            "do_not_disturb": False,
                        },
                    },
                )
            )
            welcome = await ws.receive_json()
            print(json.dumps(welcome, ensure_ascii=False, indent=2))
            await ws.send_json(
                envelope(
                    "message.send",
                    session_id="simulator-main",
                    requires_ack=True,
                    payload={
                        "user_name": "Simulator",
                        "parts": [{"type": "text", "text": args.message}],
                    },
                )
            )
            async for message in ws:
                if message.type != aiohttp.WSMsgType.TEXT:
                    break
                data = json.loads(message.data)
                print(json.dumps(data, ensure_ascii=False, indent=2))
                if data.get("requires_ack"):
                    await ws.send_json(
                        envelope(
                            "ack",
                            correlation_id=data.get("id"),
                        )
                    )


if __name__ == "__main__":
    asyncio.run(main())
