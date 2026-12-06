"""Compare the two application-layer protocols: JSON vs TXT1.

For each protocol, a sender and a receiver connect, the sender sends N direct
messages one after another, and the script measures:
- ACK latency: send -> server ACK back at the sender
- delivery latency: send -> message arrives at the receiver
- average frame size in bytes for the outgoing chat frame and delivered frame

Start the server first, then from the project root:
    py scripts/protocol_compare.py --messages 200
    py scripts/protocol_compare.py --url ws://192.168.1.5:8000 --messages 200

Storage comparison (additional feature): run it once with the server started
normally (SQLite) and once with CHAT_STORAGE=memory, saving each run:
    py scripts/protocol_compare.py --save results/sqlite.json
    py scripts/protocol_compare.py --save results/memory.json
"""

from __future__ import annotations

import argparse
import asyncio
import json
import statistics
import sys
import time
import uuid
from pathlib import Path

import websockets

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from server.protocols import CODECS  # noqa: E402


async def wait_for(socket, codec, kind: str, message_id: str | None = None, timeout: float = 5):
    """Read frames until one of `kind` (and optional message id) arrives."""
    async def find():
        async for raw in socket:
            frame = codec.decode(raw)
            if frame.get("type") == kind and (
                message_id is None or frame.get("message", {}).get("id") == message_id
            ):
                return frame, raw
        raise RuntimeError(f"socket closed before {kind}")

    return await asyncio.wait_for(find(), timeout)


async def run_protocol(base_url: str, name: str, count: int) -> dict:
    codec = CODECS[name]
    run_id = uuid.uuid4().hex[:6]
    sender_name, receiver_name = f"cmpA{name}{run_id}", f"cmpB{name}{run_id}"
    sender = await websockets.connect(f"{base_url}/ws/{sender_name}?protocol={name}")
    receiver = await websockets.connect(f"{base_url}/ws/{receiver_name}?protocol={name}")
    try:
        await wait_for(sender, codec, "connected")
        await wait_for(receiver, codec, "connected")

        ack_ms, delivery_ms, sent_bytes, delivered_bytes = [], [], [], []
        for index in range(count):
            message_id = f"{name}-{run_id}-{index}"
            raw = codec.encode({"type": "chat", "id": message_id, "to": receiver_name,
                                "text": f"protocol comparison message {index} – مرحبا"})
            sent_bytes.append(len(raw.encode("utf-8")))
            started = time.perf_counter()
            await sender.send(raw)
            # Wait for both concurrently so neither measurement delays the other.
            (_, _), (_, delivered_raw) = await asyncio.gather(
                timed(wait_for(sender, codec, "ack", message_id), started, ack_ms),
                timed(wait_for(receiver, codec, "chat", message_id), started, delivery_ms),
            )
            delivered_bytes.append(len(delivered_raw.encode("utf-8")))

        return {
            "protocol": name,
            "messages": count,
            "avg_ack_ms": round(statistics.mean(ack_ms), 3),
            "avg_delivery_ms": round(statistics.mean(delivery_ms), 3),
            "p95_delivery_ms": round(sorted(delivery_ms)[int(0.95 * (count - 1))], 3),
            "avg_chat_frame_bytes": round(statistics.mean(sent_bytes), 1),
            "avg_delivered_frame_bytes": round(statistics.mean(delivered_bytes), 1),
        }
    finally:
        await sender.close()
        await receiver.close()


async def timed(awaitable, started: float, samples: list[float]):
    result = await awaitable
    samples.append((time.perf_counter() - started) * 1_000)
    return result


async def main_async(base_url: str, count: int, save: str | None) -> None:
    results = [await run_protocol(base_url, name, count) for name in ("json", "text")]
    text = json.dumps(results, indent=2, ensure_ascii=False)
    print(text)
    if save:
        path = Path(save)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text, encoding="utf-8")
        print(f"saved to {path}")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--url", default="ws://127.0.0.1:8000", help="server base URL")
    parser.add_argument("--messages", type=int, default=200, help="messages per protocol")
    parser.add_argument("--save", help="also write the results to this JSON file")
    args = parser.parse_args()
    asyncio.run(main_async(args.url.rstrip("/"), max(1, args.messages), args.save))


if __name__ == "__main__":
    main()
