"""Monitoring: traffic counters, the /stats JSON and the live /dashboard page.

How main.py feeds it:
    record_received(protocol, size)        every frame read from a socket
    record_decode(protocol, micros)        time to decode that frame
    record_sent(protocol, size, micros)    every frame written to a socket
    record_message()                       every new chat or group message stored
    record_processing(millis)              time to handle one frame
`size` is the frame's length in UTF-8 bytes (len(text.encode("utf-8"))), not
its number of characters, so Arabic text is counted correctly.

/dashboard polls /stats once a second. Per-protocol counters feed the JSON vs
TXT1 comparison. Rates are averaged over the last RATE_WINDOW_S seconds.
"""

from __future__ import annotations

import sys
import time
from collections import deque
from pathlib import Path
from typing import Any

from fastapi import APIRouter
from fastapi.responses import FileResponse

from .database import db
from .protocols import CODECS

CLIENT_DIR = Path(__file__).resolve().parent.parent / "client"
router = APIRouter()

RATE_WINDOW_S = 10  # rates are averaged over the last 10 seconds

# time.monotonic() never jumps when the clock changes, so it is used for rates.
started_at = time.monotonic()
metrics: dict[str, int] = {"frames_received": 0, "frames_sent": 0,
                           "bytes_received": 0, "bytes_sent": 0, "messages_since_start": 0}
recent_frames: deque[float] = deque()                  # frame arrival times
recent_messages: deque[float] = deque()                # chat message times
recent_bytes: deque[tuple[float, int, int]] = deque()  # (time, bytes in, bytes out)
recent_processing_ms: deque[float] = deque(maxlen=1_000)
protocol_metrics: dict[str, dict[str, Any]] = {
    name: {"frames_received": 0, "frames_sent": 0, "bytes_received": 0, "bytes_sent": 0,
           "decode_us": deque(maxlen=1_000), "encode_us": deque(maxlen=1_000)}
    for name in CODECS
}


def _trim(now: float) -> None:
    """Drop samples older than the rate window so the deques never grow forever."""
    for samples in (recent_frames, recent_messages):
        while samples and now - samples[0] > RATE_WINDOW_S:
            samples.popleft()
    while recent_bytes and now - recent_bytes[0][0] > RATE_WINDOW_S:
        recent_bytes.popleft()


def record_received(protocol: str, size: int) -> None:
    """Count one frame read from a socket (size in UTF-8 bytes)."""
    for counters in (metrics, protocol_metrics[protocol]):
        counters["frames_received"] += 1
        counters["bytes_received"] += size
    now = time.monotonic()
    recent_frames.append(now)
    recent_bytes.append((now, size, 0))
    _trim(now)


def record_decode(protocol: str, micros: float) -> None:
    """Time, in microseconds, the protocol took to decode one frame."""
    protocol_metrics[protocol]["decode_us"].append(micros)


def record_sent(protocol: str, size: int, encode_micros: float) -> None:
    """Count one frame written to a socket (size in UTF-8 bytes) and its encode time."""
    for counters in (metrics, protocol_metrics[protocol]):
        counters["frames_sent"] += 1
        counters["bytes_sent"] += size
    protocol_metrics[protocol]["encode_us"].append(encode_micros)
    now = time.monotonic()
    recent_bytes.append((now, 0, size))
    _trim(now)


def record_message() -> None:
    """Count one new chat or group message (pings, syncs and joins are not messages)."""
    metrics["messages_since_start"] += 1
    now = time.monotonic()
    recent_messages.append(now)
    _trim(now)


def record_processing(millis: float) -> None:
    """Time, in milliseconds, the server spent handling one frame."""
    recent_processing_ms.append(millis)


def _average(samples: deque[float], digits: int) -> float:
    return round(sum(samples) / len(samples), digits) if samples else 0


def protocol_summary(name: str, connections: int) -> dict[str, Any]:
    """Counters for one application protocol (JSON vs TXT1 comparison)."""
    counters = protocol_metrics[name]
    sent, received = counters["frames_sent"], counters["frames_received"]
    return {
        "active_connections": connections,
        "frames_received": received,
        "frames_sent": sent,
        "bytes_received": counters["bytes_received"],
        "bytes_sent": counters["bytes_sent"],
        "avg_bytes_per_frame_received": round(counters["bytes_received"] / received, 1) if received else 0,
        "avg_bytes_per_frame_sent": round(counters["bytes_sent"] / sent, 1) if sent else 0,
        "avg_decode_us": _average(counters["decode_us"], 2),
        "avg_encode_us": _average(counters["encode_us"], 2),
    }


@router.get("/stats")
async def get_stats() -> dict[str, Any]:
    """All live metrics as JSON (the dashboard and the test scripts read this)."""
    # The running server module: "server.main" under uvicorn, "__main__" with
    # `py -m server.main`. Importing it again would give a second, empty copy.
    chat = sys.modules.get("server.main") or sys.modules["__main__"]

    now = time.monotonic()
    _trim(now)
    uptime = now - started_at
    # In the first 10 s of uptime, divide by the time actually elapsed.
    window = max(min(RATE_WINDOW_S, uptime), 1.0)
    kb_in = sum(size for _, size, _ in recent_bytes) / 1024
    kb_out = sum(size for _, _, size in recent_bytes) / 1024
    return {
        "active_connections": len(chat.clients),
        "online_users": sorted(chat.clients),
        "stored_messages": len(chat.messages),
        "rooms": {room: sorted(members) for room, members in sorted(chat.rooms.items()) if members},
        **metrics,
        "messages_per_second_last_10s": round(len(recent_messages) / window, 2),
        "frames_per_second_last_10s": round(len(recent_frames) / window, 2),
        "kb_per_second_received_last_10s": round(kb_in / window, 2),
        "kb_per_second_sent_last_10s": round(kb_out / window, 2),
        "average_server_processing_ms": _average(recent_processing_ms, 3),
        "uptime_seconds": round(uptime, 1),
        "storage": db.description,
        "registered_users": db.count_users(),
        "protocols": {
            name: protocol_summary(name, sum(1 for c in chat.clients.values() if c.codec.name == name))
            for name in CODECS
        },
    }


@router.get("/dashboard")
async def dashboard() -> FileResponse:
    """Live metrics page; it polls /stats every second."""
    return FileResponse(CLIENT_DIR / "dashboard.html")
