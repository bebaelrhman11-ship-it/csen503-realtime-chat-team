"""CSEN 503 chat server: WebSocket transport, persistence, pluggable protocols.

Transport: one WebSocket (over TCP) per user, handled in this file.
Application layer: each socket speaks one codec from server/protocols
(JSON or the custom TXT1 text protocol); frames are dicts inside the server.
The mobile web client in client/ is served from / and live metrics from /dashboard.
"""

from __future__ import annotations

import asyncio
import re
import time
from collections import defaultdict
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles

from . import auth, monitoring, network
from .database import db
from .protocols import CODECS, DEFAULT_PROTOCOL, Codec

CLIENT_DIR = Path(__file__).resolve().parent.parent / "client"
PORT = network.PORT


@asynccontextmanager
async def lifespan(_: FastAPI):
    stored, members = db.load()
    for message, recipients in stored:
        store_message(message, set(recipients))
    for room, username in members:
        rooms[room].add(username)
        user_rooms[username].add(room)
    global next_message_seq
    next_message_seq = db.next_seq()
    network.print_addresses(PORT)
    yield


app = FastAPI(title="CSEN 503 Chat Server", lifespan=lifespan)
app.mount("/static", StaticFiles(directory=CLIENT_DIR), name="static")
app.include_router(auth.router)
app.include_router(monitoring.router)

MAX_FRAME_BYTES = 16_384
MAX_TEXT_LENGTH = 2_000
MAX_USERNAME_LENGTH = 32
MAX_ROOM_LENGTH = 48
MAX_MESSAGE_ID_LENGTH = 128
USERNAME_PATTERN = re.compile(r"^[\w.-]+$", re.UNICODE)


@dataclass
class Client:
    """One active socket for a username, with serialized writes."""

    websocket: WebSocket
    codec: Codec
    send_lock: asyncio.Lock = field(default_factory=asyncio.Lock)


clients: dict[str, Client] = {}
clients_lock = asyncio.Lock()

# Fast in-memory indexes are rebuilt from the database on startup.
messages: list[dict[str, Any]] = []
messages_by_id: dict[tuple[str, str], dict[str, Any]] = {}
history_by_user: dict[str, list[dict[str, Any]]] = defaultdict(list)

# Membership is remembered while a user is offline so sync can return room
# messages after reconnect. A leave_room frame removes that membership.
rooms: dict[str, set[str]] = defaultdict(set)
user_rooms: dict[str, set[str]] = defaultdict(set)

next_message_seq = 1


def valid_label(value: object, limit: int) -> bool:
    return (
        isinstance(value, str)
        and 1 <= len(value) <= limit
        and value == value.strip()
        and USERNAME_PATTERN.fullmatch(value) is not None
    )


def valid_message_id(value: object) -> bool:
    return (
        isinstance(value, str)
        and 1 <= len(value) <= MAX_MESSAGE_ID_LENGTH
        and value == value.strip()
    )


async def send(client: Client, payload: dict[str, Any]) -> bool:
    """Encode a frame in the client's protocol and send it safely.

    A dead client never breaks other clients: send errors are contained here.
    """
    started = time.perf_counter()
    encoded = client.codec.encode(payload)
    encode_us = (time.perf_counter() - started) * 1_000_000
    try:
        async with client.send_lock:
            await client.websocket.send_text(encoded)
    except Exception:
        return False
    size = len(encoded.encode("utf-8"))
    monitoring.record_sent(client.codec.name, size, encode_us)
    return True


async def send_user(username: str, payload: dict[str, Any]) -> bool:
    client = clients.get(username)
    return await send(client, payload) if client else False


async def broadcast_users() -> None:
    """Send the online list concurrently so one slow socket cannot block all."""
    online = sorted(clients)
    payload = {"type": "users", "online": online}
    await asyncio.gather(*(send(client, payload) for client in list(clients.values())))


async def fan_out_room(room: str, message: dict[str, Any]) -> None:
    """Deliver a stored group message to each connected member of its room."""
    payload = {"type": "group_chat", "message": message}
    targets = [clients[name] for name in sorted(rooms[room]) if name in clients]
    await asyncio.gather(*(send(client, payload) for client in targets))


def history_for(username: str, after: int) -> list[dict[str, Any]]:
    """Return this user's queued direct and room messages after a sequence."""
    return [item for item in history_by_user[username] if item["seq"] > after]


def store_message(message: dict[str, Any], recipients: set[str]) -> None:
    messages.append(message)
    messages_by_id[(message["from"], message["id"])] = message
    for username in recipients:
        history_by_user[username].append(message)


async def fail(client: Client, reason: str) -> None:
    await send(client, {"type": "error", "reason": reason})


async def handle_frame(username: str, client: Client, raw: str) -> None:
    size = len(raw.encode("utf-8"))
    monitoring.record_received(client.codec.name, size)
    started = time.perf_counter()
    try:
        await _handle_frame(username, client, raw, size)
    finally:
        monitoring.record_processing((time.perf_counter() - started) * 1_000)


async def _handle_frame(username: str, client: Client, raw: str, size: int) -> None:
    global next_message_seq

    if size > MAX_FRAME_BYTES:
        await fail(client, "frame exceeds the 16 KB limit")
        return
    # Application layer: turn the wire text into a dict with the socket's codec.
    try:
        decode_started = time.perf_counter()
        data = client.codec.decode(raw)
    except ValueError as error:
        monitoring.record_decode(client.codec.name, (time.perf_counter() - decode_started) * 1_000_000)
        await fail(client, f"{client.codec.name} frame could not be decoded: {error}")
        return
    monitoring.record_decode(client.codec.name, (time.perf_counter() - decode_started) * 1_000_000)
    if not isinstance(data, dict) or not isinstance(data.get("type"), str):
        await fail(client, "frame must have a string type")
        return

    kind = data["type"]
    if kind == "sync":
        after = data.get("after", 0)
        if isinstance(after, bool) or not isinstance(after, int) or after < 0:
            await fail(client, "sync after must be a non-negative integer")
        else:
            await send(client, {"type": "history", "messages": history_for(username, after)})

    elif kind in ("join_room", "leave_room"):
        room = data.get("room")
        if not valid_label(room, MAX_ROOM_LENGTH):
            await fail(client, "room must use 1-48 letters, digits, dots, underscores, or hyphens")
        elif kind == "join_room":
            rooms[room].add(username)
            user_rooms[username].add(room)
            db.set_membership(room, username, True)
            await send(client, {"type": "room_joined", "room": room,
                                "members": sorted(rooms[room])})
        else:
            rooms[room].discard(username)
            user_rooms[username].discard(room)
            db.set_membership(room, username, False)
            await send(client, {"type": "room_left", "room": room})

    elif kind == "chat":
        message_id, recipient, text = data.get("id"), data.get("to"), data.get("text")
        if not valid_message_id(message_id):
            await fail(client, "chat id must be a non-empty string of at most 128 characters")
        elif not valid_label(recipient, MAX_USERNAME_LENGTH):
            await fail(client, "chat recipient has an invalid username")
        elif not isinstance(text, str) or not text.strip() or len(text) > MAX_TEXT_LENGTH:
            await fail(client, "chat text must contain 1-2000 characters")
        else:
            stored = messages_by_id.get((username, message_id))
            if stored is not None:
                await send(client, {"type": "ack", "message": stored})
            else:
                message = {"id": message_id, "seq": next_message_seq,
                           "from": username, "to": recipient, "text": text,
                           "ts": time.time(), "kind": "direct"}
                recipients = {username, recipient}
                if db.save_message(message, recipients):
                    next_message_seq += 1
                    store_message(message, recipients)
                    monitoring.record_message()
                    await send(client, {"type": "ack", "message": message})
                    if recipient != username:
                        await send_user(recipient, {"type": "chat", "message": message})
                else:
                    await fail(client, "message could not be stored")

    elif kind == "group_chat":
        message_id, room, text = data.get("id"), data.get("room"), data.get("text")
        if not valid_message_id(message_id):
            await fail(client, "group_chat id must be a non-empty string of at most 128 characters")
        elif not valid_label(room, MAX_ROOM_LENGTH):
            await fail(client, "group_chat room has an invalid name")
        elif not isinstance(text, str) or not text.strip() or len(text) > MAX_TEXT_LENGTH:
            await fail(client, "group_chat text must contain 1-2000 characters")
        elif room not in user_rooms[username]:
            await fail(client, "join the room before sending a group message")
        else:
            stored = messages_by_id.get((username, message_id))
            if stored is not None:
                await send(client, {"type": "ack", "message": stored})
            else:
                message = {"id": message_id, "seq": next_message_seq,
                           "from": username, "to": room, "room": room,
                           "text": text, "ts": time.time(), "kind": "group"}
                recipients = set(rooms[room])
                if db.save_message(message, recipients):
                    next_message_seq += 1
                    store_message(message, recipients)
                    monitoring.record_message()
                    await send(client, {"type": "ack", "message": message})
                    await fan_out_room(room, message)
                else:
                    await fail(client, "message could not be stored")

    elif kind == "ping":
        await send(client, {"type": "pong", "ts": time.time()})
    else:
        await fail(client, f"unknown message type: {kind[:64]}")

@app.get("/health")
async def health() -> dict[str, str]:
    return {"status": "ok"}


@app.get("/")
async def index() -> FileResponse:
    """The mobile web chat client."""
    return FileResponse(CLIENT_DIR / "index.html")


@app.websocket("/ws/{username}")
async def chat_socket(websocket: WebSocket, username: str,
                      protocol: str = DEFAULT_PROTOCOL) -> None:
    if not valid_label(username, MAX_USERNAME_LENGTH):
        await websocket.close(code=1008, reason="invalid username")
        return
    codec = CODECS.get(protocol)
    if codec is None:
        await websocket.close(code=1008, reason="protocol must be json or text")
        return

    client = Client(websocket, codec)
    if not auth.may_connect(username, websocket.query_params.get("token")):
        await websocket.accept()
        await send(client, {"type": "error", "reason": "authentication required"})
        await websocket.close(code=4401, reason="authentication required")
        return

    await websocket.accept()
    async with clients_lock:
        previous = clients.get(username)
        clients[username] = client

    if previous is not None:
        try:
            await previous.websocket.close(code=4000, reason="replaced by a newer connection")
        except Exception:
            pass

    await send(client, {"type": "connected", "user": username,
                        "rooms": sorted(user_rooms[username]), "protocol": codec.name})
    await broadcast_users()
    print(f"[+] {username} connected via {codec.name} ({len(clients)} online)")

    try:
        while True:
            raw = await websocket.receive_text()
            await handle_frame(username, client, raw)
    except WebSocketDisconnect:
        pass
    except Exception as error:
        # A single malformed or abruptly closed connection must not stop others.
        print(f"[!] {username}: {error}")
    finally:
        async with clients_lock:
            if clients.get(username) is client:
                del clients[username]
                removed = True
            else:
                removed = False
        if removed:
            print(f"[-] {username} disconnected ({len(clients)} online)")
            await broadcast_users()


# Run with:  py -m server.main
# WebSocket pings every 5 s with a 5 s timeout: a phone that vanishes (airplane
# mode, battery) is noticed and removed from the online count within ~10 s.
WS_PING_INTERVAL_S = 5
WS_PING_TIMEOUT_S = 5

if __name__ == "__main__":
    import uvicorn

    # Pass the already-imported app object so `py -m server.main` does not
    # import this module a second time under the name `server.main`.
    uvicorn.run(app, host="0.0.0.0", port=PORT,
                ws_ping_interval=WS_PING_INTERVAL_S, ws_ping_timeout=WS_PING_TIMEOUT_S)
