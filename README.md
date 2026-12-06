# CSEN 503 real-time chat

Real-time messaging for CSEN 503: a Python server (WebSocket over TCP) and a mobile-friendly web client. Two application-layer protocols are supported on the same server: JSON frames and TXT1, a custom line-based text protocol. Clients using different protocols can chat with each other.

## Project layout

| Path | Layer | Purpose |
|---|---|---|
| `server/main.py` | Transport | WebSocket endpoint, ACKs, duplicate suppression, offline queue, rooms, `/stats` |
| `server/protocols/json_codec.py` | Application | Protocol 1: one JSON object per frame |
| `server/protocols/text_codec.py` | Application | Protocol 2: TXT1 custom text protocol (format documented in the file) |
| `client/index.html`, `client/app.js`, `client/style.css` | Application | Mobile web chat UI with outbox, auto-reconnect and sync |
| `client/protocols.js` | Application | Browser versions of both codecs |
| `client/dashboard.html` | Application | Live server metrics page |
| `scripts/` | Testing | Transport checks, scalability and protocol comparison |

## Run the server

From the project root on Windows:

```powershell
py -m venv .venv
.venv\Scripts\Activate.ps1
py -m pip install -r requirements.txt
py -m uvicorn server.main:app --host 0.0.0.0 --port 8000
```

In Command Prompt (cmd) activate with `.venv\Scripts\activate` instead of `Activate.ps1`. On startup the server prints the address phones should open.

- `http://<server-ip>:8000/` is the mobile chat client. Pick a username and a protocol (JSON or TXT1).
- `http://<server-ip>:8000/dashboard` shows live metrics, refreshed every second, including a JSON vs TXT1 table.
- `http://127.0.0.1:8000/health` returns server health.
- `http://127.0.0.1:8000/stats` returns connection, message, byte, room, processing and per-protocol counters as JSON.
- WebSocket clients connect to `ws://<server-ip>:8000/ws/<username>?protocol=json` or `?protocol=text`. Without `protocol` the server uses JSON.

For phone testing, connect the laptop and phones to the same Wi-Fi. Find the laptop IPv4 address with `ipconfig`, allow Python on the Windows Firewall's Private network if needed, then use that address in the WebSocket URL. Do not use `localhost` from a phone; it refers to that phone itself.

## Server and transport

- One active WebSocket is kept per username. A newer connection replaces an older socket for the same username. A disconnect only removes the socket if it is still the current one.
- Every chat has a client-generated `id`; the server assigns a monotonically increasing `seq` and timestamp. A resend from the same sender with the same ID gets the original ACK and is not stored or delivered twice.
- Direct messages are stored for both participants. If the recipient is offline, the message remains in the in-memory history and is returned by `sync` after reconnect.
- Rooms are server-managed. Membership remains in memory while a user is disconnected. Room messages are stored for all current members and fanned out to connected members.
- The message queue and room state are in memory only; restarting the server clears them. Permanent cross-device history is a separate database task.
- All outbound sends use a per-socket lock. A failed send is contained to that socket, and a single disconnect does not stop other clients.
- Frame, username, room, message ID, and text sizes are checked before data is stored. Malformed frames receive an `error` response.

## WebSocket JSON frame contract

Each WebSocket text frame contains exactly one JSON object.

| Direction | Type | Fields | Meaning |
|---|---|---|---|
| Client to server | `sync` | `after` (non-negative sequence) | Return this user's direct and room messages with a greater `seq`. |
| Client to server | `chat` | `id`, `to`, `text` | Store and deliver a direct message. |
| Client to server | `join_room` | `room` | Add the user to a room and return its online membership. |
| Client to server | `leave_room` | `room` | Remove the user from the room. |
| Client to server | `group_chat` | `id`, `room`, `text` | Store and fan out a message to room members. |
| Client to server | `ping` | none | Request a `pong` response. |
| Server to client | `connected` | `user`, `rooms` | Confirm the username and remembered room memberships. |
| Server to client | `users` | `online` | Current online usernames. |
| Server to client | `history` | `messages` | Response to `sync`. |
| Server to client | `ack` | `message` | Server accepted/stored a chat frame; safe for the sender to remove it from its outbox. |
| Server to client | `chat` | `message` | New direct message. |
| Server to client | `group_chat` | `message` | New room message. |
| Server to client | `room_joined` | `room`, `members` | Room join confirmation. |
| Server to client | `room_left` | `room` | Room leave confirmation. |
| Server to client | `error` | `reason` | Invalid frame or operation. |

Stored message fields are `id`, `seq`, `from`, `to`, `text`, `ts`, and `kind`; group messages also contain `room`. A direct-message example is `{"type":"chat","id":"device-123","to":"Mona","text":"Hello"}`. A group example is `{"type":"group_chat","id":"device-124","room":"team","text":"Hello everyone"}`.

## Application layer

### Protocol 2: TXT1 text frames

The server decodes every frame into the same dict, whichever protocol the socket uses, so the frame types and fields in the table above are the same in both protocols. Only the wire format changes.

- Line 1 is `TXT1 <type>`. Header fields follow as `key=value`, one per line.
- An empty line starts a message record (`ack`, `chat`, `group_chat` carry one; `history` carries any number).
- Values are percent-encoded UTF-8, so text may contain `=`, newlines or Arabic. List fields (`online`, `members`, `rooms`) are comma-separated. `seq` and `after` are integers and `ts` is a float.

```text
TXT1 chat
id=device-123
to=Mona
text=Hello%20there
```

The server delivers it as:

```text
TXT1 chat

id=device-123
seq=7
from=Ali
to=Mona
text=Hello%20there
ts=1765000000.25
kind=direct
```

### Web client behaviour

- **Distinct chat logs:** one conversation per user (direct) and per room, with unread counts. On phones the list and the open chat are separate screens.
- **No loss:** each outgoing message is shown as pending (⏱) and kept in an outbox in `localStorage`. It is resent with the same `id` every 3 s, and after every reconnect, until the server ACKs it (✓). After 10 unACKed attempts while connected it is marked as not sent.
- **No duplication:** messages are stored by `from|id`, and the server never stores a repeated `(sender, id)`.
- **Instant sync:** after every (re)connect the client sends `sync` with `after: 0` and merges the result. `seq` is global, so one user's numbers have gaps, and a message can arrive after a higher `seq`; asking from 0 avoids skipping it.
- **Reconnect:** back-off from 1 s to 8 s, plus an immediate retry when the phone returns to the page or regains network.
- The sidebar shows the average ACK round-trip of the last 20 messages.

## Transport checks

Start the server in one terminal, then run these from a second terminal at the project root:

```powershell
py scripts/transport_checks.py
py scripts/scalability.py --clients 10
py scripts/scalability.py --clients 20
py scripts/protocol_compare.py --messages 200
```

`protocol_compare.py` sends the same messages over JSON and over TXT1 and reports average ACK latency, average and p95 delivery latency, and average frame size for each protocol.

`transport_checks.py` checks online direct delivery, ACKs, duplicate suppression, room membership and fan-out, offline direct and group sync, and continued service after one socket closes. `scalability.py` connects N clients concurrently, sends a message to each recipient, and reports connection time, average ACK-and-delivery latency, and delivery rate. Run it on localhost for a repeatable load check and again against the laptop's Wi-Fi address for network measurements. Record the client count and network conditions with each result.

The wider project rubric also calls for testing all team phones together on the same Wi-Fi. If the phones cannot open the server page on university Wi-Fi (client isolation), use a laptop or phone hotspot.

## Team responsibilities

| Member | Responsibility |
|---|---|
| Habiba Abdou | Server and transport |
