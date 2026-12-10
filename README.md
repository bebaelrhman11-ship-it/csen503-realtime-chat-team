# CSEN 503 Real-Time Chat

A Python server (FastAPI, WebSocket over TCP) on a laptop, and a mobile web client on each phone. Two application-layer protocols (JSON and TXT1) run on the same server, and clients on different protocols can chat with each other.

## Project layout

| Owner | Files | Purpose |
|---|---|---|
| A: Habiba | `server/main.py`, `scripts/transport_checks.py`, `scripts/scalability.py` | Transport, ACKs, dedupe, sync, rooms |
| B: Bavly | `server/protocols/`, `server/auth.py`, `client/protocols.js`, `scripts/protocol_compare.py` | Codecs, message rules, login |
| C: John | `client/index.html`, `client/app.js`, `client/style.css`, `client/sounds.js` | Mobile UI, outbox, reconnect |
| D: Amir | `server/database.py`, `server/monitoring.py`, `server/network.py`, `client/dashboard.html` | SQLite, metrics, LAN setup |

## Run it

```powershell
py -m venv .venv; .venv\Scripts\Activate.ps1; py -m pip install -r requirements.txt
py -m server.main
```

macOS / Linux:

```bash
python3 -m venv .venv && source .venv/bin/activate && pip install -r requirements.txt
python3 -m server.main
```

- `py -m server.main` starts uvicorn with WebSocket pings every 5 s (5 s timeout), so a phone that drops off (airplane mode, closed tab) leaves the online count within about 10 s. The long form is `py -m uvicorn server.main:app --host 0.0.0.0 --port 8000 --ws-ping-interval 5 --ws-ping-timeout 5`.

- The server prints the phone URL (`http://<laptop-ip>:8000/`) and the dashboard URL. `/stats` returns all metrics as JSON, `/health` the server status.

## Network and link layer

- Laptop and phones join the **same Wi-Fi (one subnet)**; the router gives each a private IPv4 address by DHCP. The server binds `0.0.0.0:8000` (every interface).
- `server/network.py` finds the laptop's LAN address (a UDP `connect` picks the route without sending a packet). Without internet it ranks local addresses, Wi-Fi ranges (`192.168.*`, `10.*`) before virtual adapters (`172.16-31.*`).
- Firewall: set the Wi-Fi to **Private**, then once in admin PowerShell: `netsh advfirewall firewall add rule name="CSEN503 chat" dir=in action=allow protocol=TCP localport=8000 profile=private`.
- Phones never use `localhost` (that is the phone itself). If campus Wi-Fi isolates clients, use a hotspot.

## Transport layer

- **TCP through WebSocket:** `ws://<ip>:8000/ws/<username>?protocol=json|text&token=…`. Browsers cannot open raw TCP sockets, so WebSocket is the TCP option a phone has.
- **Many clients:** asyncio runs each socket in its own task. One socket per username; a newer connection replaces the older one.
- **No loss:** the client keeps each message in an outbox (`localStorage`) and resends it with the same `id` every 3 s and after every reconnect, until the server's `ack`.
- **No duplication:** messages are keyed by `(sender, id)`; a resend gets the original `ack` and is not stored or delivered again.
- **Offline sync:** each message gets a global `seq`. After every (re)connect the client sends `sync` and gets its direct and room messages.
- **Client heartbeat** (`client/app.js`): after 4 s with nothing from the server the phone sends `ping`; after 9 s it drops the socket, reconnects and sends `sync`.
- **Closed sockets:** one send lock per socket; a failed send or disconnect removes only that socket.
- `py scripts/transport_checks.py` tests delivery, ACKs, dedupe, rooms, offline sync and closing one socket.

## Application layer: two protocols

The server turns every frame into the same Python dict. A codec (`server/protocols/`) only decides how that dict is written to one WebSocket text frame, so the transport code is the same for both.

| Client → server | Fields | Server → client | Fields |
|---|---|---|---|
| `chat` | `id`, `to`, `text` | `ack`, `chat`, `group_chat` | `message` |
| `group_chat` | `id`, `room`, `text` | `history` | `messages` |
| `join_room`, `leave_room` | `room` | `connected`, `users` | `user`, `rooms` / `online` |
| `sync` | `after` | `room_joined`, `room_left` | `room`, `members` |
| `ping` | none | `pong`, `error` | `ts` / `reason` |

- **Protocol 1, JSON:** one JSON object per frame, e.g. `{"type":"chat","id":"d-1","to":"Mona","text":"Hi"}`.
- **Protocol 2, TXT1 (custom):** line 1 is `TXT1 <type>`, then one `key=value` per line; an empty line starts a message record. Values are percent-encoded UTF-8, so text can hold `=`, newlines or Arabic.
- **Rules** (`rules.py`): frame ≤ 16 KB, text 1–2000 characters, names of letters, digits, `.`, `_`, `-`. A bad frame gets an `error` frame and is never stored.

## Additional features

**1. Group chat:** the server fans each room message out to every member; offline members get it through `sync`.

**2. Accounts and persistent history (SQLite)**
- `POST /api/register` and `/api/login` store only a random salt and a PBKDF2-SHA256 hash (200,000 rounds), and return a signed token (HMAC-SHA256, 7 days). A registered name cannot connect without it (close code `4401`).
- Schema (`server/database.py`): `messages` (`seq` primary key, `UNIQUE(sender, id)` for dedupe), `message_recipients` (who may see each message), `room_members`, `users`, `meta` (token secret). WAL journal with `synchronous=FULL`: a message is on disk before its `ack`.
- Every message is saved before delivery and reloaded on start, so history and `seq` survive a restart and any device that signs in gets the full history.
- `CHAT_STORAGE=memory` turns persistence off for the comparison; any value other than `sqlite`/`memory` stops the server. `*.db` is git-ignored (password hashes).

## Monitoring

- `server/monitoring.py` counts messages, frames and bytes; frames and bytes also per protocol. `/dashboard` refreshes from `/stats` every second.
- Shown: active connections, online users, rooms, messages/s, frames/s, KB/s in and out (last 10 s), processing time, storage mode, and JSON vs TXT1 frame size and encode/decode time.

## Performance evaluation

Run each script from a second terminal. Localhost rows are the mean of 3 runs (raw data: `results/`).

**1. Protocol comparison:** `py scripts/protocol_compare.py --messages 200`

| Protocol (localhost) | Avg ACK (ms) | Avg delivery (ms) | p95 delivery (ms) | Sent frame (B) | Delivered frame (B) |
|---|---|---|---|---|---|
| JSON | 2.70 | 2.94 | 4.54 | 114.9 | 200.4 |
| TXT1 | 2.71 | 3.00 | 5.06 | 132.9 | 195.9 |

**2. Scalability:** `py scripts/scalability.py --clients N`

| Clients (localhost) | Connect time (s) | Avg ACK + delivery (ms) | Throughput (msg/s) |
|---|---|---|---|
| 10 | 0.126 | 24.3 | 308 |
| 20 | 0.176 | 54.6 | 315 |

**3. Near vs far from the router (Wi-Fi round-trip time):** from the laptop, `ping <phone-ip> -n 20` with the phone next to the router, then far from it. This measures the network path the chat runs on, not the chat app itself.

| Position (Wi-Fi) | Avg RTT (ms) | Min (ms) | Max (ms) |
|---|---|---|---|
| Near | 47 | 3 | 103 |
| Far | 67 | 19 | 105 |

**4. SQLite vs in-memory (additional feature):** run `$env:CHAT_STORAGE="memory"`, start the server, run `py scripts/protocol_compare.py --save results/memory-1.json`. Stop it, run `Remove-Item Env:CHAT_STORAGE`, restart and save `results/sqlite-1.json`. Check the dashboard's **Storage** line before each run. Use the JSON row of each file.

| Storage (localhost) | Avg ACK, JSON (ms) | Avg delivery, JSON (ms) | History after restart |
|---|---|---|---|
| In-memory | 0.75 | 0.99 | Lost |
| SQLite | 2.70 | 2.94 | Kept |
