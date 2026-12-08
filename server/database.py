"""Additional feature: user accounts and persistent history in SQLite.

The chat server keeps its fast in-memory structures (main.py). This module
writes every stored message, room membership and account to a SQLite file
before the message is delivered, and loads it all back when the server starts,
so history survives a restart and any device that signs in gets all of it.

Storage mode (for the in-memory vs SQLite performance comparison):
    CHAT_STORAGE=sqlite   -> default, file chat.db in the project root
    CHAT_STORAGE=memory   -> no database file, history clears on restart
    CHAT_DB=path\\to.db    -> optional other database file

How main.py uses this module:
    on start:        stored, members = db.load(); seq continues from db.next_seq()
    new message:     db.save_message(message, recipients) before sending it out
    join/leave room: db.set_membership(room, username, True/False)

Accounts are stored here (salt + hash only); hashing and tokens live in
server/auth.py.
"""

from __future__ import annotations

import functools
import os
import secrets
import sqlite3
import threading
import time
from pathlib import Path
from typing import Any, Iterable

STORAGE = os.environ.get("CHAT_STORAGE", "sqlite").strip().lower()
if STORAGE not in ("sqlite", "memory"):
    # A typo must not silently fall back to one mode and ruin the comparison.
    raise ValueError(f"CHAT_STORAGE must be 'sqlite' or 'memory', not {STORAGE!r}")

DB_PATH = Path(os.environ.get("CHAT_DB", Path(__file__).resolve().parent.parent / "chat.db"))

SCHEMA = """
-- Server settings; holds the secret that signs login tokens (server/auth.py).
CREATE TABLE IF NOT EXISTS meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);

-- Accounts: only a random salt and a PBKDF2 hash, never the password.
CREATE TABLE IF NOT EXISTS users (
    username TEXT PRIMARY KEY,
    salt BLOB NOT NULL,
    password_hash BLOB NOT NULL,
    created_at REAL NOT NULL
);

-- Every message once. seq is the server's global order (used by sync).
-- UNIQUE (sender, id): a resent message with the same client id is a duplicate.
CREATE TABLE IF NOT EXISTS messages (
    seq INTEGER PRIMARY KEY,
    id TEXT NOT NULL,
    sender TEXT NOT NULL,
    recipient TEXT NOT NULL,
    room TEXT,
    text TEXT NOT NULL,
    ts REAL NOT NULL,
    kind TEXT NOT NULL,
    UNIQUE (sender, id)
);

-- Who may see each message: both people of a direct chat, or the room members
-- at the moment it was sent (someone who joins later does not get old messages).
CREATE TABLE IF NOT EXISTS message_recipients (
    seq INTEGER NOT NULL REFERENCES messages(seq),
    username TEXT NOT NULL,
    PRIMARY KEY (seq, username)
);

-- Room membership, kept while a member is offline.
CREATE TABLE IF NOT EXISTS room_members (
    room TEXT NOT NULL,
    username TEXT NOT NULL,
    PRIMARY KEY (room, username)
);
"""


def _locked(method):
    """Run a Database method while holding its lock (one SQLite call at a time)."""
    @functools.wraps(method)
    def wrapper(self, *args, **kwargs):
        with self.lock:
            return method(self, *args, **kwargs)
    return wrapper


class Database:
    """One SQLite connection shared by the whole server.

    In memory mode it is a temporary ":memory:" database: accounts work until
    the server restarts, and messages are not written at all.
    """

    def __init__(self) -> None:
        self.enabled = STORAGE == "sqlite"
        if self.enabled:
            DB_PATH.parent.mkdir(parents=True, exist_ok=True)
        # check_same_thread=False lets FastAPI call us from a worker thread too;
        # self.lock makes sure only one call uses the connection at a time.
        self.conn = sqlite3.connect(DB_PATH if self.enabled else ":memory:",
                                    check_same_thread=False)
        self.lock = threading.RLock()
        self.conn.row_factory = sqlite3.Row
        self.conn.execute("PRAGMA foreign_keys=ON")
        if self.enabled:
            # WAL: appends are fast and a crash never corrupts the file.
            # FULL: a message is on disk before its ACK, even after a power cut.
            self.conn.execute("PRAGMA journal_mode=WAL")
            self.conn.execute("PRAGMA synchronous=FULL")
        self.conn.executescript(SCHEMA)
        self.secret = self._load_secret()

    @property
    def description(self) -> str:
        """Which storage mode is running (shown on /stats and the dashboard)."""
        if self.enabled:
            return f"sqlite ({DB_PATH.name}); history survives restarts"
        return "in-memory; messages clear when the server restarts"

    # ---------- accounts (hashing and tokens: server/auth.py) ----------

    def _load_secret(self) -> bytes:
        """The token-signing secret; made once, so tokens survive a restart."""
        row = self.conn.execute("SELECT value FROM meta WHERE key = 'token_secret'").fetchone()
        if row:
            return bytes.fromhex(row["value"])
        secret = secrets.token_bytes(32)
        with self.conn:
            self.conn.execute("INSERT INTO meta VALUES ('token_secret', ?)", (secret.hex(),))
        return secret

    @_locked
    def user_exists(self, username: str) -> bool:
        """True if this username is registered."""
        return self.conn.execute(
            "SELECT 1 FROM users WHERE username = ?", (username,)).fetchone() is not None

    @_locked
    def count_users(self) -> int:
        """Number of registered accounts (for /stats)."""
        return self.conn.execute("SELECT COUNT(*) FROM users").fetchone()[0]

    @_locked
    def insert_user(self, username: str, salt: bytes, password_hash: bytes) -> bool:
        """Register a new account; False if the username is taken."""
        try:
            with self.conn:
                self.conn.execute("INSERT INTO users VALUES (?, ?, ?, ?)",
                                  (username, salt, password_hash, time.time()))
        except sqlite3.IntegrityError:
            return False
        return True

    @_locked
    def password_record(self, username: str) -> tuple[bytes, bytes] | None:
        """The stored (salt, hash) for a username, or None if not registered."""
        row = self.conn.execute(
            "SELECT salt, password_hash FROM users WHERE username = ?", (username,)).fetchone()
        return (row["salt"], row["password_hash"]) if row else None

    # ---------- messages and rooms ----------

    @_locked
    def save_message(self, message: dict[str, Any], recipients: Iterable[str]) -> bool:
        """Store a message and who receives it, in one transaction.

        Returns False (and stores nothing) if the same (sender, id) or seq is
        already stored, so a resend can never crash the connection.
        """
        if not self.enabled:
            return True
        try:
            with self.conn:  # commits both inserts together, or neither
                self.conn.execute(
                    "INSERT INTO messages VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                    (message["seq"], message["id"], message["from"], message["to"],
                     message.get("room"), message["text"], message["ts"], message["kind"]))
                self.conn.executemany("INSERT INTO message_recipients VALUES (?, ?)",
                                      [(message["seq"], name) for name in set(recipients)])
        except sqlite3.IntegrityError:
            return False
        return True

    @_locked
    def set_membership(self, room: str, username: str, member: bool) -> None:
        """Remember that a user joined (member=True) or left a room."""
        if not self.enabled:
            return
        with self.conn:
            if member:
                self.conn.execute("INSERT OR IGNORE INTO room_members VALUES (?, ?)", (room, username))
            else:
                self.conn.execute("DELETE FROM room_members WHERE room = ? AND username = ?",
                                  (room, username))

    @_locked
    def next_seq(self) -> int:
        """The seq the next new message should get (1 for an empty database).

        Call it once on start; after that main.py counts seq up itself (in
        memory mode nothing is saved, so this always returns 1).
        """
        return self.conn.execute("SELECT COALESCE(MAX(seq), 0) + 1 FROM messages").fetchone()[0]

    @_locked
    def load(self) -> tuple[list[tuple[dict[str, Any], list[str]]], list[tuple[str, str]]]:
        """Everything main.py needs to rebuild its memory on start.

        Returns (messages, memberships):
        - messages: (message dict, recipient usernames), ordered by seq. main.py
          puts each one back in its history and duplicate tables, so resends
          after a restart are still recognised.
        - memberships: (room, username) pairs.
        """
        recipients: dict[int, list[str]] = {}
        for row in self.conn.execute("SELECT seq, username FROM message_recipients"):
            recipients.setdefault(row["seq"], []).append(row["username"])
        stored = []
        for row in self.conn.execute("SELECT * FROM messages ORDER BY seq"):
            message = {"id": row["id"], "seq": row["seq"], "from": row["sender"],
                       "to": row["recipient"], "text": row["text"], "ts": row["ts"],
                       "kind": row["kind"]}
            if row["room"] is not None:
                message["room"] = row["room"]
            stored.append((message, recipients.get(row["seq"], [])))
        members = [(row["room"], row["username"])
                   for row in self.conn.execute("SELECT room, username FROM room_members")]
        return stored, members


# The one database the whole server shares.
db = Database()
