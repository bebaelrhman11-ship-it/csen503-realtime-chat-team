"""Additional feature: registration and login helpers.

- Passwords are never stored: only a random 16-byte salt and a PBKDF2-SHA256
  hash (200,000 rounds). The slow hash makes guessing passwords expensive.
- After login the server hands out a token "<issued>.<signature>", where the
  signature is HMAC-SHA256(secret, "<username>.<issued>"). The client passes it
  as ?token=... when it opens the WebSocket; the server checks it without any
  lookup. The secret itself is kept in the database (server/database.py).
- POST /api/register and POST /api/login are defined here; main.py asks
  may_connect() before it lets a WebSocket in.
"""

from __future__ import annotations

import asyncio
import hashlib
import hmac
import secrets
import time

from fastapi import APIRouter, HTTPException
from pydantic import BaseModel

from .database import db
from .protocols.rules import MAX_USERNAME_LENGTH, valid_label

PBKDF2_ROUNDS = 200_000
TOKEN_LIFETIME_S = 7 * 24 * 3600
MIN_PASSWORD = 6
MAX_PASSWORD = 128


def _hash(password: str, salt: bytes) -> bytes:
    return hashlib.pbkdf2_hmac("sha256", password.encode("utf-8"), salt, PBKDF2_ROUNDS)


# Hashing takes ~0.1 s on purpose, so the endpoints below run it in a worker thread.
def new_password_hash(password: str) -> tuple[bytes, bytes]:
    """A fresh salt and the password's hash, ready to store."""
    salt = secrets.token_bytes(16)
    return salt, _hash(password, salt)


def verify_password(password: str, record: tuple[bytes, bytes] | None) -> bool:
    """True if the password matches the stored (salt, hash) record."""
    if record is None:
        _hash(password, b"timing-equalizer")  # same work whether or not the user exists
        return False
    salt, expected = record
    return hmac.compare_digest(_hash(password, salt), expected)


def _sign(secret: bytes, username: str, issued: str) -> str:
    return hmac.new(secret, f"{username}.{issued}".encode(), hashlib.sha256).hexdigest()


def make_token(secret: bytes, username: str) -> str:
    issued = str(int(time.time()))
    return f"{issued}.{_sign(secret, username, issued)}"


def check_token(secret: bytes, username: str, token: str | None) -> bool:
    """True if the token was made for this username and has not expired."""
    if not token or "." not in token:
        return False
    issued, signature = token.split(".", 1)
    if not issued.isdigit() or time.time() - int(issued) > TOKEN_LIFETIME_S:
        return False
    return hmac.compare_digest(_sign(secret, username, issued), signature)


# ---------- HTTP endpoints and the WebSocket check ----------

router = APIRouter(prefix="/api")


class Credentials(BaseModel):
    username: str
    password: str


def _check_shape(body: Credentials) -> None:
    if not valid_label(body.username, MAX_USERNAME_LENGTH):
        raise HTTPException(400, "username must use 1-32 letters, digits, dots, underscores or hyphens")
    if not MIN_PASSWORD <= len(body.password) <= MAX_PASSWORD:
        raise HTTPException(400, f"password must be {MIN_PASSWORD}-{MAX_PASSWORD} characters")


@router.post("/register")
async def register(body: Credentials) -> dict[str, str]:
    _check_shape(body)
    if db.user_exists(body.username):
        raise HTTPException(409, "this username is already registered")
    # The hash is slow on purpose; a worker thread keeps chats flowing meanwhile.
    salt, password_hash = await asyncio.to_thread(new_password_hash, body.password)
    if not db.insert_user(body.username, salt, password_hash):
        raise HTTPException(409, "this username is already registered")
    return {"username": body.username, "token": make_token(db.secret, body.username)}


@router.post("/login")
async def login(body: Credentials) -> dict[str, str]:
    _check_shape(body)
    record = db.password_record(body.username)
    if not await asyncio.to_thread(verify_password, body.password, record):
        raise HTTPException(401, "wrong username or password")
    return {"username": body.username, "token": make_token(db.secret, body.username)}


def may_connect(username: str, token: str | None) -> bool:
    """Registered names need their token; unregistered names join as guests."""
    return not db.user_exists(username) or check_token(db.secret, username, token)
