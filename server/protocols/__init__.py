"""Application-layer protocols (wire formats) supported by the chat server.

The server works with plain Python dicts internally. A codec only decides how a
dict is written to, and read from, one WebSocket text frame. That keeps the
transport (main.py) independent of the message format, and lets a JSON client
and a text-protocol client chat with each other through the same server.

A client picks its protocol when it connects:
    ws://<server-ip>:8000/ws/<username>?protocol=json   (default)
    ws://<server-ip>:8000/ws/<username>?protocol=text
"""

from __future__ import annotations

from typing import Any, Protocol

from .json_codec import JsonCodec
from .text_codec import TextCodec


class Codec(Protocol):
    """Interface every application-layer protocol implements."""

    name: str

    def encode(self, frame: dict[str, Any]) -> str:
        """Turn a frame dict into the text sent on the socket."""
        ...

    def decode(self, raw: str) -> dict[str, Any]:
        """Parse socket text into a frame dict; raise ValueError if malformed."""
        ...


CODECS: dict[str, Codec] = {
    JsonCodec.name: JsonCodec(),
    TextCodec.name: TextCodec(),
}

DEFAULT_PROTOCOL = JsonCodec.name

__all__ = ["CODECS", "Codec", "DEFAULT_PROTOCOL", "JsonCodec", "TextCodec"]
