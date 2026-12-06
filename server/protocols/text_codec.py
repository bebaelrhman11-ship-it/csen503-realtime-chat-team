"""Protocol 2: TXT1, a custom line-based text protocol.

Frame layout (one WebSocket text frame):

    TXT1 <type>            <- header line: protocol version + frame type
    key=value              <- zero or more header fields, one per line
                           <- empty line starts a message record
    key=value              <- fields of one stored message
    ...

Rules
- Lines end with "\\n". Blocks are separated by one empty line.
- Block 0 is the header. Every later block is one message record.
- Values are percent-encoded UTF-8 (like URL query values), so a value can
  safely contain "=", newlines or Arabic text. Keys are lowercase ASCII.
- List fields (online, members, rooms) are comma-separated, each item
  percent-encoded. An empty list is an empty value.
- Number fields: seq and after are integers, ts is a float.
- A "history" frame carries N records as its message list. Any other frame
  with a record (ack, chat, group_chat) carries exactly one message.

Example: a direct message from the client
    TXT1 chat
    id=device-123
    to=Mona
    text=Hello%20there

Example: the server delivering it
    TXT1 chat

    id=device-123
    seq=7
    from=Ali
    to=Mona
    text=Hello%20there
    ts=1765000000.25
    kind=direct
"""

from __future__ import annotations

import re
from typing import Any
from urllib.parse import quote, unquote

VERSION = "TXT1"
LIST_FIELDS = {"online", "members", "rooms"}
INT_FIELDS = {"seq", "after"}
FLOAT_FIELDS = {"ts"}
RECORD_LIST_TYPES = {"history"}  # frames whose records form a list
KEY_PATTERN = re.compile(r"^[a-z_]+$")


def _encode_value(key: str, value: Any) -> str:
    if key in LIST_FIELDS:
        return ",".join(quote(str(item), safe="") for item in value)
    if isinstance(value, bool):
        return "1" if value else "0"
    return quote(str(value), safe="")


def _decode_value(key: str, text: str) -> Any:
    if key in LIST_FIELDS:
        return [unquote(item) for item in text.split(",")] if text else []
    value = unquote(text)
    try:
        if key in INT_FIELDS:
            return int(value)
        if key in FLOAT_FIELDS:
            return float(value)
    except ValueError as error:
        raise ValueError(f"field {key} must be a number") from error
    return value


def _encode_block(fields: dict[str, Any]) -> list[str]:
    return [f"{key}={_encode_value(key, value)}"
            for key, value in fields.items() if value is not None]


def _decode_block(lines: list[str]) -> dict[str, Any]:
    fields: dict[str, Any] = {}
    for line in lines:
        key, sep, text = line.partition("=")
        if not sep or not KEY_PATTERN.fullmatch(key):
            raise ValueError(f"bad TXT1 line: {line[:40]!r}")
        if key in fields:
            raise ValueError(f"duplicate TXT1 field: {key}")
        fields[key] = _decode_value(key, text)
    return fields


class TextCodec:
    name = "text"

    def encode(self, frame: dict[str, Any]) -> str:
        header = {k: v for k, v in frame.items() if k not in ("type", "message", "messages")}
        if "messages" in frame:
            records = frame["messages"]
        elif "message" in frame:
            records = [frame["message"]]
        else:
            records = []

        blocks = [[f"{VERSION} {frame['type']}", *_encode_block(header)]]
        blocks += [_encode_block(record) for record in records]
        return "\n\n".join("\n".join(block) for block in blocks)

    def decode(self, raw: str) -> dict[str, Any]:
        blocks = raw.replace("\r\n", "\n").strip("\n").split("\n\n")
        header_lines = blocks[0].split("\n")
        version, _, kind = header_lines[0].partition(" ")
        if version != VERSION or not kind.strip():
            raise ValueError("frame must start with 'TXT1 <type>'")

        frame: dict[str, Any] = {"type": kind.strip()}
        frame.update(_decode_block(header_lines[1:]))
        records = [_decode_block(block.split("\n")) for block in blocks[1:]]
        if frame["type"] in RECORD_LIST_TYPES:
            frame["messages"] = records
        elif len(records) == 1:
            frame["message"] = records[0]
        elif records:
            raise ValueError("only history frames may carry several messages")
        return frame
