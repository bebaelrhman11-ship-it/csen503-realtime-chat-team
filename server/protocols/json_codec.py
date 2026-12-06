"""Protocol 1: JSON frames.

Each WebSocket text frame holds exactly one JSON object, for example
    {"type":"chat","id":"device-123","to":"Mona","text":"Hello"}
The full frame contract is in the README.
"""

from __future__ import annotations

import json
from typing import Any


class JsonCodec:
    name = "json"

    def encode(self, frame: dict[str, Any]) -> str:
        # Compact separators and raw UTF-8 keep frames small (Arabic stays readable).
        return json.dumps(frame, ensure_ascii=False, separators=(",", ":"))

    def decode(self, raw: str) -> dict[str, Any]:
        try:
            data = json.loads(raw)
        except json.JSONDecodeError as error:
            raise ValueError("frame must contain valid JSON") from error
        if not isinstance(data, dict):
            raise ValueError("frame must be a JSON object")
        return data
