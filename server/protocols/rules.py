"""Message format rules shared by both protocols: size limits and the checks
on usernames, room names and message IDs. A frame that breaks a rule gets an
`error` frame back and is never stored.
"""

from __future__ import annotations

import re

MAX_FRAME_BYTES = 16_384
MAX_TEXT_LENGTH = 2_000
MAX_USERNAME_LENGTH = 32
MAX_ROOM_LENGTH = 48
MAX_MESSAGE_ID_LENGTH = 128
LABEL_PATTERN = re.compile(r"^[\w.-]+$", re.UNICODE)  # letters, digits, _ . -


def valid_label(value: object, limit: int) -> bool:
    """A username or room name: 1..limit letters, digits, dots, _ or -."""
    return (
        isinstance(value, str)
        and 1 <= len(value) <= limit
        and value == value.strip()
        and LABEL_PATTERN.fullmatch(value) is not None
    )


def valid_message_id(value: object) -> bool:
    """A client-made message id: a non-empty string of at most 128 characters."""
    return (
        isinstance(value, str)
        and 1 <= len(value) <= MAX_MESSAGE_ID_LENGTH
        and value == value.strip()
    )


def valid_text(value: object) -> bool:
    """Chat text: 1..2000 characters, not only spaces."""
    return isinstance(value, str) and bool(value.strip()) and len(value) <= MAX_TEXT_LENGTH
