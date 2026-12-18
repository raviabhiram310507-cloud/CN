"""Shared transport-layer framing, protocol encoding, and validation helpers."""

from __future__ import annotations

import json
import re
import socket
from typing import Any

DEFAULT_HOST = "127.0.0.1"
DEFAULT_ECHO_PORT = 9101
DEFAULT_CHAT_PORT = 9102
BUFFER_SIZE = 4096

_NAME_RE = re.compile(r"^[A-Za-z0-9_.-]{1,24}$")


def normalize_name(name: str) -> str:
    """Trim whitespace around a client identifier."""
    return name.strip()


def is_valid_name(name: str) -> bool:
    """Return True if *name* is 1-24 safe identifier characters."""
    return _NAME_RE.match(normalize_name(name)) is not None


def encode_line(payload: dict[str, Any]) -> bytes:
    """Serialize a dictionary as newline-delimited UTF-8 JSON."""
    return (json.dumps(payload, separators=(",", ":")) + "\n").encode("utf-8")


def decode_line(raw: bytes) -> dict[str, Any]:
    """Decode a newline-delimited JSON object from bytes."""
    text = raw.decode("utf-8", errors="replace").strip()
    if not text:
        raise ValueError("Empty message received.")
    data = json.loads(text)
    if not isinstance(data, dict):
        raise ValueError("Message payload must be a JSON object.")
    return data


def recv_line(sock: socket.socket, buffer: bytearray, max_bytes: int = 65536) -> bytes | None:
    """Read one newline-terminated message from a TCP stream socket.

    Uses *buffer* to preserve any extra bytes belonging to subsequent messages.
    Returns ``None`` on clean EOF when *buffer* is empty.
    """
    while True:
        newline_idx = buffer.find(b"\n")
        if newline_idx != -1:
            line = bytes(buffer[: newline_idx + 1])
            del buffer[: newline_idx + 1]
            return line

        if len(buffer) >= max_bytes:
            raise ValueError("Incoming TCP line exceeded maximum allowed size.")

        chunk = sock.recv(BUFFER_SIZE)
        if not chunk:
            if not buffer:
                return None
            line = bytes(buffer)
            buffer.clear()
            return line
        buffer.extend(chunk)
