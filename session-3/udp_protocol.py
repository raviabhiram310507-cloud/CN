"""Shared UDP real-time messaging and gaming protocol helpers."""

from __future__ import annotations

import json
import re
import time
from typing import Any

DEFAULT_HOST = "127.0.0.1"
DEFAULT_PORT = 9053
BUFFER_SIZE = 4096

MSG_JOIN = "JOIN"
MSG_LEAVE = "LEAVE"
MSG_CHAT = "CHAT"
MSG_MOVE = "MOVE"
MSG_PING = "PING"
MSG_STATE = "STATE"

SUPPORTED_MESSAGE_TYPES = (
    MSG_JOIN,
    MSG_LEAVE,
    MSG_CHAT,
    MSG_MOVE,
    MSG_PING,
    MSG_STATE,
)

STATUS_OK = "OK"
STATUS_BAD_REQUEST = "BAD_REQUEST"
STATUS_NOT_JOINED = "NOT_JOINED"
STATUS_UNSUPPORTED = "UNSUPPORTED"

DIRECTION_DELTAS: dict[str, tuple[int, int]] = {
    "UP": (0, 1),
    "NORTH": (0, 1),
    "N": (0, 1),
    "W": (0, 1),
    "DOWN": (0, -1),
    "SOUTH": (0, -1),
    "S": (0, -1),
    "LEFT": (-1, 0),
    "WEST": (-1, 0),
    "A": (-1, 0),
    "RIGHT": (1, 0),
    "EAST": (1, 0),
    "D": (1, 0),
}

_NAME_RE = re.compile(r"^[A-Za-z0-9_.-]{1,24}$")


def normalize_name(name: str) -> str:
    """Trim whitespace around a player/client name."""
    return name.strip()


def is_valid_name(name: str) -> bool:
    """Return True if *name* is a valid client identifier (1-24 safe chars)."""
    return _NAME_RE.match(normalize_name(name)) is not None


def parse_move_args(args: str) -> tuple[int, int] | None:
    """Parse movement arguments such as ``'up'``, ``'right'``, or ``'2 -1'``."""
    tokens = args.strip().split()
    if not tokens:
        return None
    if len(tokens) == 1:
        return DIRECTION_DELTAS.get(tokens[0].upper())
    if len(tokens) == 2:
        try:
            dx = int(tokens[0])
            dy = int(tokens[1])
        except ValueError:
            return None
        if abs(dx) > 100 or abs(dy) > 100:
            return None
        return (dx, dy)
    return None


def build_packet(
    msg_type: str,
    *,
    seq: int = 1,
    sender: str | None = None,
    payload: dict[str, Any] | None = None,
    client_ts: float | None = None,
) -> dict[str, Any]:
    """Construct a structured client-to-server UDP datagram payload."""
    packet: dict[str, Any] = {
        "type": msg_type.strip().upper(),
        "seq": seq,
        "client_ts": client_ts if client_ts is not None else time.time(),
    }
    if sender:
        packet["sender"] = normalize_name(sender)
    if payload:
        packet["payload"] = payload
    return packet


def build_response(
    *,
    msg_type: str,
    status: str = STATUS_OK,
    seq: int | None = None,
    sender: str = "server",
    message: str = "",
    data: dict[str, Any] | None = None,
    broadcast: bool = False,
    client_ts: float | None = None,
) -> dict[str, Any]:
    """Construct a structured server-to-client UDP datagram payload."""
    packet: dict[str, Any] = {
        "type": msg_type.strip().upper(),
        "status": status,
        "seq": seq,
        "sender": sender,
        "server_ts": time.time(),
        "broadcast": broadcast,
    }
    if client_ts is not None:
        packet["client_ts"] = client_ts
    if message:
        packet["message"] = message
    if data is not None:
        packet["data"] = data
    return packet


def encode_datagram(packet: dict[str, Any]) -> bytes:
    """Serialize a protocol dictionary to UTF-8 JSON bytes for UDP transmission."""
    return json.dumps(packet, separators=(",", ":")).encode("utf-8")


def decode_response(raw: bytes) -> dict[str, Any]:
    """Decode a JSON datagram received from the UDP server."""
    text = raw.decode("utf-8", errors="replace").strip()
    if not text:
        raise ValueError("Empty UDP datagram received from server.")
    data = json.loads(text)
    if not isinstance(data, dict):
        raise ValueError("UDP response payload must be a JSON object.")
    return data


def _decode_plaintext_request(text: str) -> tuple[dict[str, Any] | None, str | None]:
    parts = text.split(maxsplit=1)
    head = parts[0].upper()
    rest = parts[1].strip() if len(parts) > 1 else ""

    if head in (MSG_JOIN, MSG_LEAVE, MSG_PING, MSG_STATE):
        payload: dict[str, Any] = {}
        sender = normalize_name(rest) if head == MSG_JOIN and rest else None
        return build_packet(head, seq=0, sender=sender, payload=payload), None

    if head == MSG_MOVE:
        delta = parse_move_args(rest)
        if delta is None:
            return None, "MOVE requires a direction (up/down/left/right) or '<dx> <dy>'."
        return build_packet(MSG_MOVE, seq=0, payload={"dx": delta[0], "dy": delta[1]}), None

    if head == MSG_CHAT:
        if not rest:
            return None, "CHAT requires a non-empty message."
        return build_packet(MSG_CHAT, seq=0, payload={"text": rest}), None

    # Unprefixed plain text is treated as a real-time chat message.
    return build_packet(MSG_CHAT, seq=0, payload={"text": text}), None


def decode_request(raw: bytes) -> tuple[dict[str, Any] | None, str | None]:
    """Parse an incoming UDP client datagram.

    Supports both structured JSON packets and plain-text commands such as
    ``"JOIN client1"``, ``"MOVE right"``, ``"PING"``, or plain chat text.
    """
    text = raw.decode("utf-8", errors="replace").strip()
    if not text:
        return None, "Empty UDP datagram."

    if not text.startswith("{"):
        return _decode_plaintext_request(text)

    try:
        data = json.loads(text)
    except json.JSONDecodeError as exc:
        return None, f"Malformed JSON datagram: {exc}"

    if not isinstance(data, dict):
        return None, "JSON datagram must be an object."

    msg_type = data.get("type")
    if not isinstance(msg_type, str) or not msg_type.strip():
        return None, "Missing or invalid 'type' field."

    seq = data.get("seq", 0)
    if not isinstance(seq, int):
        return None, "Field 'seq' must be an integer."

    sender = data.get("sender")
    if sender is not None and not isinstance(sender, str):
        return None, "Field 'sender' must be a string."

    payload = data.get("payload") or {}
    if not isinstance(payload, dict):
        return None, "Field 'payload' must be a JSON object."

    client_ts = data.get("client_ts")
    if client_ts is not None and not isinstance(client_ts, (int, float)):
        return None, "Field 'client_ts' must be numeric."

    return {
        "type": msg_type.strip().upper(),
        "seq": seq,
        "sender": normalize_name(sender) if sender else None,
        "payload": payload,
        "client_ts": float(client_ts) if client_ts is not None else None,
    }, None
