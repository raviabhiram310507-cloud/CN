"""Shared TCP framing, integrity checksums, and path-safety helpers for file/text transfer."""

from __future__ import annotations

import hashlib
import json
from pathlib import Path
import re
import socket
from typing import Any

DEFAULT_HOST = "127.0.0.1"
DEFAULT_PORT = 9204
CHUNK_SIZE = 65536
MAX_HEADER_BYTES = 65536

OP_LIST = "LIST"
OP_UPLOAD = "UPLOAD"
OP_DOWNLOAD = "DOWNLOAD"
OP_TEXT = "TEXT"
OP_PING = "PING"
OP_QUIT = "QUIT"

STATUS_OK = "OK"
STATUS_BAD_REQUEST = "BAD_REQUEST"
STATUS_NOT_FOUND = "NOT_FOUND"
STATUS_INTEGRITY_ERROR = "INTEGRITY_ERROR"
STATUS_UNSUPPORTED = "UNSUPPORTED"

_SAFE_NAME_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.\- ]{0,127}$")
_CLIENT_NAME_RE = re.compile(r"^[A-Za-z0-9_.-]{1,24}$")


def normalize_client_name(name: str) -> str:
    """Trim whitespace around a client identifier."""
    return name.strip()


def is_valid_client_name(name: str) -> bool:
    """Return True if *name* is 1-24 safe identifier characters."""
    return _CLIENT_NAME_RE.match(normalize_client_name(name)) is not None


def sanitize_filename(filename: str) -> str | None:
    """Validate and return a safe single-segment filename, or None if unsafe."""
    candidate = filename.strip()
    if not candidate or "/" in candidate or "\\" in candidate or ".." in candidate:
        return None
    if Path(candidate).name != candidate:
        return None
    if not _SAFE_NAME_RE.match(candidate):
        return None
    return candidate


def sha256_bytes(data: bytes) -> str:
    """Return the hex SHA-256 digest of *data*."""
    return hashlib.sha256(data).hexdigest()


def sha256_file(path: Path) -> str:
    """Return the hex SHA-256 digest of a file read in chunks."""
    digest = hashlib.sha256()
    with path.open("rb") as fh:
        while True:
            chunk = fh.read(CHUNK_SIZE)
            if not chunk:
                break
            digest.update(chunk)
    return digest.hexdigest()


def encode_header(payload: dict[str, Any]) -> bytes:
    """Encode a control header as newline-delimited UTF-8 JSON."""
    return (json.dumps(payload, separators=(",", ":")) + "\n").encode("utf-8")


def recv_header(sock: socket.socket, buffer: bytearray) -> dict[str, Any] | None:
    """Read one newline-delimited JSON header from a TCP socket.

    Preserves any trailing payload bytes in *buffer* so subsequent
    ``recv_exact`` calls read seamlessly from the stream.
    Returns ``None`` on clean EOF before any bytes are read.
    """
    while True:
        newline_idx = buffer.find(b"\n")
        if newline_idx != -1:
            raw_line = bytes(buffer[: newline_idx + 1])
            del buffer[: newline_idx + 1]
            text = raw_line.decode("utf-8", errors="replace").strip()
            if not text:
                raise ValueError("Empty header line received.")
            data = json.loads(text)
            if not isinstance(data, dict):
                raise ValueError("Header must be a JSON object.")
            return data

        if len(buffer) >= MAX_HEADER_BYTES:
            raise ValueError("TCP control header exceeded maximum allowed size.")

        chunk = sock.recv(CHUNK_SIZE)
        if not chunk:
            if not buffer:
                return None
            raise ConnectionError("TCP connection closed mid-header.")
        buffer.extend(chunk)


def recv_exact(sock: socket.socket, buffer: bytearray, total_bytes: int) -> bytes:
    """Read exactly *total_bytes* from *buffer* and *sock*."""
    if total_bytes < 0:
        raise ValueError("Byte length cannot be negative.")
    if total_bytes == 0:
        return b""

    out = bytearray()
    if buffer:
        take = min(len(buffer), total_bytes)
        out.extend(buffer[:take])
        del buffer[:take]

    while len(out) < total_bytes:
        chunk = sock.recv(min(CHUNK_SIZE, total_bytes - len(out)))
        if not chunk:
            raise ConnectionError(
                f"Unexpected EOF after receiving {len(out)} of {total_bytes} bytes."
            )
        out.extend(chunk)
    return bytes(out)


def stream_exact_to_file(
    sock: socket.socket,
    buffer: bytearray,
    total_bytes: int,
    dest_path: Path,
) -> str:
    """Stream exactly *total_bytes* into *dest_path* and return its SHA-256 hex digest."""
    if total_bytes < 0:
        raise ValueError("Byte length cannot be negative.")

    digest = hashlib.sha256()
    remaining = total_bytes
    with dest_path.open("wb") as fh:
        if buffer and remaining > 0:
            take = min(len(buffer), remaining)
            piece = bytes(buffer[:take])
            del buffer[:take]
            fh.write(piece)
            digest.update(piece)
            remaining -= take

        while remaining > 0:
            chunk = sock.recv(min(CHUNK_SIZE, remaining))
            if not chunk:
                raise ConnectionError(
                    f"Unexpected EOF with {remaining} bytes remaining for '{dest_path.name}'."
                )
            fh.write(chunk)
            digest.update(chunk)
            remaining -= len(chunk)
    return digest.hexdigest()


def stream_file_to_socket(sock: socket.socket, src_path: Path) -> int:
    """Stream the contents of *src_path* over *sock* in chunks and return bytes sent."""
    sent = 0
    with src_path.open("rb") as fh:
        while True:
            chunk = fh.read(CHUNK_SIZE)
            if not chunk:
                break
            sock.sendall(chunk)
            sent += len(chunk)
    return sent
