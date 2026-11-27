"""Shared DNS application protocol, validation, and framing helpers."""

from __future__ import annotations

import json
import random
import re
import socket
from typing import Any

DEFAULT_HOST = "127.0.0.1"
DEFAULT_PORT = 8053
BUFFER_SIZE = 4096

SUPPORTED_RECORD_TYPES = ("A", "AAAA", "CNAME", "ANY")

STATUS_NOERROR = "NOERROR"
STATUS_NXDOMAIN = "NXDOMAIN"
STATUS_FORMERR = "FORMERR"
STATUS_SERVFAIL = "SERVFAIL"
STATUS_NOTIMP = "NOTIMP"

_LABEL_RE = re.compile(r"^[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?$")


def normalize_domain(domain: str) -> str:
    """Normalize a domain name by trimming whitespace/trailing dots and lowercasing."""
    return domain.strip().rstrip(".").lower()


def is_valid_domain(domain: str) -> bool:
    """Return True if *domain* is a syntactically valid hostname."""
    normalized = normalize_domain(domain)
    if not normalized or len(normalized) > 253:
        return False
    labels = normalized.split(".")
    return all(_LABEL_RE.match(label) is not None for label in labels)


def build_query(
    domain: str,
    record_type: str = "A",
    query_id: int | None = None,
) -> dict[str, Any]:
    """Construct a structured DNS query payload."""
    return {
        "id": query_id if query_id is not None else random.randint(1000, 65535),
        "domain": normalize_domain(domain),
        "record_type": record_type.strip().upper(),
    }


def build_response(
    *,
    query_id: int | None,
    domain: str,
    record_type: str,
    status: str,
    answers: list[str] | None = None,
    records: dict[str, list[str]] | None = None,
    cname_chain: list[str] | None = None,
    ttl: int = 0,
    source: str = "NONE",
    error: str | None = None,
) -> dict[str, Any]:
    """Construct a structured DNS response payload."""
    payload: dict[str, Any] = {
        "id": query_id,
        "domain": domain,
        "record_type": record_type,
        "status": status,
        "answers": answers if answers is not None else [],
        "ttl": ttl,
        "source": source,
    }
    if records is not None:
        payload["records"] = records
    if cname_chain:
        payload["cname_chain"] = cname_chain
    if error:
        payload["error"] = error
    return payload


def encode_message(payload: dict[str, Any]) -> bytes:
    """Serialize a protocol payload as newline-delimited UTF-8 JSON."""
    return (json.dumps(payload, separators=(",", ":")) + "\n").encode("utf-8")


def decode_response(raw: bytes) -> dict[str, Any]:
    """Decode a JSON response message received from the DNS server."""
    text = raw.decode("utf-8", errors="replace").strip()
    if not text:
        raise ValueError("Empty response received from server.")
    data = json.loads(text)
    if not isinstance(data, dict):
        raise ValueError("Response payload must be a JSON object.")
    return data


def decode_request(raw: bytes) -> tuple[dict[str, Any] | None, str | None]:
    """Parse an incoming client request.

    Supports both structured JSON payloads (``{"domain": "...", "record_type": "A"}``)
    and plain-text queries (``"example.com"`` or ``"example.com AAAA"``).
    """
    text = raw.decode("utf-8", errors="replace").strip()
    if not text:
        return None, "Empty DNS query."

    if text.startswith("{"):
        try:
            data = json.loads(text)
        except json.JSONDecodeError as exc:
            return None, f"Malformed JSON query: {exc}"
        if not isinstance(data, dict):
            return None, "JSON query must be an object."
        domain = data.get("domain")
        if not isinstance(domain, str) or not domain.strip():
            return None, "Missing or invalid 'domain' field."
        record_type = data.get("record_type", "A")
        if not isinstance(record_type, str) or not record_type.strip():
            return None, "Invalid 'record_type' field."
        query_id = data.get("id")
        if query_id is not None and not isinstance(query_id, int):
            return None, "Field 'id' must be an integer."
        return {
            "id": query_id,
            "domain": normalize_domain(domain),
            "record_type": record_type.strip().upper(),
        }, None

    parts = text.split()
    if len(parts) > 2:
        return None, "Plain-text query must be '<domain>' or '<domain> <record_type>'."
    domain = normalize_domain(parts[0])
    record_type = parts[1].strip().upper() if len(parts) == 2 else "A"
    return {
        "id": None,
        "domain": domain,
        "record_type": record_type,
    }, None


def recv_line(sock: socket.socket, max_bytes: int = 65536) -> bytes:
    """Read a single newline-terminated message from a TCP socket."""
    chunks: list[bytes] = []
    total = 0
    while total < max_bytes:
        chunk = sock.recv(BUFFER_SIZE)
        if not chunk:
            break
        newline_idx = chunk.find(b"\n")
        if newline_idx != -1:
            chunks.append(chunk[: newline_idx + 1])
            break
        chunks.append(chunk)
        total += len(chunk)
    return b"".join(chunks)
