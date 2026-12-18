"""Multi-client TCP (SOCK_STREAM) chat server."""

from __future__ import annotations

import argparse
from dataclasses import dataclass, field
import json
import socket
import threading
import time
from typing import Any

from transport_helpers import (
    DEFAULT_CHAT_PORT,
    DEFAULT_HOST,
    encode_line,
    is_valid_name,
    normalize_name,
    recv_line,
)

MSG_JOIN = "JOIN"
MSG_LEAVE = "LEAVE"
MSG_CHAT = "CHAT"
MSG_DM = "DM"
MSG_USERS = "USERS"
MSG_PING = "PING"

STATUS_OK = "OK"
STATUS_BAD_REQUEST = "BAD_REQUEST"
STATUS_NOT_FOUND = "NOT_FOUND"
STATUS_UNSUPPORTED = "UNSUPPORTED"


@dataclass
class ChatPeer:
    """Represents a connected TCP chat client."""

    conn: socket.socket
    addr: tuple[str, int]
    name: str
    messages: int = 0
    send_lock: threading.Lock = field(default_factory=threading.Lock)

    def send_packet(self, payload: dict[str, Any]) -> bool:
        raw = encode_line(payload)
        with self.send_lock:
            try:
                self.conn.sendall(raw)
                return True
            except OSError:
                return False

    def to_dict(self) -> dict[str, Any]:
        return {
            "name": self.name,
            "endpoint": f"{self.addr[0]}:{self.addr[1]}",
            "messages": self.messages,
        }


def make_packet(
    *,
    msg_type: str,
    status: str = STATUS_OK,
    seq: int | None = None,
    sender: str = "server",
    message: str = "",
    data: dict[str, Any] | None = None,
    broadcast: bool = False,
) -> dict[str, Any]:
    packet: dict[str, Any] = {
        "type": msg_type,
        "status": status,
        "seq": seq,
        "sender": sender,
        "server_ts": time.time(),
        "broadcast": broadcast,
    }
    if message:
        packet["message"] = message
    if data is not None:
        packet["data"] = data
    return packet


def decode_chat_request(raw: bytes) -> tuple[dict[str, Any] | None, str | None]:
    """Decode a JSON or plain-text line received from a TCP chat client."""
    text = raw.decode("utf-8", errors="replace").strip()
    if not text:
        return None, "Empty chat command."

    if not text.startswith("{"):
        upper = text.upper()
        if upper == MSG_PING:
            return {"type": MSG_PING, "seq": 0, "payload": {}}, None
        if upper == MSG_USERS:
            return {"type": MSG_USERS, "seq": 0, "payload": {}}, None
        if upper == MSG_LEAVE:
            return {"type": MSG_LEAVE, "seq": 0, "payload": {}}, None
        if upper.startswith("JOIN "):
            name = text.split(maxsplit=1)[1].strip()
            return {"type": MSG_JOIN, "seq": 0, "sender": name, "payload": {"name": name}}, None
        return {"type": MSG_CHAT, "seq": 0, "payload": {"text": text}}, None

    try:
        data = json.loads(text)
    except json.JSONDecodeError as exc:
        return None, f"Malformed JSON line: {exc}"
    if not isinstance(data, dict):
        return None, "JSON request must be an object."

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

    return {
        "type": msg_type.strip().upper(),
        "seq": seq,
        "sender": normalize_name(sender) if sender else None,
        "payload": payload,
    }, None


class ChatServer:
    """Multi-threaded connection-oriented TCP Chat Server."""

    def __init__(
        self,
        host: str = DEFAULT_HOST,
        port: int = DEFAULT_CHAT_PORT,
        quiet: bool = False,
    ) -> None:
        self.host = host
        self.port = port
        self.quiet = quiet

        self._sock: socket.socket | None = None
        self._stop_event = threading.Event()
        self._accept_thread: threading.Thread | None = None
        self._lock = threading.Lock()
        self._peers: dict[socket.socket, ChatPeer] = {}
        self._log_lock = threading.Lock()

    def _log(self, msg: str) -> None:
        if self.quiet:
            return
        ts = time.strftime("%H:%M:%S")
        with self._log_lock:
            print(f"[{ts}] {msg}", flush=True)

    def start(self) -> None:
        """Bind the TCP listening socket and begin accepting chat clients."""
        if self._sock is not None:
            raise RuntimeError("Chat server is already running.")
        self._stop_event.clear()

        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        sock.bind((self.host, self.port))
        sock.listen(32)
        sock.settimeout(0.5)
        self._sock = sock
        self.port = sock.getsockname()[1]

        thread = threading.Thread(target=self._accept_loop, daemon=True)
        thread.start()
        self._accept_thread = thread
        self._log(f"TCP Chat server listening on {self.host}:{self.port} (SOCK_STREAM)")

    def stop(self) -> None:
        """Disconnect all clients and close the listening socket."""
        self._stop_event.set()
        sock = self._sock
        self._sock = None
        if sock is not None:
            try:
                sock.close()
            except OSError:
                pass

        with self._lock:
            peers = list(self._peers.values())
            self._peers.clear()
        for peer in peers:
            try:
                peer.conn.close()
            except OSError:
                pass

        if self._accept_thread is not None:
            self._accept_thread.join(timeout=2.0)
            self._accept_thread = None

    def __enter__(self) -> ChatServer:
        self.start()
        return self

    def __exit__(self, *_: object) -> None:
        self.stop()

    def _unique_name_locked(self, desired: str, exclude_sock: socket.socket) -> str:
        existing = {
            peer.name.lower()
            for sock, peer in self._peers.items()
            if sock is not exclude_sock
        }
        if desired.lower() not in existing:
            return desired
        suffix = 2
        while f"{desired}-{suffix}".lower() in existing:
            suffix += 1
        return f"{desired}-{suffix}"

    def _users_snapshot_locked(self) -> list[dict[str, Any]]:
        return sorted(
            (peer.to_dict() for peer in self._peers.values()),
            key=lambda item: item["name"].lower(),
        )

    def _other_peers_locked(self, sender_sock: socket.socket) -> list[ChatPeer]:
        return [peer for sock, peer in self._peers.items() if sock is not sender_sock]

    def _broadcast(self, peers: list[ChatPeer], packet: dict[str, Any]) -> int:
        sent = 0
        for peer in peers:
            if peer.send_packet(packet):
                sent += 1
        return sent

    def _accept_loop(self) -> None:
        assert self._sock is not None
        while not self._stop_event.is_set():
            try:
                conn, addr = self._sock.accept()
            except socket.timeout:
                continue
            except OSError:
                if self._stop_event.is_set():
                    break
                continue

            worker = threading.Thread(
                target=self._handle_client,
                args=(conn, addr),
                daemon=True,
            )
            worker.start()

    def _handle_client(self, conn: socket.socket, addr: tuple[str, int]) -> None:
        default_name = f"client-{addr[1]}"
        with self._lock:
            initial_name = self._unique_name_locked(default_name, conn)
            peer = ChatPeer(conn=conn, addr=addr, name=initial_name)
            self._peers[conn] = peer

        self._log(f"TCP {addr[0]}:{addr[1]} | Connected ({peer.name})")
        rx_buf = bytearray()
        announced_join = False
        graceful_leave = False

        with conn:
            conn.settimeout(1.0)
            while not self._stop_event.is_set():
                try:
                    raw_line = recv_line(conn, rx_buf)
                except socket.timeout:
                    continue
                except (OSError, ValueError):
                    break

                if raw_line is None:
                    break

                request, err = decode_chat_request(raw_line)
                if err or request is None:
                    peer.send_packet(
                        make_packet(
                            msg_type="ERROR",
                            status=STATUS_BAD_REQUEST,
                            message=err or "Invalid chat request.",
                        )
                    )
                    continue

                msg_type = request["type"]
                seq = request.get("seq", 0)
                payload = request.get("payload") or {}

                if msg_type == MSG_PING:
                    peer.send_packet(
                        make_packet(
                            msg_type="PONG",
                            status=STATUS_OK,
                            seq=seq,
                            message="pong",
                        )
                    )
                    continue

                if msg_type == MSG_USERS:
                    with self._lock:
                        users = self._users_snapshot_locked()
                    peer.send_packet(
                        make_packet(
                            msg_type=MSG_USERS,
                            status=STATUS_OK,
                            seq=seq,
                            message=f"{len(users)} connected user(s)",
                            data={"users": users, "user_count": len(users)},
                        )
                    )
                    continue

                if msg_type == MSG_JOIN:
                    desired = payload.get("name") or request.get("sender") or peer.name
                    if not isinstance(desired, str) or not is_valid_name(desired):
                        peer.send_packet(
                            make_packet(
                                msg_type=MSG_JOIN,
                                status=STATUS_BAD_REQUEST,
                                seq=seq,
                                message="Invalid name. Use 1-24 letters, digits, '_', '-', or '.'.",
                            )
                        )
                        continue

                    with self._lock:
                        old_name = peer.name
                        peer.name = self._unique_name_locked(normalize_name(desired), conn)
                        others = self._other_peers_locked(conn)
                        users = self._users_snapshot_locked()

                    if not announced_join:
                        notice = f"{peer.name} joined the chat"
                        announced_join = True
                    elif old_name != peer.name:
                        notice = f"{old_name} is now known as {peer.name}"
                    else:
                        notice = f"{peer.name} joined the chat"

                    delivered = self._broadcast(
                        others,
                        make_packet(
                            msg_type=MSG_JOIN,
                            sender=peer.name,
                            message=notice,
                            broadcast=True,
                        ),
                    )
                    peer.send_packet(
                        make_packet(
                            msg_type=MSG_JOIN,
                            seq=seq,
                            message=f"Joined chat as {peer.name}",
                            data={
                                "name": peer.name,
                                "users": users,
                                "user_count": len(users),
                                "delivered_to": delivered,
                            },
                        )
                    )
                    self._log(f"TCP {addr[0]}:{addr[1]} | JOIN '{peer.name}' (notified {delivered})")
                    continue

                if msg_type == MSG_CHAT:
                    text = payload.get("text")
                    if not isinstance(text, str) or not text.strip():
                        peer.send_packet(
                            make_packet(
                                msg_type=MSG_CHAT,
                                status=STATUS_BAD_REQUEST,
                                seq=seq,
                                message="Chat message cannot be empty.",
                            )
                        )
                        continue

                    clean_text = text.strip()
                    with self._lock:
                        peer.messages += 1
                        others = self._other_peers_locked(conn)
                    delivered = self._broadcast(
                        others,
                        make_packet(
                            msg_type=MSG_CHAT,
                            sender=peer.name,
                            message=clean_text,
                            broadcast=True,
                        ),
                    )
                    peer.send_packet(
                        make_packet(
                            msg_type=MSG_CHAT,
                            seq=seq,
                            sender=peer.name,
                            message=clean_text,
                            data={"delivered_to": delivered},
                        )
                    )
                    self._log(f"TCP {addr[0]}:{addr[1]} | CHAT {peer.name}: {clean_text!r} -> {delivered} peer(s)")
                    continue

                if msg_type == MSG_DM:
                    target_name = payload.get("to")
                    text = payload.get("text")
                    if (
                        not isinstance(target_name, str)
                        or not target_name.strip()
                        or not isinstance(text, str)
                        or not text.strip()
                    ):
                        peer.send_packet(
                            make_packet(
                                msg_type=MSG_DM,
                                status=STATUS_BAD_REQUEST,
                                seq=seq,
                                message="DM requires target username and non-empty message.",
                            )
                        )
                        continue

                    clean_target = normalize_name(target_name)
                    clean_text = text.strip()
                    with self._lock:
                        recipient = next(
                            (p for p in self._peers.values() if p.name.lower() == clean_target.lower()),
                            None,
                        )
                        if recipient is not None:
                            peer.messages += 1

                    if recipient is None:
                        peer.send_packet(
                            make_packet(
                                msg_type=MSG_DM,
                                status=STATUS_NOT_FOUND,
                                seq=seq,
                                message=f"User '{clean_target}' is not connected.",
                            )
                        )
                        continue

                    recipient.send_packet(
                        make_packet(
                            msg_type=MSG_DM,
                            sender=peer.name,
                            message=clean_text,
                            broadcast=True,
                            data={"to": recipient.name},
                        )
                    )
                    peer.send_packet(
                        make_packet(
                            msg_type=MSG_DM,
                            seq=seq,
                            sender=peer.name,
                            message=clean_text,
                            data={"to": recipient.name},
                        )
                    )
                    self._log(f"TCP {addr[0]}:{addr[1]} | DM {peer.name} -> {recipient.name}: {clean_text!r}")
                    continue

                if msg_type == MSG_LEAVE:
                    graceful_leave = True
                    peer.send_packet(
                        make_packet(
                            msg_type=MSG_LEAVE,
                            seq=seq,
                            message="Left the chat.",
                        )
                    )
                    break

                peer.send_packet(
                    make_packet(
                        msg_type=msg_type,
                        status=STATUS_UNSUPPORTED,
                        seq=seq,
                        message=f"Unsupported message type '{msg_type}'.",
                    )
                )

        with self._lock:
            removed = self._peers.pop(conn, None)
            remaining = list(self._peers.values())
        if removed is not None:
            if announced_join or graceful_leave:
                self._broadcast(
                    remaining,
                    make_packet(
                        msg_type=MSG_LEAVE,
                        sender=removed.name,
                        message=f"{removed.name} left the chat",
                        broadcast=True,
                    ),
                )
            self._log(f"TCP {addr[0]}:{addr[1]} | Disconnected ({removed.name})")


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Run the connection-oriented TCP Chat Server.")
    parser.add_argument("--host", default=DEFAULT_HOST, help="Bind IP address (default: 127.0.0.1)")
    parser.add_argument("--port", type=int, default=DEFAULT_CHAT_PORT, help="Bind TCP port (default: 9102)")
    parser.add_argument("--quiet", action="store_true", help="Suppress chat server logs")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    server = ChatServer(host=args.host, port=args.port, quiet=args.quiet)
    server.start()
    try:
        while True:
            time.sleep(0.5)
    except KeyboardInterrupt:
        print("\nShutting down TCP Chat server...")
    finally:
        server.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
