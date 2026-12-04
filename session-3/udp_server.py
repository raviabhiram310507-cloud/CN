"""Connectionless UDP server for real-time messaging and multiplayer game state."""

from __future__ import annotations

import argparse
from collections import deque
from dataclasses import dataclass
import socket
import threading
import time
from typing import Any

from udp_protocol import (
    BUFFER_SIZE,
    DEFAULT_HOST,
    DEFAULT_PORT,
    MSG_CHAT,
    MSG_JOIN,
    MSG_LEAVE,
    MSG_MOVE,
    MSG_PING,
    MSG_STATE,
    STATUS_BAD_REQUEST,
    STATUS_OK,
    STATUS_UNSUPPORTED,
    build_response,
    decode_request,
    encode_datagram,
    is_valid_name,
    normalize_name,
    parse_move_args,
)

Address = tuple[str, int]


@dataclass
class ClientSession:
    """State tracked for an active connectionless UDP client endpoint."""

    name: str
    addr: Address
    x: int = 0
    y: int = 0
    moves: int = 0
    messages: int = 0
    joined_at: float = 0.0
    last_seen: float = 0.0

    def to_dict(self) -> dict[str, Any]:
        return {
            "name": self.name,
            "endpoint": f"{self.addr[0]}:{self.addr[1]}",
            "x": self.x,
            "y": self.y,
            "moves": self.moves,
            "messages": self.messages,
        }


class ArenaHub:
    """Thread-safe shared state for real-time chat and 2D player positions."""

    def __init__(self, *, idle_timeout: float = 120.0, arena_limit: int = 20) -> None:
        self.idle_timeout = idle_timeout
        self.arena_limit = arena_limit
        self._lock = threading.Lock()
        self._clients: dict[Address, ClientSession] = {}
        self._history: deque[dict[str, Any]] = deque(maxlen=20)
        self._total_packets = 0

    def _prune_stale_locked(self, now: float) -> list[ClientSession]:
        if self.idle_timeout <= 0:
            return []
        expired_addrs = [
            addr
            for addr, session in self._clients.items()
            if (now - session.last_seen) > self.idle_timeout
        ]
        removed: list[ClientSession] = []
        for addr in expired_addrs:
            removed.append(self._clients.pop(addr))
        return removed

    def _default_name(self, addr: Address) -> str:
        return f"player-{addr[1]}"

    def _ensure_session_locked(
        self,
        addr: Address,
        requested_name: str | None,
        now: float,
    ) -> tuple[ClientSession, bool]:
        session = self._clients.get(addr)
        if session is not None:
            session.last_seen = now
            if requested_name and is_valid_name(requested_name):
                session.name = normalize_name(requested_name)
            return session, False

        name = (
            normalize_name(requested_name)
            if requested_name and is_valid_name(requested_name)
            else self._default_name(addr)
        )
        session = ClientSession(
            name=name,
            addr=addr,
            joined_at=now,
            last_seen=now,
        )
        self._clients[addr] = session
        return session, True

    def _snapshot_locked(self) -> dict[str, Any]:
        players = sorted(
            (session.to_dict() for session in self._clients.values()),
            key=lambda item: item["name"].lower(),
        )
        return {
            "player_count": len(players),
            "players": players,
            "recent_messages": list(self._history),
            "arena_limit": self.arena_limit,
            "total_packets": self._total_packets,
        }

    def _other_addrs_locked(self, sender_addr: Address) -> list[Address]:
        return [addr for addr in self._clients if addr != sender_addr]

    def prune_stale(self) -> list[ClientSession]:
        """Remove sessions that have been idle longer than ``idle_timeout``."""
        now = time.monotonic()
        with self._lock:
            return self._prune_stale_locked(now)

    def handle_packet(
        self,
        addr: Address,
        request: dict[str, Any],
    ) -> tuple[dict[str, Any], list[tuple[Address, dict[str, Any]]], str]:
        """Process a decoded UDP request.

        Returns ``(reply_packet, broadcasts, log_summary)`` where ``broadcasts``
        is a list of ``(target_addr, packet)`` pairs to send over UDP.
        """
        now = time.monotonic()
        msg_type = request["type"]
        seq = request.get("seq", 0)
        client_ts = request.get("client_ts")
        sender_hint = request.get("sender")
        payload = request.get("payload") or {}

        with self._lock:
            self._total_packets += 1
            self._prune_stale_locked(now)

            if msg_type == MSG_PING:
                if addr in self._clients:
                    self._clients[addr].last_seen = now
                reply = build_response(
                    msg_type="PONG",
                    status=STATUS_OK,
                    seq=seq,
                    message="pong",
                    client_ts=client_ts,
                    data={
                        "player_count": len(self._clients),
                        "total_packets": self._total_packets,
                    },
                )
                return reply, [], f"PING seq={seq} -> PONG"

            if msg_type == MSG_STATE:
                if addr in self._clients:
                    self._clients[addr].last_seen = now
                snapshot = self._snapshot_locked()
                reply = build_response(
                    msg_type=MSG_STATE,
                    status=STATUS_OK,
                    seq=seq,
                    message=f"{snapshot['player_count']} active client(s)",
                    client_ts=client_ts,
                    data=snapshot,
                )
                return reply, [], f"STATE -> {snapshot['player_count']} player(s)"

            if msg_type == MSG_JOIN:
                raw_name = payload.get("name") or sender_hint or self._default_name(addr)
                if not isinstance(raw_name, str) or not is_valid_name(raw_name):
                    reply = build_response(
                        msg_type=MSG_JOIN,
                        status=STATUS_BAD_REQUEST,
                        seq=seq,
                        client_ts=client_ts,
                        message="Invalid player name. Use 1-24 letters, digits, '_', '-', or '.'.",
                    )
                    return reply, [], "JOIN -> BAD_REQUEST (invalid name)"

                existing = self._clients.get(addr)
                old_name = existing.name if existing else None
                session, created = self._ensure_session_locked(addr, raw_name, now)
                others = self._other_addrs_locked(addr)
                if created:
                    notice = f"{session.name} joined the arena at ({session.x}, {session.y})"
                elif old_name and old_name != session.name:
                    notice = f"{old_name} is now known as {session.name}"
                else:
                    notice = f"{session.name} reconnected at ({session.x}, {session.y})"

                self._history.append({"event": "SYSTEM", "sender": session.name, "text": notice})
                broadcasts = [
                    (
                        target,
                        build_response(
                            msg_type=MSG_JOIN,
                            status=STATUS_OK,
                            sender=session.name,
                            message=notice,
                            broadcast=True,
                            data={"player": session.to_dict()},
                        ),
                    )
                    for target in others
                ]
                reply = build_response(
                    msg_type=MSG_JOIN,
                    status=STATUS_OK,
                    seq=seq,
                    client_ts=client_ts,
                    message=f"Joined as {session.name} at ({session.x}, {session.y})",
                    data={
                        "player": session.to_dict(),
                        "delivered_to": len(broadcasts),
                        **self._snapshot_locked(),
                    },
                )
                return reply, broadcasts, f"JOIN '{session.name}' (notified {len(broadcasts)})"

            if msg_type == MSG_LEAVE:
                session = self._clients.pop(addr, None)
                name = session.name if session else (sender_hint or self._default_name(addr))
                others = self._other_addrs_locked(addr)
                notice = f"{name} left the arena"
                if session is not None:
                    self._history.append({"event": "SYSTEM", "sender": name, "text": notice})
                broadcasts = (
                    [
                        (
                            target,
                            build_response(
                                msg_type=MSG_LEAVE,
                                status=STATUS_OK,
                                sender=name,
                                message=notice,
                                broadcast=True,
                            ),
                        )
                        for target in others
                    ]
                    if session is not None
                    else []
                )
                reply = build_response(
                    msg_type=MSG_LEAVE,
                    status=STATUS_OK,
                    seq=seq,
                    client_ts=client_ts,
                    message="Disconnected from UDP arena." if session else "Session was not active.",
                    data={"delivered_to": len(broadcasts)},
                )
                return reply, broadcasts, f"LEAVE '{name}' (notified {len(broadcasts)})"

            if msg_type == MSG_CHAT:
                text = payload.get("text")
                if not isinstance(text, str) or not text.strip():
                    reply = build_response(
                        msg_type=MSG_CHAT,
                        status=STATUS_BAD_REQUEST,
                        seq=seq,
                        client_ts=client_ts,
                        message="Chat message cannot be empty.",
                    )
                    return reply, [], "CHAT -> BAD_REQUEST (empty text)"

                clean_text = text.strip()
                session, _ = self._ensure_session_locked(addr, sender_hint, now)
                session.messages += 1
                self._history.append({"event": "CHAT", "sender": session.name, "text": clean_text})
                others = self._other_addrs_locked(addr)
                broadcasts = [
                    (
                        target,
                        build_response(
                            msg_type=MSG_CHAT,
                            status=STATUS_OK,
                            sender=session.name,
                            message=clean_text,
                            broadcast=True,
                            data={"player": session.to_dict()},
                        ),
                    )
                    for target in others
                ]
                reply = build_response(
                    msg_type=MSG_CHAT,
                    status=STATUS_OK,
                    seq=seq,
                    sender=session.name,
                    client_ts=client_ts,
                    message=clean_text,
                    data={
                        "delivered_to": len(broadcasts),
                        "player": session.to_dict(),
                    },
                )
                return reply, broadcasts, f"CHAT {session.name}: {clean_text!r} -> {len(broadcasts)} peer(s)"

            if msg_type == MSG_MOVE:
                delta: tuple[int, int] | None = None
                if "dx" in payload or "dy" in payload:
                    dx = payload.get("dx", 0)
                    dy = payload.get("dy", 0)
                    if isinstance(dx, int) and isinstance(dy, int) and abs(dx) <= 100 and abs(dy) <= 100:
                        delta = (dx, dy)
                elif isinstance(payload.get("direction"), str):
                    delta = parse_move_args(payload["direction"])

                if delta is None:
                    reply = build_response(
                        msg_type=MSG_MOVE,
                        status=STATUS_BAD_REQUEST,
                        seq=seq,
                        client_ts=client_ts,
                        message="Invalid move payload. Provide direction or integer dx/dy.",
                    )
                    return reply, [], "MOVE -> BAD_REQUEST"

                session, _ = self._ensure_session_locked(addr, sender_hint, now)
                limit = self.arena_limit
                session.x = max(-limit, min(limit, session.x + delta[0]))
                session.y = max(-limit, min(limit, session.y + delta[1]))
                session.moves += 1

                move_msg = f"{session.name} moved by ({delta[0]:+d}, {delta[1]:+d}) -> ({session.x}, {session.y})"
                self._history.append({"event": "GAME", "sender": session.name, "text": move_msg})
                others = self._other_addrs_locked(addr)
                broadcasts = [
                    (
                        target,
                        build_response(
                            msg_type=MSG_MOVE,
                            status=STATUS_OK,
                            sender=session.name,
                            message=move_msg,
                            broadcast=True,
                            data={"player": session.to_dict(), "delta": [delta[0], delta[1]]},
                        ),
                    )
                    for target in others
                ]
                reply = build_response(
                    msg_type=MSG_MOVE,
                    status=STATUS_OK,
                    seq=seq,
                    sender=session.name,
                    client_ts=client_ts,
                    message=move_msg,
                    data={
                        "player": session.to_dict(),
                        "delivered_to": len(broadcasts),
                    },
                )
                return reply, broadcasts, f"MOVE {session.name} -> ({session.x}, {session.y}) ({len(broadcasts)} peer(s))"

            reply = build_response(
                msg_type=msg_type,
                status=STATUS_UNSUPPORTED,
                seq=seq,
                client_ts=client_ts,
                message=f"Unsupported message type '{msg_type}'.",
            )
            return reply, [], f"{msg_type} -> UNSUPPORTED"


class UDPServer:
    """Multi-client connectionless UDP socket server."""

    def __init__(
        self,
        host: str = DEFAULT_HOST,
        port: int = DEFAULT_PORT,
        hub: ArenaHub | None = None,
        quiet: bool = False,
    ) -> None:
        self.host = host
        self.port = port
        self.hub = hub or ArenaHub()
        self.quiet = quiet

        self._sock: socket.socket | None = None
        self._stop_event = threading.Event()
        self._thread: threading.Thread | None = None
        self._send_lock = threading.Lock()
        self._log_lock = threading.Lock()

    def _log(self, msg: str) -> None:
        if self.quiet:
            return
        ts = time.strftime("%H:%M:%S")
        with self._log_lock:
            print(f"[{ts}] {msg}", flush=True)

    def start(self) -> None:
        """Bind the UDP socket and begin serving incoming datagrams."""
        if self._sock is not None:
            raise RuntimeError("Server is already running.")
        self._stop_event.clear()

        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        sock.bind((self.host, self.port))
        sock.settimeout(0.5)
        self._sock = sock
        self.port = sock.getsockname()[1]

        thread = threading.Thread(target=self._serve_loop, daemon=True)
        thread.start()
        self._thread = thread

        self._log(
            f"UDP server listening on {self.host}:{self.port} "
            f"(connectionless SOCK_DGRAM, arena=+/-{self.hub.arena_limit})"
        )

    def stop(self) -> None:
        """Stop the receiver thread and close the UDP socket."""
        self._stop_event.set()
        with self._send_lock:
            sock = self._sock
            self._sock = None
        if sock is not None:
            try:
                sock.close()
            except OSError:
                pass
        if self._thread is not None:
            self._thread.join(timeout=2.0)
            self._thread = None

    def __enter__(self) -> UDPServer:
        self.start()
        return self

    def __exit__(self, *_: object) -> None:
        self.stop()

    def _send_to(self, target: Address, payload: dict[str, Any]) -> None:
        raw = encode_datagram(payload)
        with self._send_lock:
            sock = self._sock
            if sock is None or self._stop_event.is_set():
                return
            try:
                sock.sendto(raw, target)
            except OSError:
                pass

    def _serve_loop(self) -> None:
        assert self._sock is not None
        while not self._stop_event.is_set():
            try:
                data, addr = self._sock.recvfrom(BUFFER_SIZE)
            except socket.timeout:
                continue
            except ConnectionResetError:
                # Windows raises WinError 10054 when a client closes its UDP socket unexpectedly.
                continue
            except OSError:
                if self._stop_event.is_set():
                    break
                continue

            worker = threading.Thread(
                target=self._handle_datagram,
                args=(data, addr),
                daemon=True,
            )
            worker.start()

    def _handle_datagram(self, data: bytes, addr: Address) -> None:
        request, err = decode_request(data)
        if err or request is None:
            reply = build_response(
                msg_type="ERROR",
                status=STATUS_BAD_REQUEST,
                message=err or "Malformed UDP datagram.",
            )
            self._send_to(addr, reply)
            self._log(f"UDP {addr[0]}:{addr[1]} -> BAD_REQUEST ({err})")
            return

        reply, broadcasts, summary = self.hub.handle_packet(addr, request)
        self._send_to(addr, reply)
        for target_addr, bcast_packet in broadcasts:
            self._send_to(target_addr, bcast_packet)

        self._log(f"UDP {addr[0]}:{addr[1]} | {summary}")


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Run the connectionless UDP real-time chat/game server.")
    parser.add_argument("--host", default=DEFAULT_HOST, help="Bind IP address (default: 127.0.0.1)")
    parser.add_argument("--port", type=int, default=DEFAULT_PORT, help="Bind UDP port (default: 9053)")
    parser.add_argument(
        "--idle-timeout",
        type=float,
        default=120.0,
        help="Seconds before inactive client sessions expire (default: 120.0)",
    )
    parser.add_argument(
        "--arena-limit",
        type=int,
        default=20,
        help="2D coordinate bound [-limit, +limit] for player movement (default: 20)",
    )
    parser.add_argument("--quiet", action="store_true", help="Suppress datagram logs")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    hub = ArenaHub(idle_timeout=args.idle_timeout, arena_limit=args.arena_limit)
    server = UDPServer(
        host=args.host,
        port=args.port,
        hub=hub,
        quiet=args.quiet,
    )
    server.start()
    try:
        while True:
            time.sleep(0.5)
    except KeyboardInterrupt:
        print("\nShutting down UDP server...")
    finally:
        server.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
