"""Multi-threaded TCP (SOCK_STREAM) chat client."""

from __future__ import annotations

import argparse
from collections import deque
import json
import queue
import socket
import sys
import threading
import time
from typing import Any, Callable

from transport_helpers import (
    DEFAULT_CHAT_PORT,
    DEFAULT_HOST,
    decode_line,
    encode_line,
    recv_line,
)

from chat_server import (
    MSG_CHAT,
    MSG_DM,
    MSG_JOIN,
    MSG_LEAVE,
    MSG_PING,
    MSG_USERS,
    STATUS_OK,
)


class ChatClient:
    """Connection-oriented TCP chat client supporting interactive and CLI modes."""

    def __init__(
        self,
        host: str = DEFAULT_HOST,
        port: int = DEFAULT_CHAT_PORT,
        name: str | None = None,
        timeout: float = 3.0,
    ) -> None:
        self.host = host
        self.port = port
        self.name = name.strip() if name else None
        self.timeout = timeout

        self._sock: socket.socket | None = None
        self._rx_buf = bytearray()
        self._seq = 0
        self._seq_lock = threading.Lock()
        self._send_lock = threading.Lock()
        self._pending_lock = threading.Lock()
        self._pending: dict[int, queue.Queue[dict[str, Any]]] = {}

        self._stop_event = threading.Event()
        self._listener_thread: threading.Thread | None = None
        self._on_broadcast: Callable[[dict[str, Any]], None] | None = None
        self.received_broadcasts: deque[dict[str, Any]] = deque(maxlen=100)

    def _next_seq(self) -> int:
        with self._seq_lock:
            self._seq += 1
            return self._seq

    def connect(self) -> None:
        """Open a TCP connection to ``ChatServer``."""
        if self._sock is not None:
            return
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.settimeout(self.timeout)
        sock.connect((self.host, self.port))
        self._sock = sock
        self._rx_buf.clear()

    def start_listener(self, on_broadcast: Callable[[dict[str, Any]], None] | None = None) -> None:
        """Start the background receiver thread for real-time chat broadcasts."""
        if self._sock is None:
            self.connect()
        if self._listener_thread is not None:
            return
        self._on_broadcast = on_broadcast
        self._stop_event.clear()
        thread = threading.Thread(target=self._listener_loop, daemon=True)
        thread.start()
        self._listener_thread = thread

    def stop_listener(self) -> None:
        """Stop the background receiver thread if running."""
        self._stop_event.set()
        if self._listener_thread is not None:
            self._listener_thread.join(timeout=1.5)
            self._listener_thread = None

    def close(self) -> None:
        """Stop background receiving and close the TCP socket."""
        self.stop_listener()
        if self._sock is not None:
            try:
                self._sock.close()
            except OSError:
                pass
            self._sock = None
            self._rx_buf.clear()

    def __enter__(self) -> ChatClient:
        self.connect()
        return self

    def __exit__(self, *_: object) -> None:
        self.close()

    def _dispatch_incoming(self, packet: dict[str, Any]) -> None:
        is_broadcast = bool(packet.get("broadcast", False))
        seq = packet.get("seq")
        if not is_broadcast and isinstance(seq, int):
            with self._pending_lock:
                waiter = self._pending.get(seq)
            if waiter is not None:
                waiter.put(packet)
                return

        self.received_broadcasts.append(packet)
        if self._on_broadcast is not None:
            self._on_broadcast(packet)

    def _listener_loop(self) -> None:
        assert self._sock is not None
        self._sock.settimeout(0.25)
        while not self._stop_event.is_set():
            sock = self._sock
            if sock is None:
                break
            try:
                raw_line = recv_line(sock, self._rx_buf)
            except socket.timeout:
                continue
            except (OSError, ValueError):
                break
            if raw_line is None:
                break
            try:
                packet = decode_line(raw_line)
            except (ValueError, json.JSONDecodeError):
                continue
            self._dispatch_incoming(packet)

    def request(
        self,
        msg_type: str,
        payload: dict[str, Any] | None = None,
        *,
        sender: str | None = None,
    ) -> tuple[dict[str, Any], float]:
        """Send a framed JSON command over TCP and await its matching response."""
        if self._sock is None:
            self.connect()
        assert self._sock is not None

        seq = self._next_seq()
        packet: dict[str, Any] = {
            "type": msg_type,
            "seq": seq,
        }
        if sender or self.name:
            packet["sender"] = sender or self.name
        if payload:
            packet["payload"] = payload
        raw_out = encode_line(packet)

        if self._listener_thread is not None:
            waiter: queue.Queue[dict[str, Any]] = queue.Queue(maxsize=1)
            with self._pending_lock:
                self._pending[seq] = waiter
            start = time.perf_counter()
            try:
                with self._send_lock:
                    self._sock.sendall(raw_out)
                try:
                    response = waiter.get(timeout=self.timeout)
                except queue.Empty as exc:
                    raise socket.timeout("Timed out waiting for chat server reply.") from exc
            finally:
                with self._pending_lock:
                    self._pending.pop(seq, None)
            elapsed_ms = (time.perf_counter() - start) * 1000.0
            return response, elapsed_ms

        start = time.perf_counter()
        with self._send_lock:
            self._sock.sendall(raw_out)
        deadline = start + self.timeout
        while True:
            remaining = deadline - time.perf_counter()
            if remaining <= 0:
                raise socket.timeout("Timed out waiting for chat server reply.")
            self._sock.settimeout(remaining)
            raw_in = recv_line(self._sock, self._rx_buf)
            if raw_in is None:
                raise ConnectionError("Chat server closed the TCP connection.")
            response = decode_line(raw_in)
            if not response.get("broadcast", False) and response.get("seq") == seq:
                elapsed_ms = (time.perf_counter() - start) * 1000.0
                return response, elapsed_ms
            self.received_broadcasts.append(response)
            if self._on_broadcast is not None:
                self._on_broadcast(response)

    def poll_broadcasts(self, timeout: float = 0.2) -> list[dict[str, Any]]:
        """Drain buffered broadcast packets when no listener thread is active."""
        collected: list[dict[str, Any]] = list(self.received_broadcasts)
        self.received_broadcasts.clear()
        if self._listener_thread is not None or self._sock is None:
            return collected

        deadline = time.perf_counter() + timeout
        while True:
            remaining = deadline - time.perf_counter()
            if remaining <= 0:
                break
            self._sock.settimeout(remaining)
            try:
                raw_in = recv_line(self._sock, self._rx_buf)
            except (socket.timeout, OSError, ValueError):
                break
            if raw_in is None:
                break
            try:
                packet = decode_line(raw_in)
            except (ValueError, json.JSONDecodeError):
                continue
            collected.append(packet)
        return collected

    def join(self, name: str | None = None) -> tuple[dict[str, Any], float]:
        target_name = name.strip() if name else self.name
        payload = {"name": target_name} if target_name else {}
        resp, rtt = self.request(MSG_JOIN, payload=payload, sender=target_name)
        assigned = (resp.get("data") or {}).get("name")
        if isinstance(assigned, str) and assigned:
            self.name = assigned
        return resp, rtt

    def send_chat(self, text: str) -> tuple[dict[str, Any], float]:
        return self.request(MSG_CHAT, payload={"text": text})

    def send_dm(self, recipient: str, text: str) -> tuple[dict[str, Any], float]:
        return self.request(MSG_DM, payload={"to": recipient, "text": text})

    def list_users(self) -> tuple[dict[str, Any], float]:
        return self.request(MSG_USERS)

    def ping(self) -> tuple[dict[str, Any], float]:
        return self.request(MSG_PING)

    def leave(self) -> tuple[dict[str, Any], float]:
        return self.request(MSG_LEAVE)


def format_broadcast(packet: dict[str, Any]) -> str:
    """Format an incoming chat/system broadcast line for terminal display."""
    msg_type = packet.get("type", "INFO")
    sender = packet.get("sender", "server")
    message = packet.get("message", "")
    if msg_type == MSG_CHAT:
        return f"[CHAT] {sender}: {message}"
    if msg_type == MSG_DM:
        return f"[DM from {sender}] {message}"
    return f"[SYSTEM] {message}"


def format_response(response: dict[str, Any], elapsed_ms: float | None = None) -> str:
    """Format a direct server reply for single-shot CLI or :users output."""
    lines = [
        f"Type        : {response.get('type', '')}",
        f"Status      : {response.get('status', '')}",
    ]
    if elapsed_ms is not None:
        lines.append(f"RTT         : {elapsed_ms:.2f} ms")
    if response.get("message"):
        lines.append(f"Message     : {response['message']}")

    data = response.get("data") or {}
    if "delivered_to" in data:
        lines.append(f"Delivered   : {data['delivered_to']} peer(s)")
    if isinstance(data.get("users"), list):
        users = data["users"]
        lines.append(f"Online ({len(users)})  :")
        for u in users:
            lines.append(
                f"  - {u.get('name')} ({u.get('endpoint')}) msgs={u.get('messages')}"
            )
    return "\n".join(lines)


def _print_help() -> None:
    print(
        "Commands (type values directly without < > or [ ] brackets):\n"
        "  <message>              Broadcast a message to all connected clients\n"
        "  @client2 hello         Send a private direct message to client2\n"
        "  :dm client2 hello      Send a private direct message to client2\n"
        "  :users                 Show all connected clients\n"
        "  :ping                  Measure TCP round-trip latency (RTT)\n"
        "  :help                  Show this help message\n"
        "  :quit                  Leave the chat and disconnect"
    )


def run_interactive(client: ChatClient) -> int:
    """Run an interactive real-time TCP chat prompt in Command Prompt."""
    print(
        f"TCP Chat Client targeting {client.host}:{client.port} (SOCK_STREAM).\n"
        "Make sure 'python chat_server.py' is running in another terminal."
    )
    try:
        client.connect()
    except OSError as exc:
        print(f"Error connecting to TCP Chat server: {exc}")
        return 1

    if not client.name:
        try:
            entered = input("Enter client name (press Enter for auto): ").strip()
        except (EOFError, KeyboardInterrupt):
            print("\nExiting TCP Chat client.")
            return 0
        if entered:
            client.name = entered

    print_lock = threading.Lock()

    def current_prompt() -> str:
        return f"chat[{client.name or 'client'}]> "

    def handle_broadcast(packet: dict[str, Any]) -> None:
        line = format_broadcast(packet)
        with print_lock:
            sys.stdout.write(f"\r{' ' * 60}\r{line}\n{current_prompt()}")
            sys.stdout.flush()

    client.start_listener(on_broadcast=handle_broadcast)
    try:
        join_resp, join_rtt = client.join(client.name)
        print(f"Connected ({join_rtt:.2f} ms): {join_resp.get('message')}")
    except (socket.timeout, ConnectionError, OSError) as exc:
        print(f"Error joining chat: {exc}")
        return 1

    print("Type a message to chat, '@client2 hi' for a private message, or ':help'.")

    while True:
        try:
            raw_line = input(current_prompt()).strip()
        except (EOFError, KeyboardInterrupt):
            print("\nDisconnecting from chat...")
            try:
                client.leave()
            except (socket.timeout, ConnectionError, OSError):
                pass
            return 0

        if not raw_line:
            continue

        lower = raw_line.lower()
        if lower in (":quit", ":q", "quit", "exit"):
            try:
                client.leave()
            except (socket.timeout, ConnectionError, OSError):
                pass
            return 0
        if lower in (":help", "help", "?"):
            with print_lock:
                _print_help()
            continue

        try:
            if lower in (":users", ":list"):
                resp, rtt = client.list_users()
                print()
                print(format_response(resp, elapsed_ms=rtt))
                print()
                continue

            if lower == ":ping":
                resp, rtt = client.ping()
                print(f"PONG seq={resp.get('seq')} rtt={rtt:.2f} ms")
                continue

            if raw_line.startswith("@"):
                parts = raw_line[1:].split(maxsplit=1)
                if len(parts) < 2 or not parts[0] or not parts[1].strip():
                    print("Usage: @<client_name> <message>")
                    continue
                resp, rtt = client.send_dm(parts[0], parts[1])
                if resp.get("status") != STATUS_OK:
                    print(f"[{resp.get('status')}] {resp.get('message')}")
                else:
                    print(f"  [DM to {parts[0]}, rtt={rtt:.2f} ms]")
                continue

            if lower.startswith(":dm "):
                parts = raw_line.split(maxsplit=2)
                if len(parts) < 3 or not parts[2].strip():
                    print("Usage: :dm <client_name> <message>")
                    continue
                resp, rtt = client.send_dm(parts[1], parts[2])
                if resp.get("status") != STATUS_OK:
                    print(f"[{resp.get('status')}] {resp.get('message')}")
                else:
                    print(f"  [DM to {parts[1]}, rtt={rtt:.2f} ms]")
                continue

            resp, rtt = client.send_chat(raw_line)
            if resp.get("status") != STATUS_OK:
                print(f"[{resp.get('status')}] {resp.get('message')}")
            else:
                delivered = (resp.get("data") or {}).get("delivered_to", 0)
                print(f"  [sent seq={resp.get('seq')}, peers={delivered}, rtt={rtt:.2f} ms]")
        except (socket.timeout, ConnectionError, OSError) as exc:
            print(f"Connection error: {exc}")
            return 1


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Connect to the TCP Chat Server.")
    parser.add_argument("--host", default=DEFAULT_HOST, help="Chat server IP (default: 127.0.0.1)")
    parser.add_argument("--port", type=int, default=DEFAULT_CHAT_PORT, help="Chat server port (default: 9102)")
    parser.add_argument("--name", help="Client username")
    parser.add_argument("--message", help="Send a single chat message and exit")
    parser.add_argument("--to", help="Recipient name for single-shot DM (use with --message)")
    parser.add_argument("--users", action="store_true", help="List connected users and exit")
    parser.add_argument("--timeout", type=float, default=3.0, help="Socket timeout in seconds")
    parser.add_argument("--json", action="store_true", help="Print raw JSON response in single-shot mode")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    if not args.message and not args.users:
        with ChatClient(
            host=args.host,
            port=args.port,
            name=args.name,
            timeout=args.timeout,
        ) as client:
            return run_interactive(client)

    with ChatClient(
        host=args.host,
        port=args.port,
        name=args.name,
        timeout=args.timeout,
    ) as client:
        try:
            client.join(args.name)
            if args.users:
                resp, rtt = client.list_users()
            elif args.to:
                resp, rtt = client.send_dm(args.to, args.message)
            else:
                resp, rtt = client.send_chat(args.message)
            try:
                client.leave()
            except (socket.timeout, ConnectionError, OSError):
                pass
        except (socket.timeout, ConnectionError, OSError) as exc:
            print(f"Error: {exc}")
            return 1

    if args.json:
        print(json.dumps(resp, indent=2))
    else:
        print(format_response(resp, elapsed_ms=rtt))
    return 0 if resp.get("status") == STATUS_OK else 2


if __name__ == "__main__":
    raise SystemExit(main())
