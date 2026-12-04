"""Connectionless UDP client for real-time messaging and multiplayer game state."""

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
    STATUS_OK,
    build_packet,
    decode_response,
    encode_datagram,
    parse_move_args,
)


class UDPClient:
    """Client for exchanging connectionless UDP datagrams with ``UDPServer``."""

    def __init__(
        self,
        host: str = DEFAULT_HOST,
        port: int = DEFAULT_PORT,
        name: str | None = None,
        timeout: float = 3.0,
    ) -> None:
        self.host = host
        self.port = port
        self.name = name.strip() if name else None
        self.timeout = timeout

        self._sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self._sock.bind(("", 0))
        self.local_port = self._sock.getsockname()[1]

        self._seq = 0
        self._seq_lock = threading.Lock()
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

    def start_listener(self, on_broadcast: Callable[[dict[str, Any]], None] | None = None) -> None:
        """Start a background thread to receive real-time broadcasts and replies."""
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
        """Stop background receiving and close the underlying UDP socket."""
        self.stop_listener()
        try:
            self._sock.close()
        except OSError:
            pass

    def __enter__(self) -> UDPClient:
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
        self._sock.settimeout(0.25)
        while not self._stop_event.is_set():
            try:
                raw, _ = self._sock.recvfrom(BUFFER_SIZE)
            except socket.timeout:
                continue
            except ConnectionResetError:
                continue
            except OSError:
                if self._stop_event.is_set():
                    break
                continue

            try:
                packet = decode_response(raw)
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
        """Send a UDP datagram and wait for its matching sequence response."""
        seq = self._next_seq()
        packet = build_packet(
            msg_type,
            seq=seq,
            sender=sender or self.name,
            payload=payload,
        )
        raw_out = encode_datagram(packet)

        if self._listener_thread is not None:
            waiter: queue.Queue[dict[str, Any]] = queue.Queue(maxsize=1)
            with self._pending_lock:
                self._pending[seq] = waiter
            start = time.perf_counter()
            try:
                self._sock.sendto(raw_out, (self.host, self.port))
                try:
                    response = waiter.get(timeout=self.timeout)
                except queue.Empty as exc:
                    raise socket.timeout("Timed out waiting for UDP reply.") from exc
            finally:
                with self._pending_lock:
                    self._pending.pop(seq, None)
            elapsed_ms = (time.perf_counter() - start) * 1000.0
            return response, elapsed_ms

        start = time.perf_counter()
        self._sock.sendto(raw_out, (self.host, self.port))
        deadline = start + self.timeout
        while True:
            remaining = deadline - time.perf_counter()
            if remaining <= 0:
                raise socket.timeout("Timed out waiting for UDP reply.")
            self._sock.settimeout(remaining)
            try:
                raw_in, _ = self._sock.recvfrom(BUFFER_SIZE)
            except ConnectionResetError as exc:
                raise OSError(f"UDP peer unreachable on {self.host}:{self.port}") from exc
            response = decode_response(raw_in)
            if not response.get("broadcast", False) and response.get("seq") == seq:
                elapsed_ms = (time.perf_counter() - start) * 1000.0
                return response, elapsed_ms
            self.received_broadcasts.append(response)
            if self._on_broadcast is not None:
                self._on_broadcast(response)

    def poll_broadcasts(self, timeout: float = 0.2) -> list[dict[str, Any]]:
        """Drain any pending broadcast datagrams when no listener thread is active."""
        collected: list[dict[str, Any]] = list(self.received_broadcasts)
        self.received_broadcasts.clear()
        if self._listener_thread is not None:
            return collected

        deadline = time.perf_counter() + timeout
        while True:
            remaining = deadline - time.perf_counter()
            if remaining <= 0:
                break
            self._sock.settimeout(remaining)
            try:
                raw_in, _ = self._sock.recvfrom(BUFFER_SIZE)
            except (socket.timeout, ConnectionResetError, OSError):
                break
            try:
                packet = decode_response(raw_in)
            except (ValueError, json.JSONDecodeError):
                continue
            collected.append(packet)
        return collected

    def join(self, name: str | None = None) -> tuple[dict[str, Any], float]:
        target_name = name.strip() if name else self.name
        payload = {"name": target_name} if target_name else {}
        resp, rtt = self.request(MSG_JOIN, payload=payload, sender=target_name)
        player = (resp.get("data") or {}).get("player")
        if isinstance(player, dict) and isinstance(player.get("name"), str):
            self.name = player["name"]
        return resp, rtt

    def leave(self) -> tuple[dict[str, Any], float]:
        return self.request(MSG_LEAVE)

    def send_chat(self, text: str) -> tuple[dict[str, Any], float]:
        return self.request(MSG_CHAT, payload={"text": text})

    def send_move(self, move_spec: str | tuple[int, int]) -> tuple[dict[str, Any], float]:
        if isinstance(move_spec, tuple):
            dx, dy = move_spec
        else:
            delta = parse_move_args(move_spec)
            if delta is None:
                raise ValueError("Invalid move. Use up/down/left/right or '<dx> <dy>'.")
            dx, dy = delta
        return self.request(MSG_MOVE, payload={"dx": dx, "dy": dy})

    def ping(self) -> tuple[dict[str, Any], float]:
        return self.request(MSG_PING)

    def get_state(self) -> tuple[dict[str, Any], float]:
        return self.request(MSG_STATE)


def format_broadcast(packet: dict[str, Any]) -> str:
    """Format an incoming server broadcast packet for terminal display."""
    msg_type = packet.get("type", "INFO")
    sender = packet.get("sender", "server")
    message = packet.get("message", "")
    if msg_type == MSG_CHAT:
        return f"[CHAT] {sender}: {message}"
    if msg_type == MSG_MOVE:
        return f"[GAME] {message}"
    return f"[SYSTEM] {message}"


def format_response(response: dict[str, Any], elapsed_ms: float | None = None) -> str:
    """Format a direct server reply into a readable multi-line summary."""
    lines = [
        f"Type        : {response.get('type', '')}",
        f"Status      : {response.get('status', '')}",
        f"Seq         : {response.get('seq', '-')}",
    ]
    if elapsed_ms is not None:
        lines.append(f"RTT         : {elapsed_ms:.2f} ms")
    if response.get("message"):
        lines.append(f"Message     : {response['message']}")

    data = response.get("data") or {}
    if "delivered_to" in data:
        lines.append(f"Broadcast   : {data['delivered_to']} peer(s)")
    if isinstance(data.get("player"), dict):
        p = data["player"]
        lines.append(
            f"Player      : {p.get('name')} @ ({p.get('x')}, {p.get('y')}) "
            f"[moves={p.get('moves')}, msgs={p.get('messages')}]"
        )
    if isinstance(data.get("players"), list):
        players = data["players"]
        lines.append(f"Active ({len(players)})  :")
        if not players:
            lines.append("  (none)")
        for p in players:
            lines.append(
                f"  - {p.get('name')} ({p.get('endpoint')}) "
                f"pos=({p.get('x')}, {p.get('y')}) moves={p.get('moves')} msgs={p.get('messages')}"
            )
    return "\n".join(lines)


def _print_help() -> None:
    print(
        "Commands (type values directly without < > or [ ] brackets):\n"
        "  <message>              Send a real-time chat message to all connected clients\n"
        "  :join client1          Join or rename your client to 'client1'\n"
        "  :move up               Move in the 2D game arena (up/down/left/right or '<dx> <dy>')\n"
        "  :ping                  Measure round-trip latency (RTT) to the UDP server\n"
        "  :burst 5               Send 5 rapid UDP pings and report RTT/loss stats\n"
        "  :players               Show all active clients and their coordinates\n"
        "  :help                  Show this help message\n"
        "  :quit                  Leave the arena and exit"
    )


def run_ping_burst(client: UDPClient, count: int) -> list[float]:
    """Send *count* sequential UDP pings and print RTT + packet-loss summary."""
    rtts: list[float] = []
    for idx in range(1, count + 1):
        try:
            resp, rtt_ms = client.ping()
            rtts.append(rtt_ms)
            print(f"  ping {idx}/{count}: seq={resp.get('seq')} rtt={rtt_ms:.2f} ms")
        except (socket.timeout, OSError) as exc:
            print(f"  ping {idx}/{count}: timed out ({exc})")
    sent = count
    received = len(rtts)
    loss_pct = ((sent - received) / sent) * 100.0 if sent else 0.0
    if rtts:
        print(
            f"Summary: sent={sent}, received={received}, loss={loss_pct:.1f}%, "
            f"min={min(rtts):.2f} ms, avg={sum(rtts) / len(rtts):.2f} ms, max={max(rtts):.2f} ms"
        )
    else:
        print(f"Summary: sent={sent}, received=0, loss={loss_pct:.1f}%")
    return rtts


def run_interactive(client: UDPClient) -> int:
    """Run an interactive real-time UDP client in the terminal."""
    print(
        f"UDP Real-Time Client targeting {client.host}:{client.port} (local port={client.local_port}).\n"
        "Make sure 'python udp_server.py' is running in another terminal."
    )

    if not client.name:
        try:
            entered = input("Enter player/client name (press Enter for auto): ").strip()
        except (EOFError, KeyboardInterrupt):
            print("\nExiting UDP client.")
            return 0
        if entered:
            client.name = entered

    print_lock = threading.Lock()

    def current_prompt() -> str:
        label = client.name or f"udp:{client.local_port}"
        return f"udp[{label}]> "

    def handle_broadcast(packet: dict[str, Any]) -> None:
        line = format_broadcast(packet)
        with print_lock:
            sys.stdout.write(f"\r{' ' * 60}\r{line}\n{current_prompt()}")
            sys.stdout.flush()

    client.start_listener(on_broadcast=handle_broadcast)
    try:
        join_resp, join_rtt = client.join(client.name)
        print(f"Connected ({join_rtt:.2f} ms): {join_resp.get('message')}")
    except (socket.timeout, OSError) as exc:
        print(
            f"Notice: Could not reach UDP server yet ({exc}). "
            "You can still send commands once the server starts."
        )

    print("Type any message to chat, ':move up' to move in the arena, or ':help'.")

    while True:
        try:
            raw_line = input(current_prompt()).strip()
        except (EOFError, KeyboardInterrupt):
            print("\nExiting UDP client.")
            try:
                client.leave()
            except (socket.timeout, OSError):
                pass
            return 0

        if not raw_line:
            continue

        lower = raw_line.lower()
        if lower in (":quit", "quit", "exit", ":q"):
            try:
                client.leave()
            except (socket.timeout, OSError):
                pass
            return 0
        if lower in (":help", "help", "?"):
            with print_lock:
                _print_help()
            continue

        try:
            if lower.startswith(":join"):
                parts = raw_line.split(maxsplit=1)
                new_name = parts[1].strip() if len(parts) == 2 else ""
                if not new_name:
                    print("Usage: :join <name>")
                    continue
                resp, rtt = client.join(new_name)
                print(f"{resp.get('message')} ({rtt:.2f} ms)")
                continue

            if lower.startswith(":move"):
                parts = raw_line.split(maxsplit=1)
                arg = parts[1].strip() if len(parts) == 2 else ""
                if not arg:
                    print("Usage: :move up|down|left|right  or  :move <dx> <dy>")
                    continue
                resp, rtt = client.send_move(arg)
                print(f"[{resp.get('status')}] {resp.get('message')} ({rtt:.2f} ms)")
                continue

            if lower == ":ping":
                resp, rtt = client.ping()
                print(f"PONG seq={resp.get('seq')} rtt={rtt:.2f} ms")
                continue

            if lower.startswith(":burst"):
                parts = raw_line.split(maxsplit=1)
                count = 5
                if len(parts) == 2:
                    try:
                        count = max(1, min(50, int(parts[1])))
                    except ValueError:
                        print("Usage: :burst <count> (1-50)")
                        continue
                run_ping_burst(client, count)
                continue

            if lower in (":players", ":state"):
                resp, rtt = client.get_state()
                print()
                print(format_response(resp, elapsed_ms=rtt))
                print()
                continue

            resp, rtt = client.send_chat(raw_line)
            if resp.get("status") != STATUS_OK:
                print(f"[{resp.get('status')}] {resp.get('message')}")
            else:
                delivered = (resp.get("data") or {}).get("delivered_to", 0)
                print(f"  [sent seq={resp.get('seq')}, peers={delivered}, rtt={rtt:.2f} ms]")
        except socket.timeout:
            print(
                f"Error: UDP request timed out after {client.timeout}s. "
                f"Ensure 'python udp_server.py' is running on {client.host}:{client.port}."
            )
        except (OSError, ValueError) as exc:
            print(f"Error: {exc}")


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Connect to the connectionless UDP chat/game server.")
    parser.add_argument("--host", default=DEFAULT_HOST, help="UDP server IP (default: 127.0.0.1)")
    parser.add_argument("--port", type=int, default=DEFAULT_PORT, help="UDP server port (default: 9053)")
    parser.add_argument("--name", help="Player/client name")
    parser.add_argument("--message", help="Send a single chat message and exit")
    parser.add_argument("--move", help="Send a single move (e.g. 'up' or '2 -1') and exit")
    parser.add_argument("--state", action="store_true", help="Fetch current server arena state and exit")
    parser.add_argument("--ping-count", type=int, help="Send N UDP pings and print RTT/loss summary")
    parser.add_argument("--timeout", type=float, default=3.0, help="UDP receive timeout in seconds")
    parser.add_argument("--json", action="store_true", help="Print raw JSON response in single-shot mode")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    with UDPClient(
        host=args.host,
        port=args.port,
        name=args.name,
        timeout=args.timeout,
    ) as client:
        if args.ping_count is not None:
            rtts = run_ping_burst(client, max(1, args.ping_count))
            return 0 if rtts else 1

        if not args.message and not args.move and not args.state:
            return run_interactive(client)

        try:
            if args.message:
                response, elapsed_ms = client.send_chat(args.message)
            elif args.move:
                response, elapsed_ms = client.send_move(args.move)
            else:
                response, elapsed_ms = client.get_state()
        except socket.timeout:
            print(f"Error: UDP request timed out after {args.timeout}s.")
            return 1
        except (OSError, ValueError) as exc:
            print(f"Error: {exc}")
            return 1

        if args.json:
            print(json.dumps(response, indent=2))
        else:
            print(format_response(response, elapsed_ms=elapsed_ms))
        return 0 if response.get("status") == STATUS_OK else 2


if __name__ == "__main__":
    raise SystemExit(main())
