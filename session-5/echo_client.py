"""Transport-layer Echo Client supporting TCP (SOCK_STREAM) and UDP (SOCK_DGRAM)."""

from __future__ import annotations

import argparse
import socket
import time

from transport_helpers import BUFFER_SIZE, DEFAULT_ECHO_PORT, DEFAULT_HOST, recv_line


class EchoClient:
    """Client that sends text messages to ``EchoServer`` and verifies the echoed reply."""

    def __init__(
        self,
        host: str = DEFAULT_HOST,
        port: int = DEFAULT_ECHO_PORT,
        protocol: str = "tcp",
        timeout: float = 3.0,
    ) -> None:
        proto = protocol.strip().lower()
        if proto not in ("tcp", "udp"):
            raise ValueError("Protocol must be 'tcp' or 'udp'.")
        self.host = host
        self.port = port
        self.protocol = proto
        self.timeout = timeout

        self._tcp_sock: socket.socket | None = None
        self._tcp_buf = bytearray()

    def connect(self) -> None:
        """Establish a TCP connection when using connection-oriented mode."""
        if self.protocol != "tcp" or self._tcp_sock is not None:
            return
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.settimeout(self.timeout)
        sock.connect((self.host, self.port))
        self._tcp_sock = sock
        self._tcp_buf.clear()

    def close(self) -> None:
        """Close any open TCP socket."""
        if self._tcp_sock is not None:
            try:
                self._tcp_sock.close()
            except OSError:
                pass
            self._tcp_sock = None
            self._tcp_buf.clear()

    def __enter__(self) -> EchoClient:
        if self.protocol == "tcp":
            self.connect()
        return self

    def __exit__(self, *_: object) -> None:
        self.close()

    def echo(self, message: str) -> tuple[str, float, int]:
        """Send *message* over TCP or UDP and return ``(echoed_text, rtt_ms, byte_count)``."""
        if self.protocol == "tcp":
            if self._tcp_sock is None:
                self.connect()
            assert self._tcp_sock is not None
            payload = (message.rstrip("\r\n") + "\n").encode("utf-8")
            start = time.perf_counter()
            self._tcp_sock.sendall(payload)
            raw_reply = recv_line(self._tcp_sock, self._tcp_buf)
            elapsed_ms = (time.perf_counter() - start) * 1000.0
            if raw_reply is None:
                self.close()
                raise ConnectionError("Echo server closed the TCP connection.")
            return raw_reply.decode("utf-8", errors="replace").rstrip("\r\n"), elapsed_ms, len(raw_reply)

        payload = message.encode("utf-8")
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as udp_sock:
            udp_sock.settimeout(self.timeout)
            start = time.perf_counter()
            udp_sock.sendto(payload, (self.host, self.port))
            raw_reply, _ = udp_sock.recvfrom(BUFFER_SIZE)
            elapsed_ms = (time.perf_counter() - start) * 1000.0
        return raw_reply.decode("utf-8", errors="replace"), elapsed_ms, len(raw_reply)


def run_interactive(client: EchoClient) -> int:
    """Run an interactive Echo Client prompt in the terminal."""
    print(
        f"Echo Client targeting {client.host}:{client.port} (protocol={client.protocol.upper()}).\n"
        "Make sure 'python echo_server.py' is running in another terminal.\n"
        "Type any message to echo it back, ':protocol tcp|udp' to switch, or ':quit' to exit."
    )
    if client.protocol == "tcp":
        try:
            client.connect()
            print("Connected to Echo server via TCP.")
        except OSError as exc:
            print(f"Error connecting to Echo server: {exc}")
            return 1

    while True:
        try:
            raw_line = input(f"echo[{client.protocol}]> ")
        except (EOFError, KeyboardInterrupt):
            print("\nExiting Echo client.")
            return 0

        text = raw_line.strip()
        if not text:
            continue

        lower = text.lower()
        if lower in (":quit", ":q", "quit", "exit"):
            return 0
        if lower == ":help":
            print(
                "Commands:\n"
                "  <text>              Send text and display server echo + RTT\n"
                "  :protocol tcp|udp   Switch transport protocol\n"
                "  :quit               Exit the Echo client"
            )
            continue
        if lower.startswith(":protocol ") or lower.startswith(":proto "):
            new_proto = text.split(maxsplit=1)[1].strip().lower()
            if new_proto not in ("tcp", "udp"):
                print("Invalid protocol. Use ':protocol tcp' or ':protocol udp'.")
                continue
            client.close()
            client.protocol = new_proto
            if new_proto == "tcp":
                try:
                    client.connect()
                except OSError as exc:
                    print(f"Error connecting via TCP: {exc}")
                    continue
            print(f"Switched transport protocol to {new_proto.upper()}.")
            continue

        try:
            reply, rtt_ms, byte_count = client.echo(raw_line)
            print(f"Echo ({byte_count} bytes, {rtt_ms:.2f} ms): {reply}")
        except (socket.timeout, ConnectionError, OSError) as exc:
            print(f"Error: {exc}")
            if client.protocol == "tcp":
                client.close()


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Connect to the transport-layer Echo Server.")
    parser.add_argument("--host", default=DEFAULT_HOST, help="Echo server IP (default: 127.0.0.1)")
    parser.add_argument("--port", type=int, default=DEFAULT_ECHO_PORT, help="Echo server port (default: 9101)")
    parser.add_argument(
        "--protocol",
        choices=("tcp", "udp"),
        default="tcp",
        help="Transport protocol (default: tcp)",
    )
    parser.add_argument("--message", help="Send a single message and exit")
    parser.add_argument("--count", type=int, default=1, help="Repeat single message N times (default: 1)")
    parser.add_argument("--timeout", type=float, default=3.0, help="Socket timeout in seconds")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    with EchoClient(
        host=args.host,
        port=args.port,
        protocol=args.protocol,
        timeout=args.timeout,
    ) as client:
        if not args.message:
            return run_interactive(client)

        for idx in range(max(1, args.count)):
            try:
                reply, rtt_ms, byte_count = client.echo(args.message)
            except (socket.timeout, ConnectionError, OSError) as exc:
                print(f"Error: {exc}")
                return 1
            prefix = f"[{idx + 1}/{args.count}] " if args.count > 1 else ""
            print(f"{prefix}Echo ({byte_count} bytes, {rtt_ms:.2f} ms): {reply}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
