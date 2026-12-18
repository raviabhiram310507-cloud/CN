"""Transport-layer Echo Server supporting TCP (SOCK_STREAM) and UDP (SOCK_DGRAM)."""

from __future__ import annotations

import argparse
import socket
import threading
import time

from transport_helpers import BUFFER_SIZE, DEFAULT_ECHO_PORT, DEFAULT_HOST, recv_line


class EchoServer:
    """Multi-threaded Echo Server over TCP, UDP, or both concurrently."""

    def __init__(
        self,
        host: str = DEFAULT_HOST,
        port: int = DEFAULT_ECHO_PORT,
        protocol: str = "tcp",
        quiet: bool = False,
    ) -> None:
        proto = protocol.strip().lower()
        if proto not in ("tcp", "udp", "both"):
            raise ValueError("Protocol must be 'tcp', 'udp', or 'both'.")
        self.host = host
        self.port = port
        self.protocol = proto
        self.quiet = quiet

        self._tcp_sock: socket.socket | None = None
        self._udp_sock: socket.socket | None = None
        self._stop_event = threading.Event()
        self._threads: list[threading.Thread] = []
        self._send_lock = threading.Lock()
        self._log_lock = threading.Lock()

    def _log(self, msg: str) -> None:
        if self.quiet:
            return
        ts = time.strftime("%H:%M:%S")
        with self._log_lock:
            print(f"[{ts}] {msg}", flush=True)

    def start(self) -> None:
        """Bind requested transport socket(s) and start listener threads."""
        if self._tcp_sock is not None or self._udp_sock is not None:
            raise RuntimeError("Echo server is already running.")
        self._stop_event.clear()

        bound_port = self.port
        if self.protocol in ("tcp", "both"):
            tcp_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            tcp_sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            tcp_sock.bind((self.host, bound_port))
            tcp_sock.listen(32)
            tcp_sock.settimeout(0.5)
            self._tcp_sock = tcp_sock
            bound_port = tcp_sock.getsockname()[1]

        if self.protocol in ("udp", "both"):
            udp_sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
            udp_sock.bind((self.host, bound_port))
            udp_sock.settimeout(0.5)
            self._udp_sock = udp_sock
            bound_port = udp_sock.getsockname()[1]

        self.port = bound_port

        if self._tcp_sock is not None:
            t = threading.Thread(target=self._serve_tcp, daemon=True)
            t.start()
            self._threads.append(t)

        if self._udp_sock is not None:
            t = threading.Thread(target=self._serve_udp, daemon=True)
            t.start()
            self._threads.append(t)

        self._log(f"Echo server listening on {self.host}:{self.port} (protocol={self.protocol.upper()})")

    def stop(self) -> None:
        """Close sockets and wait for listener threads to exit."""
        self._stop_event.set()
        with self._send_lock:
            udp_sock = self._udp_sock
            self._udp_sock = None
        tcp_sock = self._tcp_sock
        self._tcp_sock = None

        for sock in (tcp_sock, udp_sock):
            if sock is not None:
                try:
                    sock.close()
                except OSError:
                    pass
        for t in self._threads:
            t.join(timeout=2.0)
        self._threads.clear()

    def __enter__(self) -> EchoServer:
        self.start()
        return self

    def __exit__(self, *_: object) -> None:
        self.stop()

    def _serve_tcp(self) -> None:
        assert self._tcp_sock is not None
        while not self._stop_event.is_set():
            try:
                conn, addr = self._tcp_sock.accept()
            except socket.timeout:
                continue
            except OSError:
                if self._stop_event.is_set():
                    break
                continue

            worker = threading.Thread(
                target=self._handle_tcp_client,
                args=(conn, addr),
                daemon=True,
            )
            worker.start()

    def _handle_tcp_client(self, conn: socket.socket, addr: tuple[str, int]) -> None:
        self._log(f"TCP {addr[0]}:{addr[1]} | Connected")
        rx_buf = bytearray()
        with conn:
            conn.settimeout(1.0)
            while not self._stop_event.is_set():
                try:
                    line = recv_line(conn, rx_buf)
                except socket.timeout:
                    continue
                except (OSError, ValueError):
                    break
                if line is None:
                    break
                try:
                    conn.sendall(line)
                except OSError:
                    break
                preview = line.decode("utf-8", errors="replace").rstrip("\r\n")
                self._log(f"TCP {addr[0]}:{addr[1]} | ECHO {preview!r} ({len(line)} bytes)")
        self._log(f"TCP {addr[0]}:{addr[1]} | Disconnected")

    def _serve_udp(self) -> None:
        assert self._udp_sock is not None
        while not self._stop_event.is_set():
            try:
                data, addr = self._udp_sock.recvfrom(BUFFER_SIZE)
            except socket.timeout:
                continue
            except ConnectionResetError:
                continue
            except OSError:
                if self._stop_event.is_set():
                    break
                continue

            with self._send_lock:
                sock = self._udp_sock
                if sock is None or self._stop_event.is_set():
                    break
                try:
                    sock.sendto(data, addr)
                except OSError:
                    continue

            preview = data.decode("utf-8", errors="replace").rstrip("\r\n")
            self._log(f"UDP {addr[0]}:{addr[1]} | ECHO {preview!r} ({len(data)} bytes)")


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Run the transport-layer Echo Server (TCP/UDP).")
    parser.add_argument("--host", default=DEFAULT_HOST, help="Bind IP address (default: 127.0.0.1)")
    parser.add_argument("--port", type=int, default=DEFAULT_ECHO_PORT, help="Bind port (default: 9101)")
    parser.add_argument(
        "--protocol",
        choices=("tcp", "udp", "both"),
        default="tcp",
        help="Transport protocol (default: tcp)",
    )
    parser.add_argument("--quiet", action="store_true", help="Suppress echo logs")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    server = EchoServer(
        host=args.host,
        port=args.port,
        protocol=args.protocol,
        quiet=args.quiet,
    )
    server.start()
    try:
        while True:
            time.sleep(0.5)
    except KeyboardInterrupt:
        print("\nShutting down Echo server...")
    finally:
        server.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
