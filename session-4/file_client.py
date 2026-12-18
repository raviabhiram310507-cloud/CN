"""TCP (SOCK_STREAM) client for reliable organizational file and text transfer."""

from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import socket
import time
from typing import Any

from transfer_protocol import (
    DEFAULT_HOST,
    DEFAULT_PORT,
    OP_DOWNLOAD,
    OP_LIST,
    OP_PING,
    OP_QUIT,
    OP_TEXT,
    OP_UPLOAD,
    STATUS_INTEGRITY_ERROR,
    STATUS_OK,
    encode_header,
    recv_header,
    sanitize_filename,
    sha256_bytes,
    sha256_file,
    stream_exact_to_file,
    stream_file_to_socket,
)

DEFAULT_DOWNLOAD_DIR = Path(__file__).with_name("downloads")


class FileClient:
    """Persistent TCP client for sharing text and files with ``FileServer``."""

    def __init__(
        self,
        host: str = DEFAULT_HOST,
        port: int = DEFAULT_PORT,
        name: str | None = None,
        timeout: float = 5.0,
    ) -> None:
        self.host = host
        self.port = port
        self.name = name.strip() if name else None
        self.timeout = timeout

        self._sock: socket.socket | None = None
        self._rx_buf = bytearray()

    def connect(self) -> None:
        """Open a TCP connection to ``FileServer``."""
        if self._sock is not None:
            return
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.settimeout(self.timeout)
        sock.connect((self.host, self.port))
        self._sock = sock
        self._rx_buf.clear()

    def close(self) -> None:
        """Close the TCP connection cleanly."""
        if self._sock is not None:
            try:
                self._sock.sendall(encode_header({"op": OP_QUIT, "sender": self.name}))
            except OSError:
                pass
            try:
                self._sock.close()
            except OSError:
                pass
            self._sock = None
            self._rx_buf.clear()

    def __enter__(self) -> FileClient:
        self.connect()
        return self

    def __exit__(self, *_: object) -> None:
        self.close()

    def _ensure_connected(self) -> socket.socket:
        if self._sock is None:
            self.connect()
        assert self._sock is not None
        return self._sock

    def _read_reply(self) -> dict[str, Any]:
        sock = self._ensure_connected()
        reply = recv_header(sock, self._rx_buf)
        if reply is None:
            raise ConnectionError("Server closed the TCP connection.")
        return reply

    def ping(self) -> tuple[dict[str, Any], float]:
        sock = self._ensure_connected()
        start = time.perf_counter()
        sock.sendall(encode_header({"op": OP_PING, "sender": self.name}))
        reply = self._read_reply()
        return reply, (time.perf_counter() - start) * 1000.0

    def list_files(self) -> tuple[dict[str, Any], float]:
        sock = self._ensure_connected()
        start = time.perf_counter()
        sock.sendall(encode_header({"op": OP_LIST, "sender": self.name}))
        reply = self._read_reply()
        return reply, (time.perf_counter() - start) * 1000.0

    def send_text(self, text: str, *, save_as: str | None = None) -> tuple[dict[str, Any], float]:
        sock = self._ensure_connected()
        raw = text.encode("utf-8")
        digest = sha256_bytes(raw)
        header: dict[str, Any] = {
            "op": OP_TEXT,
            "size": len(raw),
            "sha256": digest,
            "sender": self.name,
        }
        if save_as:
            header["save_as"] = save_as

        start = time.perf_counter()
        sock.sendall(encode_header(header))
        if raw:
            sock.sendall(raw)
        reply = self._read_reply()
        return reply, (time.perf_counter() - start) * 1000.0

    def upload_file(self, local_path: str | Path, *, remote_name: str | None = None) -> tuple[dict[str, Any], float]:
        src = Path(local_path)
        if not src.is_file():
            raise FileNotFoundError(f"Local file not found: {src}")

        target_name = remote_name or src.name
        safe_name = sanitize_filename(target_name)
        if safe_name is None:
            raise ValueError(f"Unsafe or invalid filename: {target_name!r}")

        size = src.stat().st_size
        digest = sha256_file(src)
        sock = self._ensure_connected()

        start = time.perf_counter()
        sock.sendall(
            encode_header(
                {
                    "op": OP_UPLOAD,
                    "filename": safe_name,
                    "size": size,
                    "sha256": digest,
                    "sender": self.name,
                }
            )
        )
        stream_file_to_socket(sock, src)
        reply = self._read_reply()
        return reply, (time.perf_counter() - start) * 1000.0

    def download_file(
        self,
        remote_name: str,
        dest_dir: str | Path = DEFAULT_DOWNLOAD_DIR,
    ) -> tuple[dict[str, Any], float]:
        safe_name = sanitize_filename(remote_name)
        if safe_name is None:
            raise ValueError(f"Unsafe or invalid filename: {remote_name!r}")

        out_dir = Path(dest_dir)
        out_dir.mkdir(parents=True, exist_ok=True)
        sock = self._ensure_connected()

        start = time.perf_counter()
        sock.sendall(
            encode_header(
                {
                    "op": OP_DOWNLOAD,
                    "filename": safe_name,
                    "sender": self.name,
                }
            )
        )
        reply = self._read_reply()
        if reply.get("status") != STATUS_OK:
            return reply, (time.perf_counter() - start) * 1000.0

        size = int(reply["size"])
        expected_hash = reply.get("sha256")
        part_path = out_dir / f".{safe_name}.part"
        final_path = out_dir / safe_name

        actual_hash = stream_exact_to_file(sock, self._rx_buf, size, part_path)
        elapsed_ms = (time.perf_counter() - start) * 1000.0

        if expected_hash and actual_hash != expected_hash:
            part_path.unlink(missing_ok=True)
            return {
                "status": STATUS_INTEGRITY_ERROR,
                "op": OP_DOWNLOAD,
                "filename": safe_name,
                "message": "Downloaded file failed SHA-256 integrity check.",
            }, elapsed_ms

        os.replace(part_path, final_path)
        return {
            "status": STATUS_OK,
            "op": OP_DOWNLOAD,
            "filename": safe_name,
            "size": size,
            "sha256": actual_hash,
            "saved_path": str(final_path),
            "message": f"Downloaded '{safe_name}' ({size} bytes, SHA-256 verified) to '{final_path}'.",
        }, elapsed_ms


def format_response(resp: dict[str, Any], elapsed_ms: float | None = None) -> str:
    """Format a server response into a readable summary."""
    lines = [
        f"Operation   : {resp.get('op', '')}",
        f"Status      : {resp.get('status', '')}",
    ]
    if elapsed_ms is not None:
        lines.append(f"Latency     : {elapsed_ms:.2f} ms")
    if resp.get("message"):
        lines.append(f"Message     : {resp['message']}")
    if resp.get("sha256"):
        lines.append(f"SHA-256     : {resp['sha256']}")
    if resp.get("saved_path"):
        lines.append(f"Saved Path  : {resp['saved_path']}")

    if isinstance(resp.get("files"), list):
        files = resp["files"]
        lines.append(f"Shared Files ({len(files)}):")
        if not files:
            lines.append("  (empty)")
        for item in files:
            lines.append(
                f"  - {item['name']}  ({item['size']} bytes, sha256={item['sha256'][:12]}..., {item['modified']})"
            )
    return "\n".join(lines)


def _print_help() -> None:
    print(
        "Commands (type values directly without < > or [ ] brackets):\n"
        "  :list                        List files in the organization repository\n"
        "  :upload <local_file>         Upload a local file with SHA-256 verification\n"
        "  :download <file> [dest_dir]  Download a file (default folder: downloads/)\n"
        "  :save <file> <text>          Transfer text and save it as a file on the server\n"
        "  :text <message>              Transfer a text message reliably over TCP\n"
        "  <message>                    Shortcut for :text <message>\n"
        "  :ping                        Measure TCP round-trip latency (RTT)\n"
        "  :help                        Show this help message\n"
        "  :quit                        Disconnect and exit"
    )


def run_interactive(client: FileClient) -> int:
    """Run an interactive Command Prompt file/text sharing session."""
    print(
        f"TCP File & Text Client targeting {client.host}:{client.port} (SOCK_STREAM).\n"
        "Make sure 'python file_server.py' is running in another terminal."
    )
    try:
        client.connect()
        print("Connected to TCP File/Text Server.")
    except OSError as exc:
        print(f"Error connecting to server: {exc}")
        return 1

    print("Type ':list', ':upload <path>', ':download <name>', ':text <msg>', or ':help'.")

    while True:
        try:
            raw_line = input("files[tcp]> ").strip()
        except (EOFError, KeyboardInterrupt):
            print("\nDisconnecting...")
            return 0

        if not raw_line:
            continue

        lower = raw_line.lower()
        if lower in (":quit", ":q", "quit", "exit"):
            return 0
        if lower in (":help", "help", "?"):
            _print_help()
            continue

        try:
            if lower in (":list", ":ls", "ls"):
                resp, rtt = client.list_files()
                print()
                print(format_response(resp, elapsed_ms=rtt))
                print()
                continue

            if lower == ":ping":
                resp, rtt = client.ping()
                print(f"PONG ({rtt:.2f} ms)")
                continue

            if lower.startswith(":upload "):
                path_arg = raw_line.split(maxsplit=1)[1].strip().strip('"')
                resp, rtt = client.upload_file(path_arg)
                print()
                print(format_response(resp, elapsed_ms=rtt))
                print()
                continue

            if lower.startswith(":download "):
                parts = raw_line.split(maxsplit=2)
                if len(parts) < 2 or not parts[1].strip():
                    print("Usage: :download <filename> [dest_dir]")
                    continue
                filename = parts[1].strip().strip('"')
                dest = parts[2].strip().strip('"') if len(parts) == 3 else DEFAULT_DOWNLOAD_DIR
                resp, rtt = client.download_file(filename, dest_dir=dest)
                print()
                print(format_response(resp, elapsed_ms=rtt))
                print()
                continue

            if lower.startswith(":save "):
                parts = raw_line.split(maxsplit=2)
                if len(parts) < 3 or not parts[2].strip():
                    print("Usage: :save <filename> <text>")
                    continue
                resp, rtt = client.send_text(parts[2], save_as=parts[1].strip())
                print()
                print(format_response(resp, elapsed_ms=rtt))
                print()
                continue

            text_payload = raw_line.split(maxsplit=1)[1] if lower.startswith(":text ") else raw_line
            resp, rtt = client.send_text(text_payload)
            print()
            print(format_response(resp, elapsed_ms=rtt))
            print()
        except (FileNotFoundError, ValueError) as exc:
            print(f"Input error: {exc}")
        except (socket.timeout, ConnectionError, OSError) as exc:
            print(f"Network error: {exc}")
            return 1


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Connect to the TCP File & Text Sharing Server.")
    parser.add_argument("--host", default=DEFAULT_HOST, help="Server IP address (default: 127.0.0.1)")
    parser.add_argument("--port", type=int, default=DEFAULT_PORT, help="Server TCP port (default: 9204)")
    parser.add_argument("--name", help="Client identifier (e.g. client1)")
    parser.add_argument("--list", action="store_true", help="List shared files and exit")
    parser.add_argument("--text", help="Send a text message reliably and exit")
    parser.add_argument("--save-as", help="Save --text payload on server under this filename")
    parser.add_argument("--upload", help="Upload a local file path to the server and exit")
    parser.add_argument("--download", help="Download a file from the server and exit")
    parser.add_argument("--out", default=str(DEFAULT_DOWNLOAD_DIR), help="Download destination directory")
    parser.add_argument("--timeout", type=float, default=5.0, help="TCP socket timeout in seconds")
    parser.add_argument("--json", action="store_true", help="Print raw JSON response")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    single_shot = any((args.list, args.text, args.upload, args.download))
    with FileClient(
        host=args.host,
        port=args.port,
        name=args.name,
        timeout=args.timeout,
    ) as client:
        if not single_shot:
            return run_interactive(client)

        try:
            if args.list:
                resp, rtt = client.list_files()
            elif args.text is not None:
                resp, rtt = client.send_text(args.text, save_as=args.save_as)
            elif args.upload:
                resp, rtt = client.upload_file(args.upload)
            else:
                resp, rtt = client.download_file(args.download, dest_dir=args.out)
        except (FileNotFoundError, ValueError, socket.timeout, ConnectionError, OSError) as exc:
            print(f"Error: {exc}")
            return 1

    if args.json:
        print(json.dumps(resp, indent=2))
    else:
        print(format_response(resp, elapsed_ms=rtt))
    return 0 if resp.get("status") == STATUS_OK else 2


if __name__ == "__main__":
    raise SystemExit(main())
