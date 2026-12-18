"""Multi-threaded TCP (SOCK_STREAM) organizational file and text sharing server."""

from __future__ import annotations

import argparse
from collections import deque
import os
from pathlib import Path
import socket
import threading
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
    STATUS_BAD_REQUEST,
    STATUS_INTEGRITY_ERROR,
    STATUS_NOT_FOUND,
    STATUS_OK,
    STATUS_UNSUPPORTED,
    encode_header,
    recv_exact,
    recv_header,
    sanitize_filename,
    sha256_bytes,
    sha256_file,
    stream_exact_to_file,
    stream_file_to_socket,
)

DEFAULT_SHARED_DIR = Path(__file__).with_name("shared_files")
MAX_FILE_BYTES = 50 * 1024 * 1024  # 50 MiB safety limit


class FileServer:
    """Reliable TCP server for transferring files and text within an organization."""

    def __init__(
        self,
        host: str = DEFAULT_HOST,
        port: int = DEFAULT_PORT,
        shared_dir: str | Path = DEFAULT_SHARED_DIR,
        quiet: bool = False,
    ) -> None:
        self.host = host
        self.port = port
        self.shared_dir = Path(shared_dir)
        self.shared_dir.mkdir(parents=True, exist_ok=True)
        self.quiet = quiet

        self._sock: socket.socket | None = None
        self._stop_event = threading.Event()
        self._accept_thread: threading.Thread | None = None
        self._storage_lock = threading.Lock()
        self._log_lock = threading.Lock()
        self.received_texts: deque[dict[str, Any]] = deque(maxlen=50)

    def _log(self, msg: str) -> None:
        if self.quiet:
            return
        ts = time.strftime("%H:%M:%S")
        with self._log_lock:
            print(f"[{ts}] {msg}", flush=True)

    def start(self) -> None:
        """Bind TCP listening socket and begin accepting client transfers."""
        if self._sock is not None:
            raise RuntimeError("File server is already running.")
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
        self._log(
            f"TCP File/Text Server listening on {self.host}:{self.port} "
            f"(shared_dir='{self.shared_dir}')"
        )

    def stop(self) -> None:
        """Close the listening socket and wait for the accept thread."""
        self._stop_event.set()
        sock = self._sock
        self._sock = None
        if sock is not None:
            try:
                sock.close()
            except OSError:
                pass
        if self._accept_thread is not None:
            self._accept_thread.join(timeout=2.0)
            self._accept_thread = None

    def __enter__(self) -> FileServer:
        self.start()
        return self

    def __exit__(self, *_: object) -> None:
        self.stop()

    def _list_files(self) -> list[dict[str, Any]]:
        entries: list[dict[str, Any]] = []
        with self._storage_lock:
            for item in sorted(self.shared_dir.iterdir(), key=lambda p: p.name.lower()):
                if not item.is_file() or item.name.endswith(".part"):
                    continue
                stat = item.stat()
                entries.append(
                    {
                        "name": item.name,
                        "size": stat.st_size,
                        "sha256": sha256_file(item),
                        "modified": time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(stat.st_mtime)),
                    }
                )
        return entries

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
        endpoint = f"{addr[0]}:{addr[1]}"
        self._log(f"TCP {endpoint} | Connected")
        rx_buf = bytearray()

        with conn:
            conn.settimeout(5.0)
            while not self._stop_event.is_set():
                try:
                    header = recv_header(conn, rx_buf)
                except socket.timeout:
                    continue
                except (OSError, ValueError, ConnectionError) as exc:
                    if not self._stop_event.is_set():
                        self._log(f"TCP {endpoint} | Protocol error: {exc}")
                    break

                if header is None:
                    break

                op = str(header.get("op", "")).strip().upper()
                sender = str(header.get("sender") or f"client-{addr[1]}").strip()

                if op == OP_PING:
                    conn.sendall(encode_header({"status": STATUS_OK, "op": "PONG", "message": "pong"}))
                    continue

                if op == OP_QUIT:
                    conn.sendall(encode_header({"status": STATUS_OK, "op": OP_QUIT, "message": "Goodbye."}))
                    break

                if op == OP_LIST:
                    files = self._list_files()
                    conn.sendall(
                        encode_header(
                            {
                                "status": STATUS_OK,
                                "op": OP_LIST,
                                "file_count": len(files),
                                "files": files,
                            }
                        )
                    )
                    self._log(f"TCP {endpoint} | LIST ({len(files)} file(s))")
                    continue

                if op == OP_TEXT:
                    size = header.get("size")
                    expected_hash = header.get("sha256")
                    save_as_raw = header.get("save_as")
                    if not isinstance(size, int) or size < 0 or size > MAX_FILE_BYTES:
                        conn.sendall(
                            encode_header(
                                {
                                    "status": STATUS_BAD_REQUEST,
                                    "op": OP_TEXT,
                                    "message": "Invalid text payload size.",
                                }
                            )
                        )
                        break

                    safe_save_name: str | None = None
                    if save_as_raw is not None:
                        if not isinstance(save_as_raw, str):
                            conn.sendall(
                                encode_header(
                                    {
                                        "status": STATUS_BAD_REQUEST,
                                        "op": OP_TEXT,
                                        "message": "Invalid 'save_as' filename.",
                                    }
                                )
                            )
                            break
                        safe_save_name = sanitize_filename(save_as_raw)
                        if safe_save_name is None:
                            conn.sendall(
                                encode_header(
                                    {
                                        "status": STATUS_BAD_REQUEST,
                                        "op": OP_TEXT,
                                        "message": "Unsafe 'save_as' filename.",
                                    }
                                )
                            )
                            break

                    try:
                        raw_bytes = recv_exact(conn, rx_buf, size)
                    except (ConnectionError, OSError, ValueError):
                        break

                    actual_hash = sha256_bytes(raw_bytes)
                    if expected_hash and expected_hash != actual_hash:
                        conn.sendall(
                            encode_header(
                                {
                                    "status": STATUS_INTEGRITY_ERROR,
                                    "op": OP_TEXT,
                                    "message": "SHA-256 checksum mismatch for text transfer.",
                                }
                            )
                        )
                        self._log(f"TCP {endpoint} | TEXT checksum mismatch")
                        continue

                    text_value = raw_bytes.decode("utf-8", errors="replace")
                    saved_path: str | None = None
                    if safe_save_name is not None:
                        target = self.shared_dir / safe_save_name
                        with self._storage_lock:
                            target.write_bytes(raw_bytes)
                        saved_path = safe_save_name

                    self.received_texts.append(
                        {
                            "sender": sender,
                            "text": text_value,
                            "bytes": size,
                            "sha256": actual_hash,
                            "saved_as": saved_path,
                        }
                    )
                    conn.sendall(
                        encode_header(
                            {
                                "status": STATUS_OK,
                                "op": OP_TEXT,
                                "bytes": size,
                                "sha256": actual_hash,
                                "saved_as": saved_path,
                                "message": (
                                    f"Text verified and saved as '{saved_path}'."
                                    if saved_path
                                    else "Text received and verified via SHA-256."
                                ),
                            }
                        )
                    )
                    preview = text_value.replace("\n", " ")[:60]
                    self._log(
                        f"TCP {endpoint} | TEXT {sender} ({size} bytes, sha256={actual_hash[:12]}): {preview!r}"
                    )
                    continue

                if op == OP_UPLOAD:
                    raw_name = header.get("filename")
                    size = header.get("size")
                    expected_hash = header.get("sha256")
                    safe_name = sanitize_filename(raw_name) if isinstance(raw_name, str) else None
                    if safe_name is None or not isinstance(size, int) or size < 0 or size > MAX_FILE_BYTES:
                        conn.sendall(
                            encode_header(
                                {
                                    "status": STATUS_BAD_REQUEST,
                                    "op": OP_UPLOAD,
                                    "message": "Invalid filename or file size.",
                                }
                            )
                        )
                        break

                    part_path = self.shared_dir / f".{safe_name}.{threading.get_ident()}.part"
                    target_path = self.shared_dir / safe_name
                    try:
                        actual_hash = stream_exact_to_file(conn, rx_buf, size, part_path)
                    except (ConnectionError, OSError, ValueError):
                        part_path.unlink(missing_ok=True)
                        break

                    if expected_hash and expected_hash != actual_hash:
                        part_path.unlink(missing_ok=True)
                        conn.sendall(
                            encode_header(
                                {
                                    "status": STATUS_INTEGRITY_ERROR,
                                    "op": OP_UPLOAD,
                                    "filename": safe_name,
                                    "message": "SHA-256 checksum mismatch; upload discarded.",
                                }
                            )
                        )
                        self._log(f"TCP {endpoint} | UPLOAD '{safe_name}' integrity error")
                        continue

                    with self._storage_lock:
                        os.replace(part_path, target_path)

                    conn.sendall(
                        encode_header(
                            {
                                "status": STATUS_OK,
                                "op": OP_UPLOAD,
                                "filename": safe_name,
                                "size": size,
                                "sha256": actual_hash,
                                "message": f"Uploaded '{safe_name}' ({size} bytes, SHA-256 verified).",
                            }
                        )
                    )
                    self._log(
                        f"TCP {endpoint} | UPLOAD '{safe_name}' by {sender} "
                        f"({size} bytes, sha256={actual_hash[:12]})"
                    )
                    continue

                if op == OP_DOWNLOAD:
                    raw_name = header.get("filename")
                    safe_name = sanitize_filename(raw_name) if isinstance(raw_name, str) else None
                    if safe_name is None:
                        conn.sendall(
                            encode_header(
                                {
                                    "status": STATUS_BAD_REQUEST,
                                    "op": OP_DOWNLOAD,
                                    "message": "Invalid filename requested.",
                                }
                            )
                        )
                        continue

                    target_path = self.shared_dir / safe_name
                    with self._storage_lock:
                        if not target_path.is_file():
                            conn.sendall(
                                encode_header(
                                    {
                                        "status": STATUS_NOT_FOUND,
                                        "op": OP_DOWNLOAD,
                                        "filename": safe_name,
                                        "message": f"File '{safe_name}' not found in shared repository.",
                                    }
                                )
                            )
                            self._log(f"TCP {endpoint} | DOWNLOAD '{safe_name}' -> NOT_FOUND")
                            continue

                        file_size = target_path.stat().st_size
                        file_hash = sha256_file(target_path)
                        conn.sendall(
                            encode_header(
                                {
                                    "status": STATUS_OK,
                                    "op": OP_DOWNLOAD,
                                    "filename": safe_name,
                                    "size": file_size,
                                    "sha256": file_hash,
                                }
                            )
                        )
                        sent_bytes = stream_file_to_socket(conn, target_path)

                    self._log(
                        f"TCP {endpoint} | DOWNLOAD '{safe_name}' to {sender} "
                        f"({sent_bytes} bytes, sha256={file_hash[:12]})"
                    )
                    continue

                conn.sendall(
                    encode_header(
                        {
                            "status": STATUS_UNSUPPORTED,
                            "op": op,
                            "message": f"Unsupported operation '{op}'.",
                        }
                    )
                )

        self._log(f"TCP {endpoint} | Disconnected")


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Run the TCP organizational file & text sharing server.")
    parser.add_argument("--host", default=DEFAULT_HOST, help="Bind IP address (default: 127.0.0.1)")
    parser.add_argument("--port", type=int, default=DEFAULT_PORT, help="Bind TCP port (default: 9204)")
    parser.add_argument(
        "--shared-dir",
        default=str(DEFAULT_SHARED_DIR),
        help="Directory for shared organization files",
    )
    parser.add_argument("--quiet", action="store_true", help="Suppress server transfer logs")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    server = FileServer(
        host=args.host,
        port=args.port,
        shared_dir=args.shared_dir,
        quiet=args.quiet,
    )
    server.start()
    try:
        while True:
            time.sleep(0.5)
    except KeyboardInterrupt:
        print("\nShutting down TCP File/Text server...")
    finally:
        server.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
