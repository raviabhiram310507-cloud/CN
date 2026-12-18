"""Unit and TCP integration tests for Session 4 (Organizational File & Text Transfer)."""

from __future__ import annotations

from pathlib import Path
import socket
import tempfile
import threading
import unittest

from file_client import FileClient
from file_server import FileServer
from transfer_protocol import (
    OP_UPLOAD,
    STATUS_INTEGRITY_ERROR,
    STATUS_NOT_FOUND,
    STATUS_OK,
    encode_header,
    recv_exact,
    recv_header,
    sanitize_filename,
    sha256_bytes,
)


class TestTransferProtocol(unittest.TestCase):
    def test_sanitize_filename_blocks_traversal(self) -> None:
        self.assertEqual(sanitize_filename("report_2026.pdf"), "report_2026.pdf")
        self.assertEqual(sanitize_filename("  team notes.txt "), "team notes.txt")
        self.assertIsNone(sanitize_filename(""))
        self.assertIsNone(sanitize_filename("../secret.txt"))
        self.assertIsNone(sanitize_filename(r"sub\file.txt"))
        self.assertIsNone(sanitize_filename("sub/file.txt"))
        self.assertIsNone(sanitize_filename("C:\\Windows\\win.ini"))

    def test_recv_header_and_exact_preserves_stream_boundary(self) -> None:
        s1, s2 = socket.socketpair()
        try:
            payload = b"\x00\x01\x02BINARY_DATA\xff"
            s1.sendall(encode_header({"op": "TEXT", "size": len(payload)}) + payload)
            s1.close()
            buf = bytearray()
            hdr = recv_header(s2, buf)
            self.assertEqual(hdr, {"op": "TEXT", "size": len(payload)})
            body = recv_exact(s2, buf, hdr["size"])
            self.assertEqual(body, payload)
        finally:
            s2.close()


class TestFileTransferIntegration(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        self.shared_dir = self.root / "shared"
        self.local_dir = self.root / "local"
        self.dl_dir = self.root / "downloads"
        self.shared_dir.mkdir()
        self.local_dir.mkdir()
        self.dl_dir.mkdir()
        (self.shared_dir / "org_notice.txt").write_text("Org policy v1\n", encoding="utf-8")

        self.server = FileServer(host="127.0.0.1", port=0, shared_dir=self.shared_dir, quiet=True)
        self.server.start()

    def tearDown(self) -> None:
        self.server.stop()
        self.tmp.cleanup()

    def test_list_text_upload_and_download_roundtrip(self) -> None:
        binary_sample = Path(self.local_dir / "archive.bin")
        raw_bytes = bytes(range(256)) * 400  # ~100 KiB > CHUNK_SIZE
        binary_sample.write_bytes(raw_bytes)

        with FileClient("127.0.0.1", self.server.port, name="client1", timeout=5.0) as client:
            pong, rtt = client.ping()
            self.assertEqual(pong["status"], STATUS_OK)
            self.assertGreaterEqual(rtt, 0.0)

            ls1, _ = client.list_files()
            self.assertEqual(ls1["file_count"], 1)
            self.assertEqual(ls1["files"][0]["name"], "org_notice.txt")

            txt_resp, _ = client.send_text("Q4 budget approved", save_as="memo.txt")
            self.assertEqual(txt_resp["status"], STATUS_OK)
            self.assertEqual(txt_resp["saved_as"], "memo.txt")
            self.assertEqual((self.shared_dir / "memo.txt").read_text(encoding="utf-8"), "Q4 budget approved")

            up_resp, _ = client.upload_file(binary_sample)
            self.assertEqual(up_resp["status"], STATUS_OK)
            self.assertEqual(up_resp["size"], len(raw_bytes))
            self.assertEqual(up_resp["sha256"], sha256_bytes(raw_bytes))

            dl_resp, _ = client.download_file("archive.bin", dest_dir=self.dl_dir)
            self.assertEqual(dl_resp["status"], STATUS_OK)
            self.assertEqual((self.dl_dir / "archive.bin").read_bytes(), raw_bytes)

            missing_resp, _ = client.download_file("missing.docx", dest_dir=self.dl_dir)
            self.assertEqual(missing_resp["status"], STATUS_NOT_FOUND)

    def test_corrupted_upload_rejected_by_sha256(self) -> None:
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
            sock.settimeout(3.0)
            sock.connect(("127.0.0.1", self.server.port))
            payload = b"actual content"
            sock.sendall(
                encode_header(
                    {
                        "op": OP_UPLOAD,
                        "filename": "corrupt.txt",
                        "size": len(payload),
                        "sha256": "0" * 64,
                    }
                )
                + payload
            )
            reply = recv_header(sock, bytearray())
            self.assertIsNotNone(reply)
            self.assertEqual(reply["status"], STATUS_INTEGRITY_ERROR)
            self.assertFalse((self.shared_dir / "corrupt.txt").exists())

    def test_concurrent_clients_sharing_files(self) -> None:
        errors: list[Exception] = []

        def worker(idx: int) -> None:
            try:
                src = self.local_dir / f"doc_{idx}.txt"
                content = f"Department {idx} report\n" * 50
                src.write_text(content, encoding="utf-8")
                out_dir = self.dl_dir / f"c{idx}"
                with FileClient("127.0.0.1", self.server.port, name=f"client{idx}", timeout=5.0) as client:
                    up_resp, _ = client.upload_file(src)
                    assert up_resp["status"] == STATUS_OK
                    dl_resp, _ = client.download_file(f"doc_{idx}.txt", dest_dir=out_dir)
                    assert dl_resp["status"] == STATUS_OK
                    assert (out_dir / f"doc_{idx}.txt").read_text(encoding="utf-8") == content
            except Exception as exc:  # pragma: no cover
                errors.append(exc)

        threads = [threading.Thread(target=worker, args=(i,)) for i in range(6)]
        for t in threads:
            t.start()
        for t in threads:
            t.join(timeout=8.0)
        self.assertEqual(errors, [])


if __name__ == "__main__":
    unittest.main()
