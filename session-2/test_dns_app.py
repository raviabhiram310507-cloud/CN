"""Unit and socket integration tests for the DNS client-server application."""

from __future__ import annotations

import socket
import threading
import time
import unittest
from unittest.mock import patch

from dns_client import DNSClient
from dns_protocol import (
    STATUS_FORMERR,
    STATUS_NOERROR,
    STATUS_NOTIMP,
    STATUS_NXDOMAIN,
    STATUS_SERVFAIL,
    decode_request,
    decode_response,
    is_valid_domain,
    normalize_domain,
    recv_line,
)
from dns_server import DNSResolver, DNSServer


SAMPLE_RECORDS = {
    "localhost": {"A": ["127.0.0.1"], "AAAA": ["::1"], "ttl": 60},
    "web.local": {"A": ["192.168.1.20", "192.168.1.21"], "AAAA": ["fd00::20"], "ttl": 10},
    "cdn.local": {"CNAME": "web.local", "ttl": 5},
    "loop1.local": {"CNAME": "loop2.local", "ttl": 10},
    "loop2.local": {"CNAME": "loop1.local", "ttl": 10},
    "short.local": {"A": ["10.0.0.5"], "ttl": 1},
}


class TestProtocolHelpers(unittest.TestCase):
    def test_domain_normalization_and_validation(self) -> None:
        self.assertEqual(normalize_domain("  Example.COM. "), "example.com")
        self.assertTrue(is_valid_domain("localhost"))
        self.assertTrue(is_valid_domain("sub-1.example.com."))
        self.assertFalse(is_valid_domain(""))
        self.assertFalse(is_valid_domain("-bad.example.com"))
        self.assertFalse(is_valid_domain("bad..example.com"))
        self.assertFalse(is_valid_domain("bad domain.com"))

    def test_decode_json_and_plain_text_requests(self) -> None:
        req, err = decode_request(b'{"id": 42, "domain": "Web.Local.", "record_type": "aaaa"}\n')
        self.assertIsNone(err)
        self.assertEqual(req, {"id": 42, "domain": "web.local", "record_type": "AAAA"})

        req, err = decode_request(b"cdn.local")
        self.assertIsNone(err)
        self.assertEqual(req, {"id": None, "domain": "cdn.local", "record_type": "A"})

        req, err = decode_request(b"web.local AAAA")
        self.assertIsNone(err)
        self.assertEqual(req, {"id": None, "domain": "web.local", "record_type": "AAAA"})

        req, err = decode_request(b"{bad json")
        self.assertIsNone(req)
        self.assertIsNotNone(err)


class TestDNSResolver(unittest.TestCase):
    def test_local_records_and_cname_resolution(self) -> None:
        resolver = DNSResolver(records=SAMPLE_RECORDS, allow_upstream=False)

        res_a = resolver.resolve("web.local", "A")
        self.assertEqual(res_a["status"], STATUS_NOERROR)
        self.assertEqual(res_a["source"], "LOCAL")
        self.assertEqual(res_a["answers"], ["192.168.1.20", "192.168.1.21"])

        res_cname_a = resolver.resolve("cdn.local", "A")
        self.assertEqual(res_cname_a["status"], STATUS_NOERROR)
        self.assertEqual(res_cname_a["cname_chain"], ["web.local"])
        self.assertEqual(res_cname_a["answers"], ["192.168.1.20", "192.168.1.21"])
        self.assertEqual(res_cname_a["ttl"], 5)

        res_cname = resolver.resolve("cdn.local", "CNAME")
        self.assertEqual(res_cname["status"], STATUS_NOERROR)
        self.assertEqual(res_cname["answers"], ["web.local"])

        res_any = resolver.resolve("cdn.local", "ANY")
        self.assertEqual(res_any["status"], STATUS_NOERROR)
        self.assertIn("A", res_any["records"])
        self.assertIn("AAAA", res_any["records"])
        self.assertEqual(res_any["records"]["CNAME"], ["web.local"])

    def test_error_statuses_and_cname_loop(self) -> None:
        resolver = DNSResolver(records=SAMPLE_RECORDS, allow_upstream=False)

        self.assertEqual(resolver.resolve("missing.local", "A")["status"], STATUS_NXDOMAIN)
        self.assertEqual(resolver.resolve("invalid host", "A")["status"], STATUS_FORMERR)
        self.assertEqual(resolver.resolve("web.local", "MX")["status"], STATUS_NOTIMP)
        self.assertEqual(resolver.resolve("loop1.local", "A")["status"], STATUS_SERVFAIL)

    def test_cache_hit_and_ttl_expiration(self) -> None:
        resolver = DNSResolver(records=SAMPLE_RECORDS, allow_upstream=False)

        first = resolver.resolve("short.local", "A")
        self.assertEqual(first["source"], "LOCAL")

        second = resolver.resolve("short.local", "A")
        self.assertEqual(second["source"], "CACHE")
        self.assertEqual(second["answers"], ["10.0.0.5"])

        time.sleep(1.1)
        third = resolver.resolve("short.local", "A")
        self.assertEqual(third["source"], "LOCAL")

    def test_upstream_fallback_mocked(self) -> None:
        resolver = DNSResolver(records={}, allow_upstream=True, default_ttl=30)
        fake_addrinfo = [
            (socket.AF_INET, socket.SOCK_STREAM, 6, "", ("93.184.216.34", 0)),
            (socket.AF_INET, socket.SOCK_STREAM, 6, "", ("93.184.216.34", 0)),
        ]
        with patch("dns_server.socket.getaddrinfo", return_value=fake_addrinfo):
            res = resolver.resolve("example.com", "A")
        self.assertEqual(res["status"], STATUS_NOERROR)
        self.assertEqual(res["source"], "UPSTREAM")
        self.assertEqual(res["answers"], ["93.184.216.34"])

        cached = resolver.resolve("example.com", "A")
        self.assertEqual(cached["source"], "CACHE")


class TestDNSSocketIntegration(unittest.TestCase):
    def setUp(self) -> None:
        self.resolver = DNSResolver(records=SAMPLE_RECORDS, allow_upstream=False)
        self.server = DNSServer(
            host="127.0.0.1",
            port=0,
            protocol="both",
            resolver=self.resolver,
            quiet=True,
        )
        self.server.start()
        self.client = DNSClient(host="127.0.0.1", port=self.server.port, timeout=3.0)

    def tearDown(self) -> None:
        self.server.stop()

    def test_udp_and_tcp_queries(self) -> None:
        udp_resp, udp_ms = self.client.query("web.local", "A", protocol="udp")
        self.assertEqual(udp_resp["status"], STATUS_NOERROR)
        self.assertEqual(udp_resp["source"], "LOCAL")
        self.assertEqual(udp_resp["answers"], ["192.168.1.20", "192.168.1.21"])
        self.assertGreaterEqual(udp_ms, 0.0)

        tcp_resp, _ = self.client.query("web.local", "A", protocol="tcp")
        self.assertEqual(tcp_resp["status"], STATUS_NOERROR)
        self.assertEqual(tcp_resp["source"], "CACHE")
        self.assertEqual(tcp_resp["answers"], ["192.168.1.20", "192.168.1.21"])

        nx_resp, _ = self.client.query("unknown.local", "A", protocol="tcp")
        self.assertEqual(nx_resp["status"], STATUS_NXDOMAIN)

    def test_plain_text_raw_socket_queries(self) -> None:
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as udp_sock:
            udp_sock.settimeout(2.0)
            udp_sock.sendto(b"localhost AAAA", ("127.0.0.1", self.server.port))
            raw, _ = udp_sock.recvfrom(4096)
        resp = decode_response(raw)
        self.assertEqual(resp["status"], STATUS_NOERROR)
        self.assertEqual(resp["answers"], ["::1"])

        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as tcp_sock:
            tcp_sock.settimeout(2.0)
            tcp_sock.connect(("127.0.0.1", self.server.port))
            tcp_sock.sendall(b"cdn.local\n")
            raw = recv_line(tcp_sock)
        resp = decode_response(raw)
        self.assertEqual(resp["status"], STATUS_NOERROR)
        self.assertEqual(resp["answers"], ["192.168.1.20", "192.168.1.21"])

    def test_concurrent_clients(self) -> None:
        errors: list[Exception] = []
        results: list[str] = []
        lock = threading.Lock()

        def worker(idx: int) -> None:
            proto = "udp" if idx % 2 == 0 else "tcp"
            try:
                resp, _ = self.client.query("cdn.local", "A", protocol=proto)
                with lock:
                    results.append(resp["status"])
            except Exception as exc:  # pragma: no cover
                with lock:
                    errors.append(exc)

        threads = [threading.Thread(target=worker, args=(i,)) for i in range(16)]
        for t in threads:
            t.start()
        for t in threads:
            t.join(timeout=5.0)

        self.assertEqual(errors, [])
        self.assertEqual(results, [STATUS_NOERROR] * 16)


if __name__ == "__main__":
    unittest.main(verbosity=2)
