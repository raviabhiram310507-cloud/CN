"""Unit and socket integration tests for Session 5 (Echo & TCP Chat apps)."""

from __future__ import annotations

import socket
import threading
import unittest

from chat_client import ChatClient
from chat_server import (
    MSG_CHAT,
    MSG_DM,
    MSG_JOIN,
    MSG_LEAVE,
    MSG_PING,
    MSG_USERS,
    STATUS_NOT_FOUND,
    STATUS_OK,
    ChatServer,
    decode_chat_request,
)
from echo_client import EchoClient
from echo_server import EchoServer
from transport_helpers import decode_line, encode_line, is_valid_name, normalize_name, recv_line


class TestTransportHelpers(unittest.TestCase):
    def test_name_validation_and_line_framing(self) -> None:
        self.assertEqual(normalize_name("  client1  "), "client1")
        self.assertTrue(is_valid_name("client1"))
        self.assertTrue(is_valid_name("user_01.net"))
        self.assertFalse(is_valid_name(""))
        self.assertFalse(is_valid_name("bad name"))

        encoded = encode_line({"type": "PING", "seq": 1})
        self.assertTrue(encoded.endswith(b"\n"))
        self.assertEqual(decode_line(encoded), {"type": "PING", "seq": 1})

    def test_recv_line_handles_coalesced_tcp_frames(self) -> None:
        s1, s2 = socket.socketpair()
        try:
            s1.sendall(b'{"a":1}\n{"b":2}\npartial')
            s1.close()
            buf = bytearray()
            self.assertEqual(recv_line(s2, buf), b'{"a":1}\n')
            self.assertEqual(recv_line(s2, buf), b'{"b":2}\n')
            self.assertEqual(recv_line(s2, buf), b"partial")
            self.assertIsNone(recv_line(s2, buf))
        finally:
            s2.close()


class TestEchoServerAndClient(unittest.TestCase):
    def test_tcp_echo_and_concurrent_clients(self) -> None:
        with EchoServer(host="127.0.0.1", port=0, protocol="tcp", quiet=True) as server:
            with (
                EchoClient("127.0.0.1", server.port, protocol="tcp", timeout=2.0) as c1,
                EchoClient("127.0.0.1", server.port, protocol="tcp", timeout=2.0) as c2,
            ):
                reply1, rtt1, n1 = c1.echo("Hello TCP Echo!")
                self.assertEqual(reply1, "Hello TCP Echo!")
                self.assertGreaterEqual(rtt1, 0.0)
                self.assertEqual(n1, len("Hello TCP Echo!\n"))

                reply2, _, _ = c2.echo("Second client message")
                self.assertEqual(reply2, "Second client message")

    def test_udp_and_dual_protocol_echo(self) -> None:
        with EchoServer(host="127.0.0.1", port=0, protocol="both", quiet=True) as server:
            with (
                EchoClient("127.0.0.1", server.port, protocol="tcp", timeout=2.0) as tcp_client,
                EchoClient("127.0.0.1", server.port, protocol="udp", timeout=2.0) as udp_client,
            ):
                tcp_reply, _, _ = tcp_client.echo("via TCP")
                udp_reply, _, n_udp = udp_client.echo("via UDP")
                self.assertEqual(tcp_reply, "via TCP")
                self.assertEqual(udp_reply, "via UDP")
                self.assertEqual(n_udp, len(b"via UDP"))


class TestChatServerAndClient(unittest.TestCase):
    def test_decode_chat_request_json_and_plaintext(self) -> None:
        req, err = decode_chat_request(b"JOIN client1\n")
        self.assertIsNone(err)
        self.assertEqual(req["type"], MSG_JOIN)
        self.assertEqual(req["payload"]["name"], "client1")

        req, err = decode_chat_request(b"PING\n")
        self.assertIsNone(err)
        self.assertEqual(req["type"], MSG_PING)

        req, err = decode_chat_request(b"hello chat\n")
        self.assertIsNone(err)
        self.assertEqual(req["type"], MSG_CHAT)
        self.assertEqual(req["payload"]["text"], "hello chat")

        req, err = decode_chat_request(b"{bad json\n")
        self.assertIsNone(req)
        self.assertIsNotNone(err)

    def test_multi_client_chat_dm_users_and_leave(self) -> None:
        c2_events: list[dict] = []
        c2_got_dm = threading.Event()
        c2_got_leave = threading.Event()

        def on_c2_event(pkt: dict) -> None:
            c2_events.append(pkt)
            if pkt.get("type") == MSG_DM:
                c2_got_dm.set()
            if pkt.get("type") == MSG_LEAVE:
                c2_got_leave.set()

        with ChatServer(host="127.0.0.1", port=0, quiet=True) as server:
            with (
                ChatClient("127.0.0.1", server.port, name="client1", timeout=2.0) as c1,
                ChatClient("127.0.0.1", server.port, name="client2", timeout=2.0) as c2,
            ):
                c2.start_listener(on_broadcast=on_c2_event)

                j1, _ = c1.join()
                self.assertEqual(j1["status"], STATUS_OK)
                j2, _ = c2.join()
                self.assertEqual(j2["status"], STATUS_OK)
                self.assertEqual(j2["data"]["user_count"], 2)

                chat_resp, _ = c1.send_chat("Hello via TCP!")
                self.assertEqual(chat_resp["status"], STATUS_OK)
                self.assertEqual(chat_resp["data"]["delivered_to"], 1)

                dm_resp, _ = c1.send_dm("client2", "Secret TCP note")
                self.assertEqual(dm_resp["status"], STATUS_OK)
                self.assertTrue(c2_got_dm.wait(timeout=2.0))

                miss_dm, _ = c1.send_dm("offline_user", "hello?")
                self.assertEqual(miss_dm["status"], STATUS_NOT_FOUND)

                users_resp, _ = c2.list_users()
                self.assertEqual(users_resp["type"], MSG_USERS)
                self.assertEqual(users_resp["data"]["user_count"], 2)

                pong, rtt = c2.ping()
                self.assertEqual(pong["type"], "PONG")
                self.assertGreaterEqual(rtt, 0.0)

                c1_bcasts = c1.poll_broadcasts(timeout=0.3)
                self.assertTrue(any(p.get("type") == MSG_JOIN and p.get("sender") == "client2" for p in c1_bcasts))

                c1.leave()
                self.assertTrue(c2_got_leave.wait(timeout=2.0))

            # Duplicate name deduplication check
            with (
                ChatClient("127.0.0.1", server.port, name="client1", timeout=2.0) as a,
                ChatClient("127.0.0.1", server.port, name="client1", timeout=2.0) as b,
            ):
                ra, _ = a.join()
                rb, _ = b.join()
                self.assertEqual(ra["data"]["name"], "client1")
                self.assertEqual(rb["data"]["name"], "client1-2")


if __name__ == "__main__":
    unittest.main()
