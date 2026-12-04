"""Unit and UDP socket integration tests for the connectionless chat/game app."""

from __future__ import annotations

import socket
import threading
import time
import unittest

from udp_client import UDPClient
from udp_protocol import (
    MSG_CHAT,
    MSG_JOIN,
    MSG_LEAVE,
    MSG_MOVE,
    MSG_PING,
    MSG_STATE,
    STATUS_BAD_REQUEST,
    STATUS_OK,
    STATUS_UNSUPPORTED,
    decode_request,
    decode_response,
    is_valid_name,
    normalize_name,
    parse_move_args,
)
from udp_server import ArenaHub, UDPServer


class TestUDPProtocol(unittest.TestCase):
    def test_name_normalization_and_validation(self) -> None:
        self.assertEqual(normalize_name("  client1_a  "), "client1_a")
        self.assertTrue(is_valid_name("client1"))
        self.assertTrue(is_valid_name("Player-01.pro"))
        self.assertFalse(is_valid_name(""))
        self.assertFalse(is_valid_name("bad name"))
        self.assertFalse(is_valid_name("a" * 25))

    def test_parse_move_args(self) -> None:
        self.assertEqual(parse_move_args("up"), (0, 1))
        self.assertEqual(parse_move_args("DOWN"), (0, -1))
        self.assertEqual(parse_move_args("left"), (-1, 0))
        self.assertEqual(parse_move_args("right"), (1, 0))
        self.assertEqual(parse_move_args("3 -2"), (3, -2))
        self.assertIsNone(parse_move_args(""))
        self.assertIsNone(parse_move_args("diagonal"))
        self.assertIsNone(parse_move_args("101 0"))

    def test_decode_json_and_plain_text_requests(self) -> None:
        req, err = decode_request(b'{"type":"move","seq":7,"sender":"client1","payload":{"dx":1,"dy":0}}')
        self.assertIsNone(err)
        self.assertEqual(req["type"], MSG_MOVE)
        self.assertEqual(req["seq"], 7)
        self.assertEqual(req["sender"], "client1")
        self.assertEqual(req["payload"], {"dx": 1, "dy": 0})

        req, err = decode_request(b"JOIN client2")
        self.assertIsNone(err)
        self.assertEqual(req["type"], MSG_JOIN)
        self.assertEqual(req["sender"], "client2")

        req, err = decode_request(b"MOVE right")
        self.assertIsNone(err)
        self.assertEqual(req["type"], MSG_MOVE)
        self.assertEqual(req["payload"], {"dx": 1, "dy": 0})

        req, err = decode_request(b"hello everyone")
        self.assertIsNone(err)
        self.assertEqual(req["type"], MSG_CHAT)
        self.assertEqual(req["payload"], {"text": "hello everyone"})

        req, err = decode_request(b"{broken json")
        self.assertIsNone(req)
        self.assertIsNotNone(err)


class TestArenaHub(unittest.TestCase):
    def test_join_move_chat_and_leave_flow(self) -> None:
        hub = ArenaHub(idle_timeout=60.0, arena_limit=5)
        addr1 = ("127.0.0.1", 50001)
        addr2 = ("127.0.0.1", 50002)

        reply1, bcast1, _ = hub.handle_packet(addr1, {"type": MSG_JOIN, "seq": 1, "payload": {"name": "client1"}})
        self.assertEqual(reply1["status"], STATUS_OK)
        self.assertEqual(bcast1, [])

        reply2, bcast2, _ = hub.handle_packet(addr2, {"type": MSG_JOIN, "seq": 1, "payload": {"name": "client2"}})
        self.assertEqual(reply2["status"], STATUS_OK)
        self.assertEqual(len(bcast2), 1)
        self.assertEqual(bcast2[0][0], addr1)

        move_reply, move_bcast, _ = hub.handle_packet(addr1, {"type": MSG_MOVE, "seq": 2, "payload": {"dx": 10, "dy": -3}})
        self.assertEqual(move_reply["status"], STATUS_OK)
        self.assertEqual(move_reply["data"]["player"]["x"], 5)  # clamped to arena_limit=5
        self.assertEqual(move_reply["data"]["player"]["y"], -3)
        self.assertEqual(len(move_bcast), 1)
        self.assertEqual(move_bcast[0][0], addr2)

        chat_reply, chat_bcast, _ = hub.handle_packet(addr2, {"type": MSG_CHAT, "seq": 2, "payload": {"text": "gg!"}})
        self.assertEqual(chat_reply["data"]["delivered_to"], 1)
        self.assertEqual(chat_bcast[0][1]["message"], "gg!")

        state_reply, _, _ = hub.handle_packet(addr1, {"type": MSG_STATE, "seq": 3})
        self.assertEqual(state_reply["data"]["player_count"], 2)

        leave_reply, leave_bcast, _ = hub.handle_packet(addr2, {"type": MSG_LEAVE, "seq": 3})
        self.assertEqual(leave_reply["status"], STATUS_OK)
        self.assertEqual(len(leave_bcast), 1)

    def test_errors_and_idle_expiration(self) -> None:
        hub = ArenaHub(idle_timeout=0.1, arena_limit=10)
        addr = ("127.0.0.1", 50010)

        bad_name, _, _ = hub.handle_packet(addr, {"type": MSG_JOIN, "seq": 1, "payload": {"name": "bad name"}})
        self.assertEqual(bad_name["status"], STATUS_BAD_REQUEST)

        bad_chat, _, _ = hub.handle_packet(addr, {"type": MSG_CHAT, "seq": 2, "payload": {"text": "   "}})
        self.assertEqual(bad_chat["status"], STATUS_BAD_REQUEST)

        bad_type, _, _ = hub.handle_packet(addr, {"type": "FLY", "seq": 3})
        self.assertEqual(bad_type["status"], STATUS_UNSUPPORTED)

        hub.handle_packet(addr, {"type": MSG_JOIN, "seq": 4, "payload": {"name": "temp"}})
        time.sleep(0.15)
        removed = hub.prune_stale()
        self.assertEqual(len(removed), 1)
        self.assertEqual(removed[0].name, "temp")


class TestUDPSocketIntegration(unittest.TestCase):
    def setUp(self) -> None:
        self.server = UDPServer(host="127.0.0.1", port=0, quiet=True)
        self.server.start()

    def tearDown(self) -> None:
        self.server.stop()

    def test_multi_client_chat_move_and_ping_over_udp(self) -> None:
        c2_events: list[dict] = []
        c2_got_move = threading.Event()

        def on_c2_broadcast(pkt: dict) -> None:
            c2_events.append(pkt)
            if pkt.get("type") == MSG_MOVE:
                c2_got_move.set()

        with (
            UDPClient("127.0.0.1", self.server.port, name="client1", timeout=2.0) as client1,
            UDPClient("127.0.0.1", self.server.port, name="client2", timeout=2.0) as client2,
        ):
            client2.start_listener(on_broadcast=on_c2_broadcast)

            j_c1, _ = client1.join()
            self.assertEqual(j_c1["status"], STATUS_OK)

            j_c2, _ = client2.join()
            self.assertEqual(j_c2["status"], STATUS_OK)
            self.assertEqual(j_c2["data"]["player_count"], 2)

            chat_resp, _ = client1.send_chat("Ready to play?")
            self.assertEqual(chat_resp["status"], STATUS_OK)
            self.assertEqual(chat_resp["data"]["delivered_to"], 1)

            move_resp, _ = client1.send_move("up")
            self.assertEqual(move_resp["data"]["player"]["y"], 1)

            self.assertTrue(c2_got_move.wait(timeout=2.0))
            msg_types = [e.get("type") for e in c2_events]
            self.assertIn(MSG_CHAT, msg_types)
            self.assertIn(MSG_MOVE, msg_types)

            pong, rtt_ms = client2.ping()
            self.assertEqual(pong["type"], "PONG")
            self.assertGreaterEqual(rtt_ms, 0.0)

            # Verify client1 also received client2's join broadcast on its UDP socket.
            c1_bcasts = client1.poll_broadcasts(timeout=0.3)
            self.assertTrue(any(p.get("type") == MSG_JOIN and p.get("sender") == "client2" for p in c1_bcasts))

    def test_plain_text_raw_udp_datagrams(self) -> None:
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as raw_sock:
            raw_sock.settimeout(2.0)
            raw_sock.sendto(b"PING", ("127.0.0.1", self.server.port))
            data, _ = raw_sock.recvfrom(4096)
            pong = decode_response(data)
            self.assertEqual(pong["type"], "PONG")

            raw_sock.sendto(b"MOVE 2 3", ("127.0.0.1", self.server.port))
            move_resp = decode_response(raw_sock.recvfrom(4096)[0])
            self.assertEqual(move_resp["status"], STATUS_OK)
            self.assertEqual(move_resp["data"]["player"]["x"], 2)
            self.assertEqual(move_resp["data"]["player"]["y"], 3)

            raw_sock.sendto(b"hello from raw udp", ("127.0.0.1", self.server.port))
            chat_resp = decode_response(raw_sock.recvfrom(4096)[0])
            self.assertEqual(chat_resp["type"], MSG_CHAT)
            self.assertEqual(chat_resp["message"], "hello from raw udp")

    def test_concurrent_udp_burst(self) -> None:
        errors: list[Exception] = []

        def worker(idx: int) -> None:
            try:
                with UDPClient("127.0.0.1", self.server.port, name=f"p{idx}", timeout=3.0) as client:
                    client.join()
                    resp, _ = client.send_move("right")
                    assert resp["status"] == STATUS_OK
                    pong, _ = client.ping()
                    assert pong["type"] == "PONG"
            except Exception as exc:  # pragma: no cover
                errors.append(exc)

        threads = [threading.Thread(target=worker, args=(i,)) for i in range(8)]
        for t in threads:
            t.start()
        for t in threads:
            t.join(timeout=5.0)
        self.assertEqual(errors, [])


if __name__ == "__main__":
    unittest.main()
