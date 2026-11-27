"""Multi-protocol (UDP & TCP) DNS-based socket server."""

from __future__ import annotations

import argparse
import json
import math
import socket
import threading
import time
from pathlib import Path
from typing import Any

from dns_protocol import (
    BUFFER_SIZE,
    DEFAULT_HOST,
    DEFAULT_PORT,
    STATUS_FORMERR,
    STATUS_NOERROR,
    STATUS_NOTIMP,
    STATUS_NXDOMAIN,
    STATUS_SERVFAIL,
    SUPPORTED_RECORD_TYPES,
    build_response,
    decode_request,
    encode_message,
    is_valid_domain,
    normalize_domain,
    recv_line,
)

DEFAULT_RECORDS_PATH = Path(__file__).with_name("dns_records.json")


class TTLCache:
    """Thread-safe in-memory DNS response cache with per-entry TTL expiration."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._entries: dict[
            tuple[str, str],
            tuple[list[str], dict[str, list[str]] | None, list[str], float, str],
        ] = {}
        self.hits = 0
        self.misses = 0

    def get(
        self, domain: str, record_type: str
    ) -> tuple[list[str], dict[str, list[str]] | None, list[str], int, str] | None:
        """Fetch a non-expired cache entry, or return None on miss/expiration."""
        key = (domain, record_type)
        now = time.monotonic()
        with self._lock:
            entry = self._entries.get(key)
            if entry is None:
                self.misses += 1
                return None
            answers, records, cname_chain, expires_at, source = entry
            remaining = expires_at - now
            if remaining <= 0:
                del self._entries[key]
                self.misses += 1
                return None
            self.hits += 1
            return (
                list(answers),
                {k: list(v) for k, v in records.items()} if records is not None else None,
                list(cname_chain),
                max(1, int(math.ceil(remaining))),
                source,
            )

    def set(
        self,
        domain: str,
        record_type: str,
        answers: list[str],
        records: dict[str, list[str]] | None,
        cname_chain: list[str],
        ttl: int,
        source: str,
    ) -> None:
        """Store a resolved entry for *ttl* seconds."""
        if ttl <= 0:
            return
        key = (domain, record_type)
        expires_at = time.monotonic() + ttl
        with self._lock:
            self._entries[key] = (
                list(answers),
                {k: list(v) for k, v in records.items()} if records is not None else None,
                list(cname_chain),
                expires_at,
                source,
            )

    def clear(self) -> None:
        """Remove all cached entries and reset counters."""
        with self._lock:
            self._entries.clear()
            self.hits = 0
            self.misses = 0

    def stats(self) -> dict[str, int]:
        """Return cache statistics."""
        now = time.monotonic()
        with self._lock:
            expired = [k for k, v in self._entries.items() if v[3] <= now]
            for key in expired:
                del self._entries[key]
            return {
                "size": len(self._entries),
                "hits": self.hits,
                "misses": self.misses,
            }


class DNSResolver:
    """Resolves domain names using local zone records, a TTL cache, and optional upstream DNS."""

    def __init__(
        self,
        records_path: str | Path | None = DEFAULT_RECORDS_PATH,
        records: dict[str, dict[str, Any]] | None = None,
        allow_upstream: bool = True,
        default_ttl: int = 60,
        max_cname_depth: int = 8,
    ) -> None:
        self.allow_upstream = allow_upstream
        self.default_ttl = default_ttl
        self.max_cname_depth = max_cname_depth
        self.cache = TTLCache()
        self.zone: dict[str, dict[str, Any]] = {}

        if records is not None:
            self._load_zone_dict(records)
        elif records_path is not None:
            self.load_records(records_path)

    def load_records(self, records_path: str | Path) -> None:
        """Load local DNS zone records from a JSON file."""
        path = Path(records_path)
        if not path.exists():
            self.zone = {}
            return
        with path.open("r", encoding="utf-8") as fh:
            data = json.load(fh)
        if not isinstance(data, dict):
            raise ValueError(f"Zone file {path} must contain a JSON object.")
        self._load_zone_dict(data)

    def _load_zone_dict(self, data: dict[str, dict[str, Any]]) -> None:
        self.zone = {normalize_domain(k): dict(v) for k, v in data.items()}

    def resolve(
        self,
        domain: str,
        record_type: str = "A",
        query_id: int | None = None,
    ) -> dict[str, Any]:
        """Resolve *domain* for *record_type* and return a protocol response dictionary."""
        normalized_domain = normalize_domain(domain)
        norm_type = record_type.strip().upper()

        if not is_valid_domain(normalized_domain):
            return build_response(
                query_id=query_id,
                domain=normalized_domain,
                record_type=norm_type,
                status=STATUS_FORMERR,
                error=f"Invalid domain name: '{domain}'.",
            )

        if norm_type not in SUPPORTED_RECORD_TYPES:
            return build_response(
                query_id=query_id,
                domain=normalized_domain,
                record_type=norm_type,
                status=STATUS_NOTIMP,
                error=(
                    f"Unsupported record type '{norm_type}'. "
                    f"Supported: {', '.join(SUPPORTED_RECORD_TYPES)}"
                ),
            )

        cached = self.cache.get(normalized_domain, norm_type)
        if cached is not None:
            answers, records, cname_chain, ttl, _ = cached
            return build_response(
                query_id=query_id,
                domain=normalized_domain,
                record_type=norm_type,
                status=STATUS_NOERROR,
                answers=answers,
                records=records,
                cname_chain=cname_chain,
                ttl=ttl,
                source="CACHE",
            )

        # Follow CNAME aliases if present in local zone
        current = normalized_domain
        visited = {current}
        cname_chain: list[str] = []
        min_ttl: int | None = None

        while current in self.zone:
            entry = self.zone[current]
            entry_ttl = int(entry.get("ttl", self.default_ttl))
            min_ttl = entry_ttl if min_ttl is None else min(min_ttl, entry_ttl)

            if norm_type == "CNAME":
                cname_target = entry.get("CNAME")
                if cname_target:
                    answers = [normalize_domain(str(cname_target))]
                    self.cache.set(
                        normalized_domain,
                        norm_type,
                        answers,
                        None,
                        [],
                        entry_ttl,
                        "LOCAL",
                    )
                    return build_response(
                        query_id=query_id,
                        domain=normalized_domain,
                        record_type=norm_type,
                        status=STATUS_NOERROR,
                        answers=answers,
                        ttl=entry_ttl,
                        source="LOCAL",
                    )
                return build_response(
                    query_id=query_id,
                    domain=normalized_domain,
                    record_type=norm_type,
                    status=STATUS_NOERROR,
                    answers=[],
                    ttl=entry_ttl,
                    source="LOCAL",
                )

            cname_target = entry.get("CNAME")
            if cname_target and norm_type not in entry:
                target = normalize_domain(str(cname_target))
                if target in visited or len(cname_chain) >= self.max_cname_depth:
                    return build_response(
                        query_id=query_id,
                        domain=normalized_domain,
                        record_type=norm_type,
                        status=STATUS_SERVFAIL,
                        cname_chain=cname_chain,
                        error="CNAME resolution loop or max depth exceeded.",
                    )
                visited.add(target)
                cname_chain.append(target)
                current = target
                continue

            # Reached authoritative local entry for *current*
            ttl = min_ttl if min_ttl is not None else self.default_ttl
            if norm_type == "ANY":
                records: dict[str, list[str]] = {}
                if cname_chain:
                    records["CNAME"] = list(cname_chain)
                answers: list[str] = []
                for rtype in ("A", "AAAA"):
                    vals = [str(ip) for ip in entry.get(rtype, [])]
                    if vals:
                        records[rtype] = vals
                        answers.extend(vals)
                if answers or records:
                    self.cache.set(
                        normalized_domain,
                        norm_type,
                        answers,
                        records,
                        cname_chain,
                        ttl,
                        "LOCAL",
                    )
                return build_response(
                    query_id=query_id,
                    domain=normalized_domain,
                    record_type=norm_type,
                    status=STATUS_NOERROR,
                    answers=answers,
                    records=records,
                    cname_chain=cname_chain,
                    ttl=ttl,
                    source="LOCAL",
                )

            answers = [str(ip) for ip in entry.get(norm_type, [])]
            if answers:
                self.cache.set(
                    normalized_domain,
                    norm_type,
                    answers,
                    None,
                    cname_chain,
                    ttl,
                    "LOCAL",
                )
            return build_response(
                query_id=query_id,
                domain=normalized_domain,
                record_type=norm_type,
                status=STATUS_NOERROR,
                answers=answers,
                cname_chain=cname_chain,
                ttl=ttl,
                source="LOCAL",
            )

        # Target not in local zone -> optional upstream OS DNS fallback
        if self.allow_upstream and norm_type != "CNAME":
            upstream = self._resolve_upstream(
                query_id=query_id,
                original_domain=normalized_domain,
                lookup_domain=current,
                record_type=norm_type,
                cname_chain=cname_chain,
            )
            if upstream is not None:
                return upstream

        return build_response(
            query_id=query_id,
            domain=normalized_domain,
            record_type=norm_type,
            status=STATUS_NXDOMAIN,
            cname_chain=cname_chain,
            error=f"Domain '{normalized_domain}' not found.",
        )

    def _resolve_upstream(
        self,
        *,
        query_id: int | None,
        original_domain: str,
        lookup_domain: str,
        record_type: str,
        cname_chain: list[str],
    ) -> dict[str, Any] | None:
        family_map = {
            "A": socket.AF_INET,
            "AAAA": socket.AF_INET6,
            "ANY": socket.AF_UNSPEC,
        }
        family = family_map[record_type]
        try:
            addr_infos = socket.getaddrinfo(lookup_domain, None, family=family)
        except socket.gaierror:
            return None

        ipv4: list[str] = []
        ipv6: list[str] = []
        for info in addr_infos:
            ip = info[4][0]
            if info[0] == socket.AF_INET and ip not in ipv4:
                ipv4.append(ip)
            elif info[0] == socket.AF_INET6 and ip not in ipv6:
                ipv6.append(ip)

        if record_type == "A":
            answers = ipv4
            records = None
        elif record_type == "AAAA":
            answers = ipv6
            records = None
        else:
            records = {}
            if cname_chain:
                records["CNAME"] = list(cname_chain)
            if ipv4:
                records["A"] = ipv4
            if ipv6:
                records["AAAA"] = ipv6
            answers = ipv4 + ipv6

        if not answers:
            return None

        self.cache.set(
            original_domain,
            record_type,
            answers,
            records,
            cname_chain,
            self.default_ttl,
            "UPSTREAM",
        )
        return build_response(
            query_id=query_id,
            domain=original_domain,
            record_type=record_type,
            status=STATUS_NOERROR,
            answers=answers,
            records=records,
            cname_chain=cname_chain,
            ttl=self.default_ttl,
            source="UPSTREAM",
        )


class DNSServer:
    """Socket-based DNS server supporting UDP, TCP, or both concurrently."""

    def __init__(
        self,
        host: str = DEFAULT_HOST,
        port: int = DEFAULT_PORT,
        protocol: str = "both",
        resolver: DNSResolver | None = None,
        quiet: bool = False,
    ) -> None:
        proto = protocol.strip().lower()
        if proto not in ("udp", "tcp", "both"):
            raise ValueError(f"Invalid protocol '{protocol}'. Use 'udp', 'tcp', or 'both'.")
        self.host = host
        self.port = port
        self.protocol = proto
        self.resolver = resolver or DNSResolver()
        self.quiet = quiet

        self._stop_event = threading.Event()
        self._udp_sock: socket.socket | None = None
        self._tcp_sock: socket.socket | None = None
        self._threads: list[threading.Thread] = []

    def _log(self, message: str) -> None:
        if not self.quiet:
            timestamp = time.strftime("%H:%M:%S")
            print(f"[{timestamp}] {message}", flush=True)

    def start(self) -> None:
        """Bind sockets and start listener threads."""
        self._stop_event.clear()

        if self.protocol in ("udp", "both"):
            udp_sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
            if hasattr(socket, "SO_EXCLUSIVEADDRUSE"):
                udp_sock.setsockopt(socket.SOL_SOCKET, socket.SO_EXCLUSIVEADDRUSE, 1)
            udp_sock.bind((self.host, self.port))
            udp_sock.settimeout(0.5)
            self._udp_sock = udp_sock
            self.port = udp_sock.getsockname()[1]

        if self.protocol in ("tcp", "both"):
            tcp_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            tcp_sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            tcp_sock.bind((self.host, self.port))
            tcp_sock.listen(32)
            tcp_sock.settimeout(0.5)
            self._tcp_sock = tcp_sock
            self.port = tcp_sock.getsockname()[1]

        if self._udp_sock is not None:
            t_udp = threading.Thread(target=self._serve_udp, name="dns-udp", daemon=True)
            t_udp.start()
            self._threads.append(t_udp)

        if self._tcp_sock is not None:
            t_tcp = threading.Thread(target=self._serve_tcp, name="dns-tcp", daemon=True)
            t_tcp.start()
            self._threads.append(t_tcp)

        self._log(
            f"DNS server listening on {self.host}:{self.port} "
            f"(protocol={self.protocol.upper()}, upstream={self.resolver.allow_upstream})"
        )

    def stop(self) -> None:
        """Signal listeners to stop and close server sockets."""
        self._stop_event.set()
        for sock in (self._udp_sock, self._tcp_sock):
            if sock is not None:
                try:
                    sock.close()
                except OSError:
                    pass
        for thread in self._threads:
            thread.join(timeout=2.0)
        self._threads.clear()
        self._udp_sock = None
        self._tcp_sock = None

    def __enter__(self) -> DNSServer:
        self.start()
        return self

    def __exit__(self, *_: object) -> None:
        self.stop()

    def _process_raw_query(self, raw: bytes, transport: str, addr: tuple[str, int]) -> bytes:
        request, err = decode_request(raw)
        if err or request is None:
            response = build_response(
                query_id=None,
                domain="",
                record_type="A",
                status=STATUS_FORMERR,
                error=err or "Invalid DNS query.",
            )
            self._log(f"{transport} {addr[0]}:{addr[1]} -> FORMERR ({err})")
            return encode_message(response)

        response = self.resolver.resolve(
            domain=request["domain"],
            record_type=request["record_type"],
            query_id=request["id"],
        )
        answers = ", ".join(response["answers"]) if response["answers"] else "-"
        self._log(
            f"{transport} {addr[0]}:{addr[1]} | "
            f"{response['domain']} ({response['record_type']}) -> "
            f"{response['status']} [{response['source']}] {answers}"
        )
        return encode_message(response)

    def _serve_udp(self) -> None:
        assert self._udp_sock is not None
        while not self._stop_event.is_set():
            try:
                data, addr = self._udp_sock.recvfrom(BUFFER_SIZE)
            except socket.timeout:
                continue
            except ConnectionResetError:
                # Windows raises WinError 10054 on ICMP Port Unreachable for prior UDP sends.
                continue
            except OSError:
                if self._stop_event.is_set():
                    break
                continue

            worker = threading.Thread(
                target=self._handle_udp_datagram,
                args=(data, addr),
                daemon=True,
            )
            worker.start()

    def _handle_udp_datagram(self, data: bytes, addr: tuple[str, int]) -> None:
        if self._udp_sock is None or self._stop_event.is_set():
            return
        reply = self._process_raw_query(data, "UDP", addr)
        try:
            self._udp_sock.sendto(reply, addr)
        except OSError:
            pass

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
        with conn:
            conn.settimeout(5.0)
            try:
                raw = recv_line(conn)
                if not raw:
                    return
                reply = self._process_raw_query(raw, "TCP", addr)
                conn.sendall(reply)
            except (socket.timeout, OSError):
                return


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Run the DNS-based socket server.")
    parser.add_argument("--host", default=DEFAULT_HOST, help="Bind IP address (default: 127.0.0.1)")
    parser.add_argument("--port", type=int, default=DEFAULT_PORT, help="Bind port (default: 8053)")
    parser.add_argument(
        "--protocol",
        choices=("both", "udp", "tcp"),
        default="both",
        help="Transport protocol(s) to listen on (default: both)",
    )
    parser.add_argument(
        "--records",
        default=str(DEFAULT_RECORDS_PATH),
        help="Path to JSON zone records file",
    )
    parser.add_argument(
        "--no-upstream",
        action="store_true",
        help="Disable fallback to OS/upstream DNS for domains not in the zone file",
    )
    parser.add_argument("--quiet", action="store_true", help="Suppress query logs")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    resolver = DNSResolver(
        records_path=args.records,
        allow_upstream=not args.no_upstream,
    )
    server = DNSServer(
        host=args.host,
        port=args.port,
        protocol=args.protocol,
        resolver=resolver,
        quiet=args.quiet,
    )
    server.start()
    try:
        while True:
            time.sleep(0.5)
    except KeyboardInterrupt:
        print("\nShutting down DNS server...")
    finally:
        server.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
