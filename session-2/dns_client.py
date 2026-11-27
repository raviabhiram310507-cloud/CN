"""DNS client supporting UDP and TCP socket queries (CLI & interactive mode)."""

from __future__ import annotations

import argparse
import json
import socket
import time
from typing import Any

from dns_protocol import (
    BUFFER_SIZE,
    DEFAULT_HOST,
    DEFAULT_PORT,
    SUPPORTED_RECORD_TYPES,
    build_query,
    decode_response,
    encode_message,
    recv_line,
)


class DNSClient:
    """Client for querying the socket-based DNS server."""

    def __init__(
        self,
        host: str = DEFAULT_HOST,
        port: int = DEFAULT_PORT,
        protocol: str = "udp",
        timeout: float = 5.0,
    ) -> None:
        proto = protocol.strip().lower()
        if proto not in ("udp", "tcp"):
            raise ValueError(f"Unsupported protocol '{protocol}'. Use 'udp' or 'tcp'.")
        self.host = host
        self.port = port
        self.protocol = proto
        self.timeout = timeout

    def query(
        self,
        domain: str,
        record_type: str = "A",
        protocol: str | None = None,
    ) -> tuple[dict[str, Any], float]:
        """Send a DNS query to the server and return ``(response_dict, elapsed_ms)``."""
        proto = (protocol or self.protocol).strip().lower()
        if proto not in ("udp", "tcp"):
            raise ValueError(f"Unsupported protocol '{proto}'. Use 'udp' or 'tcp'.")

        payload = encode_message(build_query(domain=domain, record_type=record_type))
        start = time.perf_counter()

        if proto == "udp":
            with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
                sock.settimeout(self.timeout)
                sock.sendto(payload, (self.host, self.port))
                raw, _ = sock.recvfrom(BUFFER_SIZE)
        else:
            with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
                sock.settimeout(self.timeout)
                sock.connect((self.host, self.port))
                sock.sendall(payload)
                raw = recv_line(sock)

        elapsed_ms = (time.perf_counter() - start) * 1000.0
        return decode_response(raw), elapsed_ms


def format_response(response: dict[str, Any], elapsed_ms: float | None = None) -> str:
    """Format a DNS response dictionary into a readable multi-line summary."""
    lines = [
        f"Domain      : {response.get('domain', '')}",
        f"Record Type : {response.get('record_type', '')}",
        f"Status      : {response.get('status', '')}",
        f"Source      : {response.get('source', 'NONE')}",
        f"TTL         : {response.get('ttl', 0)}s",
    ]
    if elapsed_ms is not None:
        lines.append(f"Latency     : {elapsed_ms:.2f} ms")

    cname_chain = response.get("cname_chain") or []
    if cname_chain:
        lines.append(f"CNAME Chain : {' -> '.join(cname_chain)}")

    records = response.get("records")
    if isinstance(records, dict) and records:
        lines.append("Records     :")
        for rtype, vals in records.items():
            lines.append(f"  {rtype:<5} -> {', '.join(vals)}")
    else:
        answers = response.get("answers") or []
        if answers:
            lines.append(f"Resolved IP : {', '.join(answers)}")
        else:
            lines.append("Resolved IP : (none)")

    if response.get("error"):
        lines.append(f"Error       : {response['error']}")

    return "\n".join(lines)


def _print_help() -> None:
    print(
        "Commands (type values directly without < > or [ ] brackets):\n"
        "  google.com             Resolve IPv4 (A) record for google.com\n"
        "  web.local AAAA         Resolve IPv6 (AAAA) record for web.local\n"
        "  cdn.local ANY          Resolve all records (A, AAAA, CNAME) for cdn.local\n"
        "  :protocol udp          Use UDP transport\n"
        "  :protocol tcp          Use TCP transport\n"
        "  :help                  Show this help message\n"
        "  :quit                  Exit the client"
    )


def run_interactive(client: DNSClient) -> int:
    """Run an interactive DNS lookup prompt."""
    print(
        f"DNS Client targeting {client.host}:{client.port} (protocol={client.protocol.upper()}).\n"
        "Make sure 'python dns_server.py' is running in another terminal.\n"
        "Enter a domain name (e.g. 'google.com' or 'web.local AAAA'), or ':help'."
    )
    while True:
        try:
            raw_line = input(f"dns[{client.protocol}]> ").strip()
        except (EOFError, KeyboardInterrupt):
            print("\nExiting DNS client.")
            return 0

        if not raw_line:
            continue

        lower = raw_line.lower()
        if lower in (":quit", "quit", "exit", ":q"):
            return 0
        if lower in (":help", "help", "?"):
            _print_help()
            continue
        if lower.startswith(":protocol ") or lower.startswith(":proto "):
            parts = raw_line.split(maxsplit=1)
            new_proto = parts[1].strip().lower() if len(parts) == 2 else ""
            if new_proto in ("udp", "tcp"):
                client.protocol = new_proto
                print(f"Switched transport protocol to {new_proto.upper()}.")
            else:
                print("Invalid protocol. Use ':protocol udp' or ':protocol tcp'.")
            continue

        if any(ch in raw_line for ch in "<>[]"):
            print("Tip: Do not include < > or [ ] brackets. Just type e.g. 'google.com' or 'web.local AAAA'.")
            continue

        tokens = raw_line.split()
        domain = tokens[0]
        record_type = tokens[1].upper() if len(tokens) > 1 else "A"

        try:
            response, elapsed_ms = client.query(domain, record_type=record_type)
            print()
            print(format_response(response, elapsed_ms=elapsed_ms))
            print()
        except socket.timeout:
            print(
                f"Error: Request timed out after {client.timeout}s. "
                f"Ensure 'python dns_server.py' is running on {client.host}:{client.port}."
            )
        except OSError as exc:
            print(
                f"Network error: {exc}. "
                f"Ensure 'python dns_server.py' is running on {client.host}:{client.port}."
            )
        except ValueError as exc:
            print(f"Protocol error: {exc}")


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Query the DNS-based socket server.")
    parser.add_argument("--host", default=DEFAULT_HOST, help="DNS server IP (default: 127.0.0.1)")
    parser.add_argument("--port", type=int, default=DEFAULT_PORT, help="DNS server port (default: 8053)")
    parser.add_argument(
        "--protocol",
        choices=("udp", "tcp"),
        default="udp",
        help="Transport protocol (default: udp)",
    )
    parser.add_argument("--domain", help="Domain name to resolve (omit for interactive mode)")
    parser.add_argument(
        "--type",
        dest="record_type",
        choices=SUPPORTED_RECORD_TYPES,
        default="A",
        help="DNS record type (default: A)",
    )
    parser.add_argument("--timeout", type=float, default=5.0, help="Socket timeout in seconds")
    parser.add_argument("--json", action="store_true", help="Print raw JSON response")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    client = DNSClient(
        host=args.host,
        port=args.port,
        protocol=args.protocol,
        timeout=args.timeout,
    )

    if not args.domain:
        return run_interactive(client)

    try:
        response, elapsed_ms = client.query(args.domain, record_type=args.record_type)
    except socket.timeout:
        print(f"Error: DNS query timed out after {args.timeout}s.")
        return 1
    except OSError as exc:
        print(f"Network error: {exc}")
        return 1
    except ValueError as exc:
        print(f"Protocol error: {exc}")
        return 1

    if args.json:
        print(json.dumps(response, indent=2))
    else:
        print(format_response(response, elapsed_ms=elapsed_ms))
    return 0 if response.get("status") == "NOERROR" else 2


if __name__ == "__main__":
    raise SystemExit(main())
