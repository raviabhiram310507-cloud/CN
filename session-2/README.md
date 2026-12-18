# Session 2 — CN DNS Client-Server Application

A lightweight, multi-threaded DNS client-server application built in Python using raw UDP and TCP sockets. It accepts domain name queries from clients, resolves them through a local zone file, an in-memory TTL cache, or optional upstream DNS fallback, and returns structured responses with latency and status metadata.

## Features

- **Dual-Transport Socket Server**: Listens on **UDP**, **TCP**, or **both** concurrently (`127.0.0.1:8053` by default).
- **Record Types**: Supports `A` (IPv4), `AAAA` (IPv6), `CNAME` (with recursive alias resolution and loop detection), and `ANY`.
- **Thread-Safe TTL Cache**: Caches resolved records in memory and respects per-record TTL expiration.
- **Local Zone + Upstream Fallback**: Resolves custom entries from `dns_records.json` first, with optional fallback to the host OS DNS resolver (`--no-upstream` to run strictly offline).
- **Flexible Wire Format**: Accepts structured JSON queries as well as plain-text socket payloads (`example.com` or `example.com AAAA`).
- **Interactive & CLI Client**: Query single domains from the command line or use the interactive shell with live protocol switching.
- **Zero External Dependencies**: Built entirely with Python's standard library (`Python 3.10+`).

## Project Structure

```text
.
├── dns_protocol.py                        # Shared protocol encoding/decoding, validation, and TCP framing
├── dns_server.py                          # Multi-threaded UDP/TCP socket server, resolver, and TTL cache
├── dns_client.py                          # CLI and interactive DNS client
├── dns_records.json                       # Local DNS zone database (A, AAAA, CNAME records)
├── test_dns_app.py                        # Unit and socket integration test suite
├── DNS_Client_Server_Documentation.docx   # Detailed Session 2 documentation & embedded screenshots
├── screenshots/                           # Client and server demo screenshots
└── README.md
```

## Documentation

- [DNS_Client_Server_Documentation.docx](DNS_Client_Server_Documentation.docx)

## Getting Started

### Prerequisites

- Python 3.10 or higher

### 1. Start the DNS Server

Open a terminal and start the server:

```bash
python dns_server.py
```

Server options:

```bash
python dns_server.py --host 127.0.0.1 --port 8053 --protocol both
python dns_server.py --protocol udp          # UDP only
python dns_server.py --no-upstream           # Resolve only from dns_records.json
python dns_server.py --records custom.json   # Use a custom zone file
```

### 2. Query with the DNS Client

**Interactive mode:**

```bash
python dns_client.py
```

Example interactive session:

```text
dns[udp]> google.com
dns[udp]> web.local
dns[udp]> web.local AAAA
dns[udp]> cdn.local ANY
dns[udp]> :protocol tcp
dns[tcp]> server.local
dns[tcp]> :quit
```

**Single-query CLI mode:**

```bash
python dns_client.py --domain web.local --type A --protocol udp
python dns_client.py --domain cdn.local --type ANY --protocol tcp
python dns_client.py --domain localhost --type AAAA --json
```

Example output:

```text
Domain      : cdn.local
Record Type : A
Status      : NOERROR
Source      : LOCAL
TTL         : 60s
Latency     : 1.45 ms
CNAME Chain : web.local
Resolved IP : 192.168.1.20, 192.168.1.21
```

## Zone File Format (`dns_records.json`)

```json
{
  "web.local": {
    "A": ["192.168.1.20", "192.168.1.21"],
    "AAAA": ["fd00::20"],
    "ttl": 60
  },
  "cdn.local": {
    "CNAME": "web.local",
    "ttl": 60
  }
}
```

## Status Codes

| Status | Description |
| --- | --- |
| `NOERROR` | Query completed successfully |
| `NXDOMAIN` | Domain name does not exist |
| `FORMERR` | Malformed query or invalid domain name |
| `NOTIMP` | Unsupported record type |
| `SERVFAIL` | Internal resolution failure (e.g., `CNAME` loop detected) |

## Demo & Results

### Client Lookup Output

Resolving public domain (`google.com`) interactively over UDP:

![DNS Client Interactive Output](screenshots/client-demo.png)

### Server Logs

The server listens concurrently on `127.0.0.1:8053` for both UDP and TCP requests, logging client endpoints, query types, resolution source (`LOCAL`, `CACHE`, `UPSTREAM`), and resolved IP addresses:

![DNS Server Output](screenshots/server-demo.png)

### Sample CLI Results

```text
Domain      : web.local
Record Type : A
Status      : NOERROR
Source      : LOCAL
TTL         : 60s
Latency     : 2.24 ms
Resolved IP : 192.168.1.20, 192.168.1.21
```

```text
Domain      : cdn.local
Record Type : ANY
Status      : NOERROR
Source      : LOCAL
TTL         : 60s
Latency     : 2.87 ms
CNAME Chain : web.local
Records     :
  CNAME -> web.local
  A     -> 192.168.1.20, 192.168.1.21
  AAAA  -> fd00::20
```

## Running Tests

```bash
python -m unittest discover -v
```

```text
test_cache_hit_and_ttl_expiration (test_dns_app.TestDNSResolver) ... ok
test_error_statuses_and_cname_loop (test_dns_app.TestDNSResolver) ... ok
test_local_records_and_cname_resolution (test_dns_app.TestDNSResolver) ... ok
test_upstream_fallback_mocked (test_dns_app.TestDNSResolver) ... ok
test_concurrent_clients (test_dns_app.TestDNSSocketIntegration) ... ok
test_plain_text_raw_socket_queries (test_dns_app.TestDNSSocketIntegration) ... ok
test_udp_and_tcp_queries (test_dns_app.TestDNSSocketIntegration) ... ok
test_decode_json_and_plain_text_requests (test_dns_app.TestProtocolHelpers) ... ok
test_domain_normalization_and_validation (test_dns_app.TestProtocolHelpers) ... ok

----------------------------------------------------------------------
Ran 9 tests in 1.137s

OK
```
