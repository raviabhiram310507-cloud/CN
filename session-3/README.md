# Session 3 — Connectionless UDP Real-Time Chat & Game Server

A lightweight, multi-client **connectionless UDP (`SOCK_DGRAM`)** client-server application built in Python to simulate real-time communication and multiplayer game state synchronization (chat broadcasts, 2D player movement, RTT latency measurement, and packet burst testing).

## Features

- **Connectionless UDP Sockets**: Uses raw `SOCK_DGRAM` datagrams on `127.0.0.1:9053` by default — no TCP handshake or persistent connection setup.
- **Multi-Client Real-Time Broadcasts**: Tracks active client endpoints `(ip, port)` and broadcasts `JOIN`, `CHAT`, `MOVE`, and `LEAVE` updates in real time to all connected peers.
- **2D Game Arena Simulation**: Players move with directions (`up`, `down`, `left`, `right`) or `(dx, dy)` deltas inside a bounded coordinate grid (`[-20, +20]`).
- **RTT Latency & Burst Diagnostics**: Supports `PING`/`PONG` round-trip latency measurement and rapid `:burst` / `--ping-count` packet testing.
- **Dual Wire Format**: Accepts structured JSON datagrams as well as plain-text UDP messages (`JOIN client1`, `MOVE up`, `PING`, or plain chat text).
- **Interactive CMD & Single-Shot CLI Client**: Run multiple CMD windows simultaneously for live multi-user chat/gaming, or send one-off datagrams from the command line.
- **Zero External Dependencies**: Built entirely with Python's standard library (`Python 3.10+`).

## Project Structure

```text
.
├── udp_protocol.py                                 # Shared UDP datagram schema, plain-text/JSON parsing, and validation
├── udp_server.py                                   # Connectionless UDP server, arena state hub, and peer broadcaster
├── udp_client.py                                   # Interactive real-time CMD client and single-shot CLI tool
├── test_udp_app.py                                 # Unit and UDP socket integration test suite
├── UDP_Connectionless_Client_Server_Documentation.docx  # Detailed Session 3 documentation & embedded screenshots
├── screenshots/                                    # Server and multi-client CMD demo screenshots
└── README.md
```

## Documentation

- [UDP_Connectionless_Client_Server_Documentation.docx](UDP_Connectionless_Client_Server_Documentation.docx)

## Getting Started (Command Prompt)

### Prerequisites

- Python 3.10 or higher

### 1. Start the UDP Server (Command Prompt 1)

```cmd
cd "C:\Users\ABHIRAM\Downloads\CN\session-3"
python udp_server.py
```

Server options:

```cmd
python udp_server.py --host 127.0.0.1 --port 9053
python udp_server.py --arena-limit 50 --idle-timeout 300
python udp_server.py --quiet
```

### 2. Start Clients (Command Prompt 2, 3, ...)

Open one or more additional Command Prompt windows to simulate multiple clients/players:

```cmd
cd "C:\Users\ABHIRAM\Downloads\CN\session-3"
python udp_client.py --name client1
```

In a third Command Prompt window:

```cmd
cd "C:\Users\ABHIRAM\Downloads\CN\session-3"
python udp_client.py --name client2
```

Example interactive session:

```text
udp[client1]> Hello everyone!
  [sent seq=2, peers=1, rtt=0.85 ms]
udp[client1]> :move up
[OK] client1 moved by (+0, +1) -> (0, 1) (0.72 ms)
[CHAT] client2: Ready to play!
[GAME] client2 moved by (+1, +0) -> (1, 0)
udp[client1]> :players
udp[client1]> :ping
PONG seq=4 rtt=0.61 ms
udp[client1]> :burst 5
udp[client1]> :quit
```

**Single-shot CLI mode:**

```cmd
python udp_client.py --name client1 --message "Match starting!"
python udp_client.py --name client1 --move right
python udp_client.py --state
python udp_client.py --ping-count 5
python udp_client.py --state --json
```

## Protocol Message Types

| Type | Direction | Purpose |
| --- | --- | --- |
| `JOIN` | Client ↔ Server | Register or rename client in the arena and notify peers |
| `CHAT` | Client ↔ Server | Broadcast real-time text messages to active peers |
| `MOVE` | Client ↔ Server | Update player `(x, y)` coordinates and broadcast movement |
| `PING` / `PONG` | Client ↔ Server | Measure UDP round-trip latency (RTT) and verify reachability |
| `STATE` | Client ↔ Server | Fetch active player list, positions, and packet statistics |
| `LEAVE` | Client ↔ Server | Unregister endpoint and notify remaining peers |

## Demo & Results

### UDP Server Logs

The connectionless UDP server listens on `127.0.0.1:9053` (`SOCK_DGRAM`) and logs `JOIN` and `CHAT` datagrams along with peer broadcast counts:

![UDP Server Output](screenshots/server-demo.png)

### Client 1 Output

`client1` receives `client2`'s join notice and real-time chat message, then sends a reply (`rtt=0.86 ms`):

![UDP Client 1 Output](screenshots/client1-demo.png)

### Client 2 Output

`client2` sends a message (`rtt=0.81 ms`) and receives `client1`'s reply asynchronously:

![UDP Client 2 Output](screenshots/client2-demo.png)

## Running Tests

```cmd
cd "C:\Users\ABHIRAM\Downloads\CN\session-3"
python -m unittest discover -v
```
