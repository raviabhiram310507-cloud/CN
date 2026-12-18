# Session 5 — Transport Layer Echo & Chat Applications

Implements a transport-layer **Echo Server & Client** (`TCP` `SOCK_STREAM` and `UDP` `SOCK_DGRAM`) and a multi-client **TCP Chat Application** (`SOCK_STREAM`) in Python for Command Prompt execution.

## Features

- **Echo Server & Client (`echo_server.py`, `echo_client.py`)**:
  - Supports **TCP** (connection-oriented, default on `127.0.0.1:9101`), **UDP** (connectionless), or **both** concurrently.
  - Interactive CMD prompt with live protocol switching (`:protocol tcp|udp`) plus single-shot `--message` / `--count` mode and RTT/byte reporting.
- **TCP Chat Server & Client (`chat_server.py`, `chat_client.py`)**:
  - Multi-threaded TCP (`SOCK_STREAM`) server on `127.0.0.1:9102` with newline-delimited JSON framing and plain-text fallback.
  - Supports real-time group chat broadcasts, private direct messages (`@client2 hi` or `:dm client2 hi`), online roster (`:users`), TCP RTT checks (`:ping`), and join/leave notifications.
- **Zero External Dependencies**: Built entirely with Python's standard library (`Python 3.10+`).

## Project Structure

```text
.
├── transport_helpers.py                           # Shared TCP line framing, JSON helpers, and validation
├── echo_server.py                                 # Multi-threaded Echo Server (TCP / UDP / both)
├── echo_client.py                                 # Interactive and CLI Echo Client (TCP / UDP)
├── chat_server.py                                 # Multi-client TCP Chat Server (broadcast + DM)
├── chat_client.py                                 # Interactive and CLI TCP Chat Client
├── test_session5.py                               # Unit and socket integration test suite
├── Transport_Layer_Echo_and_Chat_Documentation.docx  # Detailed Session 5 documentation & embedded screenshots
├── screenshots/                                   # Server and multi-client CMD demo screenshots
└── README.md
```

## Documentation

- [Transport_Layer_Echo_and_Chat_Documentation.docx](Transport_Layer_Echo_and_Chat_Documentation.docx)

## Part 1: Running the Echo Server & Client (Command Prompt)

**Command Prompt 1 (Echo Server):**

```cmd
cd "C:\Users\ABHIRAM\Downloads\CN\session-5"
python echo_server.py
```

Optional flags (`--protocol tcp|udp|both`):

```cmd
python echo_server.py --protocol both
```

**Command Prompt 2 (Echo Client):**

```cmd
cd "C:\Users\ABHIRAM\Downloads\CN\session-5"
python echo_client.py
```

Single-shot CLI examples:

```cmd
python echo_client.py --message "Hello Transport Layer"
python echo_client.py --protocol udp --message "Hello UDP Echo" --count 3
```

## Part 2: Running the TCP Chat Application (Command Prompt)

**Command Prompt 1 (Chat Server):**

```cmd
cd "C:\Users\ABHIRAM\Downloads\CN\session-5"
python chat_server.py
```

**Command Prompt 2 (Client 1):**

```cmd
cd "C:\Users\ABHIRAM\Downloads\CN\session-5"
python chat_client.py --name client1
```

**Command Prompt 3 (Client 2):**

```cmd
cd "C:\Users\ABHIRAM\Downloads\CN\session-5"
python chat_client.py --name client2
```

Example chat commands inside `chat[client1]> `:

```text
Hello everyone!
@client2 private message here
:users
:ping
:quit
```

## Demo & Results

### Echo Server & Chat Server Logs (Tab 1)

`echo_server.py` (`127.0.0.1:9101`) echoing `'hello server'` (`13 bytes`) and `chat_server.py` (`127.0.0.1:9102`) relaying `JOIN` and `CHAT` messages between `client1` and `client2`:

![Echo and Chat Servers Output](screenshots/servers-demo.png)

### Echo Client & Chat Client 1 (Tab 2)

`echo_client.py` receiving the TCP echo (`13 bytes, 0.27 ms`) and `chat_client.py` running as `client1`:

![Echo Client and Chat Client 1 Output](screenshots/echo-and-client1-demo.png)

### Chat Client 2 (Tab 3)

`chat_client.py` running as `client2`, receiving `client1`'s message and replying (`rtt=1.09 ms`):

![Chat Client 2 Output](screenshots/chat-client2-demo.png)

## Running Tests

```cmd
cd "C:\Users\ABHIRAM\Downloads\CN\session-5"
python -m unittest discover -v
```
