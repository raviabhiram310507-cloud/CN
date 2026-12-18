# Computer Networks (CN)

Coursework, study notes, and socket programming labs for Computer Networks, organized by session folders and corresponding Git branches (`session-1`, `session-2`).

## Sessions

| Session | Topic | Folder | Branch |
| --- | --- | --- | --- |
| **Session 1** | Network Hardware & Connectivity Troubleshooting (`.docx` notes) | [session-1/](session-1/) | `session-1` |
| **Session 2** | UDP/TCP DNS Client-Server Socket Application | [session-2/](session-2/) | `session-2` |
| **Session 3** | Connectionless UDP Real-Time Chat & Game Server | [session-3/](session-3/) | `main` |
| **Session 4** | TCP Organizational File & Text Transfer Application | [session-4/](session-4/) | `main` |
| **Session 5** | Transport Layer Echo Server/Client & TCP Chat App | [session-5/](session-5/) | `main` |

## Branch Structure

- `main` — Full repository containing all sessions.
- `session-1` — Session 1 network hardware & troubleshooting study notes (`.docx`).
- `session-2` — Session 2 Python UDP/TCP DNS client-server application, screenshots, and tests.

## Quick Run — Session 2 (DNS Client-Server)

```bash
cd session-2
python dns_server.py
```

In a second terminal:

```bash
cd session-2
python dns_client.py
```

Run tests:

```bash
cd session-2
python -m unittest discover -v
```

## Quick Run — Session 3 (Connectionless UDP Chat & Game)

```bash
cd session-3
python udp_server.py
```

In one or more additional terminals:

```bash
cd session-3
python udp_client.py
```

Run tests:

```bash
cd session-3
python -m unittest discover -v
```

## Quick Run — Session 4 (TCP File & Text Transfer)

```bash
cd session-4
python file_server.py
```

In a second terminal:

```bash
cd session-4
python file_client.py --name client1
```

Run tests:

```bash
cd session-4
python -m unittest discover -v
```

## Quick Run — Session 5 (Transport Layer Echo & TCP Chat)

Echo server & client:

```bash
cd session-5
python echo_server.py
python echo_client.py
```

TCP chat server & clients:

```bash
cd session-5
python chat_server.py
python chat_client.py --name client1
```

Run tests:

```bash
cd session-5
python -m unittest discover -v
```
