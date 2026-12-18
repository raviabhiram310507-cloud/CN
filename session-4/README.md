# Session 4 — TCP Organizational File & Text Transfer Application

A reliable, connection-oriented **TCP (`SOCK_STREAM`)** client-server application for sharing text messages and files between two systems within an organization, complete with SHA-256 integrity verification.

## Features

- **Connection-Oriented TCP Streaming**: Uses `SOCK_STREAM` on `127.0.0.1:9204` by default with newline-delimited JSON headers followed by exact-length binary streaming (`64 KiB` chunks).
- **Text & File Transfers**:
  - Upload and download any text or binary file (`UPLOAD` / `DOWNLOAD`).
  - Transfer real-time text messages or save memos directly to the organization repository (`TEXT` / `:save`).
  - List shared repository contents (`LIST`) with file sizes, SHA-256 digests, and timestamps.
- **Integrity & Path Safety**: Computes SHA-256 checksums on both sides to detect corruption (`INTEGRITY_ERROR`) and blocks path traversal (`../`, absolute paths).
- **Interactive CMD & Single-Shot CLI Client**: Run interactively in Command Prompt or automate single transfers via flags.
- **Zero External Dependencies**: Built entirely with Python's standard library (`Python 3.10+`).

## Project Structure

```text
.
├── transfer_protocol.py                        # TCP header framing, chunked streaming, SHA-256, and filename validation
├── file_server.py                              # Multi-threaded TCP file & text sharing server
├── file_client.py                              # Interactive CMD and CLI client for uploads, downloads, and text transfers
├── test_session4.py                            # Unit and TCP socket integration test suite
├── TCP_File_and_Text_Transfer_Documentation.docx  # Detailed Session 4 documentation & embedded screenshots
├── screenshots/                                # Server and client CMD demo screenshots
├── shared_files/                               # Shared organization folder (includes org_notice.txt)
└── README.md
```

## Documentation

- [TCP_File_and_Text_Transfer_Documentation.docx](TCP_File_and_Text_Transfer_Documentation.docx)

## Getting Started (Command Prompt)

### 1. Start the TCP File Server (Command Prompt 1)

```cmd
cd "C:\Users\ABHIRAM\Downloads\CN\session-4"
python file_server.py
```

### 2. Start the Client (Command Prompt 2)

```cmd
cd "C:\Users\ABHIRAM\Downloads\CN\session-4"
python file_client.py --name client1
```

Example interactive session:

```text
files[tcp]> :list
files[tcp]> :download org_notice.txt
files[tcp]> :upload shared_files\org_notice.txt
files[tcp]> :save team_update.txt Meeting moved to 3 PM
files[tcp]> Quarterly summary delivered reliably over TCP
files[tcp]> :ping
files[tcp]> :quit
```

**Single-shot CLI mode:**

```cmd
python file_client.py --list
python file_client.py --text "Server maintenance at 6 PM" --save-as notice.txt
python file_client.py --upload path\to\document.txt
python file_client.py --download org_notice.txt --out downloads
```

## Demo & Results

### TCP File/Text Server Logs

`file_server.py` listening on `127.0.0.1:9204`, logging `LIST`, `DOWNLOAD`, `TEXT`, and `UPLOAD` operations with SHA-256 verification:

![TCP File Server Output](screenshots/server-demo.png)

### TCP File/Text Client Session

`file_client.py --name client1` listing files, downloading `org_notice.txt`, saving `memo.txt`, uploading `org_notice.txt`, sending text, and checking latency (`0.42 ms`):

![TCP File Client Output](screenshots/client-demo.png)

## Running Tests

```cmd
cd "C:\Users\ABHIRAM\Downloads\CN\session-4"
python -m unittest discover -v
```
