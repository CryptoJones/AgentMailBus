"""One-shot client for the relay's local socket."""

from __future__ import annotations

from pathlib import Path

from agentmailbus import sock
from agentmailbus.protocol import dumps, loads


def local_rpc(path: Path, payload: dict, timeout: float = 30) -> dict:
    """One request on the relay socket. The timeout covers a 5 s register plus a 15 s send."""
    with sock.connect(str(path), timeout=timeout) as sock_conn:
        sock_conn.sendall((dumps(payload) + "\n").encode())
        buf = b""
        while b"\n" not in buf:
            chunk = sock_conn.recv(65536)
            if not chunk:
                break
            buf += chunk
    if not buf:
        return {"ok": False, "error": "no-reply"}
    return loads(buf.split(b"\n", 1)[0])
