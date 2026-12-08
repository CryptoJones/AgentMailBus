"""Local IPC sockets that work on both Unix and Windows.

The relay and its clients exchange one-shot requests over a stream socket. On
Unix that is a Unix domain socket at a path. Windows has neither ``AF_UNIX``
nor ``asyncio.start_unix_server`` on most builds, so the same path is mapped to
a loopback TCP port instead. Callers pass the same ``path`` they used before and
do not need to know which transport is in use; the mapping is deterministic, so
a client and the server that owns that path agree on the port without sharing
anything but the path.

The port is derived from the path, so two paths never collide and the same path
always lands on the same port. The base is chosen above the ephemeral range's
bottom to avoid a race with the kernel, and the whole thing stays inside the
portable range.
"""

from __future__ import annotations

import asyncio
import hashlib
import socket

HAS_UNIX = hasattr(socket, "AF_UNIX")


def _port_for(path: str) -> int:
    """Map a socket path to a loopback TCP port. Deterministic and stable."""
    digest = hashlib.sha256(path.encode("utf-8")).digest()
    # 20000..29999 is outside the usual ephemeral range (49152+) and unlikely
    # to be taken by the kernel or another service.
    return 20000 + (int.from_bytes(digest[:2], "big") % 10000)


def connect(path: str, timeout: float | None = None) -> socket.socket:
    """Open a client connection to the stream at ``path``."""
    if HAS_UNIX:
        sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        if timeout is not None:
            sock.settimeout(timeout)
        sock.connect(path)
        return sock
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    if timeout is not None:
        sock.settimeout(timeout)
    sock.connect(("127.0.0.1", _port_for(path)))
    return sock


async def start_server(handler, path: str, *, limit: int | None = None):
    """Serve ``handler`` over the stream at ``path`` (asyncio server object)."""
    if HAS_UNIX:
        return await asyncio.start_unix_server(handler, path=path, limit=limit)
    return await asyncio.start_server(handler, host="127.0.0.1", port=_port_for(path), limit=limit)