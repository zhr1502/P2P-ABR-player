from __future__ import annotations

import json
import socket
import struct
from typing import Any


HEADER = struct.Struct("!I")
MAX_FRAME_BYTES = 64 * 1024 * 1024


class ProtocolError(RuntimeError):
    pass


def send_frame(sock: socket.socket, payload: dict[str, Any] | bytes) -> None:
    if isinstance(payload, dict):
        body = json.dumps(payload, separators=(",", ":")).encode("utf-8")
    else:
        body = payload
    if len(body) > MAX_FRAME_BYTES:
        raise ProtocolError("frame too large")
    sock.sendall(HEADER.pack(len(body)) + body)


def recv_frame(sock: socket.socket) -> bytes:
    raw_size = recv_exact(sock, HEADER.size)
    if not raw_size:
        raise EOFError("connection closed before frame header")
    size = HEADER.unpack(raw_size)[0]
    if size > MAX_FRAME_BYTES:
        raise ProtocolError("frame too large")
    return recv_exact(sock, size)


def recv_json(sock: socket.socket) -> dict[str, Any]:
    frame = recv_frame(sock)
    try:
        decoded = json.loads(frame.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ProtocolError("invalid JSON frame") from exc
    if not isinstance(decoded, dict):
        raise ProtocolError("JSON frame must be an object")
    return decoded


def recv_exact(sock: socket.socket, size: int) -> bytes:
    chunks = []
    remaining = size
    while remaining > 0:
        chunk = sock.recv(remaining)
        if not chunk:
            if chunks:
                raise EOFError("connection closed mid-frame")
            return b""
        chunks.append(chunk)
        remaining -= len(chunk)
    return b"".join(chunks)
