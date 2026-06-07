from __future__ import annotations

import hashlib
import socket
import threading
import time
from dataclasses import dataclass
from typing import Mapping

from swarm_abr.net.framing import ProtocolError, recv_json, send_frame
from swarm_abr.net.models import ChunkKey


@dataclass(frozen=True)
class StoredChunk:
    data: bytes
    stored_at_s: float
    ttl_s: float

    @property
    def expires_at_s(self) -> float:
        return self.stored_at_s + self.ttl_s


class ChunkStore:
    def __init__(self, ttl_s: float = 30.0) -> None:
        self.ttl_s = ttl_s
        self._lock = threading.RLock()
        self._chunks: dict[tuple[int, int], StoredChunk] = {}

    def put(self, chunk_id: int, quality_idx: int, data: bytes, now_s: float | None = None) -> None:
        now = time.time() if now_s is None else now_s
        with self._lock:
            self._chunks[(chunk_id, quality_idx)] = StoredChunk(bytes(data), now, self.ttl_s)

    def get(self, chunk_id: int, quality_idx: int, now_s: float | None = None) -> bytes | None:
        now = time.time() if now_s is None else now_s
        with self._lock:
            self.expire(now)
            entry = self._chunks.get((chunk_id, quality_idx))
            return None if entry is None else entry.data

    def micro(self, key: ChunkKey, micro_chunks: int, now_s: float | None = None) -> bytes | None:
        data = self.get(key.chunk_id, key.quality_idx, now_s)
        if data is None:
            return None
        start, end = micro_range(len(data), key.micro_idx, micro_chunks)
        return data[start:end]

    def has(self, chunk_id: int, quality_idx: int, now_s: float | None = None) -> bool:
        return self.get(chunk_id, quality_idx, now_s) is not None

    def qualities_for(self, chunk_id: int, now_s: float | None = None) -> list[int]:
        now = time.time() if now_s is None else now_s
        with self._lock:
            self.expire(now)
            return sorted(quality_idx for stored_chunk_id, quality_idx in self._chunks if stored_chunk_id == chunk_id)

    def expire(self, now_s: float | None = None) -> None:
        now = time.time() if now_s is None else now_s
        expired = [key for key, entry in self._chunks.items() if entry.expires_at_s <= now]
        for key in expired:
            del self._chunks[key]

    def manifest(self) -> list[dict[str, int | float]]:
        with self._lock:
            self.expire(time.time())
            rows = []
            for (chunk_id, quality_idx), entry in self._chunks.items():
                rows.append(
                    {
                        "chunk_id": chunk_id,
                        "quality_idx": quality_idx,
                        "bytes": len(entry.data),
                        "expires_at_s": entry.expires_at_s,
                    }
                )
            return sorted(rows, key=lambda row: (int(row["chunk_id"]), int(row["quality_idx"])))


class UploadService:
    def __init__(
        self,
        store: ChunkStore,
        client_id: str,
        token: str,
        host: str = "127.0.0.1",
        port: int = 0,
    ) -> None:
        self.store = store
        self.client_id = client_id
        self.token = token
        self.host = host
        self.port = port
        self._sock: socket.socket | None = None
        self._thread: threading.Thread | None = None
        self._stop = threading.Event()

    def start(self) -> None:
        if self._sock is not None:
            return
        family = socket.AF_INET6 if ":" in self.host else socket.AF_INET
        sock = socket.socket(family, socket.SOCK_STREAM)
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        sock.bind((self.host, self.port))
        sock.listen()
        sock.settimeout(0.2)
        self._sock = sock
        self.host, self.port = sock.getsockname()[:2]
        self._thread = threading.Thread(target=self._serve, name=f"upload-{self.client_id}", daemon=True)
        self._thread.start()

    def stop(self) -> None:
        self._stop.set()
        sock = self._sock
        if sock is not None:
            try:
                sock.close()
            except OSError:
                pass
        if self._thread is not None:
            self._thread.join(timeout=2.0)
        self._sock = None
        self._thread = None

    def candidate(self) -> dict[str, object]:
        return self.candidate_for_host(self.host)

    def candidate_for_host(self, host: str) -> dict[str, object]:
        family = "ipv6" if ":" in host else "ipv4"
        return {
            "type": "host",
            "ip": host,
            "port": self.port,
            "family": family,
            "ifname": "loopback" if host.startswith("127.") or host == "::1" else None,
        }

    def _serve(self) -> None:
        assert self._sock is not None
        while not self._stop.is_set():
            try:
                conn, _ = self._sock.accept()
            except socket.timeout:
                continue
            except OSError:
                break
            threading.Thread(target=self._handle_conn, args=(conn,), daemon=True).start()

    def _handle_conn(self, conn: socket.socket) -> None:
        with conn:
            conn.settimeout(10.0)
            while not self._stop.is_set():
                try:
                    request = recv_json(conn)
                    response_meta, payload = self._handle_request(request)
                    send_frame(conn, response_meta)
                    if payload is not None:
                        send_frame(conn, payload)
                except (EOFError, OSError):
                    return
                except Exception as exc:
                    try:
                        send_frame(conn, {"status": "error", "error": str(exc)})
                    except OSError:
                        return

    def _handle_request(self, request: Mapping[str, object]) -> tuple[dict[str, object], bytes | None]:
        if request.get("type") == "ping":
            return {"status": "ok", "type": "pong", "client_id": self.client_id}, None
        if request.get("type") == "have":
            if request.get("token") != self.token:
                raise PermissionError("invalid peer token")
            chunk_id = int(request["chunk_id"])
            return {
                "status": "ok",
                "chunk_id": chunk_id,
                "qualities": self.store.qualities_for(chunk_id),
            }, None
        if request.get("type") != "request_micro":
            raise ProtocolError("unknown request type")
        if request.get("token") != self.token:
            raise PermissionError("invalid peer token")
        key = ChunkKey.from_mapping(request)
        micro_chunks = int(request.get("micro_chunks", 1))
        if micro_chunks <= 0:
            raise ValueError("micro_chunks must be positive")
        data = self.store.micro(key, micro_chunks)
        if data is None:
            return {"status": "missing", **key.to_dict()}, None
        digest = hashlib.sha256(data).hexdigest()
        return {"status": "ok", **key.to_dict(), "bytes": len(data), "sha256": digest}, data


def micro_range(total_size: int, micro_idx: int, micro_chunks: int) -> tuple[int, int]:
    if micro_chunks <= 0:
        raise ValueError("micro_chunks must be positive")
    if micro_idx < 0 or micro_idx >= micro_chunks:
        raise ValueError("micro_idx out of range")
    base = total_size // micro_chunks
    remainder = total_size % micro_chunks
    start = micro_idx * base + min(micro_idx, remainder)
    size = base + (1 if micro_idx < remainder else 0)
    return start, start + size
