from __future__ import annotations

import argparse
import json
import threading
import time
from dataclasses import dataclass
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any
from urllib.parse import parse_qs, urlparse

from swarm_abr.net.models import Candidate, PeerInfo, parse_candidates


@dataclass
class ClientRecord:
    session_id: str
    client_id: str
    token: str
    playhead_s: float
    candidates: tuple[Candidate, ...]
    last_seen_s: float


@dataclass(frozen=True)
class ChunkRecord:
    session_id: str
    client_id: str
    chunk_id: int
    quality_idx: int
    download_ts_s: float


class TrackerState:
    def __init__(self, ttl_s: float = 30.0, client_timeout_s: float = 60.0) -> None:
        self.ttl_s = ttl_s
        self.client_timeout_s = client_timeout_s
        self._lock = threading.RLock()
        self._clients: dict[tuple[str, str], ClientRecord] = {}
        self._chunks: list[ChunkRecord] = []

    def register(
        self,
        session_id: str,
        client_id: str,
        token: str,
        playhead_s: float,
        candidates: tuple[Candidate, ...],
        now_s: float | None = None,
    ) -> PeerInfo:
        now = time.time() if now_s is None else now_s
        with self._lock:
            self._clients[(session_id, client_id)] = ClientRecord(
                session_id=session_id,
                client_id=client_id,
                token=token,
                playhead_s=playhead_s,
                candidates=candidates,
                last_seen_s=now,
            )
            return self._peer_info(self._clients[(session_id, client_id)])

    def heartbeat(
        self,
        session_id: str,
        client_id: str,
        token: str,
        playhead_s: float,
        now_s: float | None = None,
    ) -> None:
        now = time.time() if now_s is None else now_s
        with self._lock:
            record = self._require_client(session_id, client_id, token)
            record.playhead_s = playhead_s
            record.last_seen_s = now

    def register_chunk(
        self,
        session_id: str,
        client_id: str,
        token: str,
        chunk_id: int,
        quality_idx: int,
        download_ts_s: float | None = None,
    ) -> None:
        now = time.time() if download_ts_s is None else download_ts_s
        with self._lock:
            self._require_client(session_id, client_id, token)
            self._chunks.append(
                ChunkRecord(
                    session_id=session_id,
                    client_id=client_id,
                    chunk_id=chunk_id,
                    quality_idx=quality_idx,
                    download_ts_s=now,
                )
            )
            self.expire(now)

    def swarm(
        self,
        session_id: str,
        client_id: str,
        token: str,
        limit: int = 20,
        now_s: float | None = None,
    ) -> list[PeerInfo]:
        with self._lock:
            self.expire(now_s)
            self_record = self._require_client(session_id, client_id, token)
            peers = [
                record
                for key, record in self._clients.items()
                if key[0] == session_id and key[1] != client_id
            ]
            peers.sort(key=lambda record: (abs(record.playhead_s - self_record.playhead_s), record.client_id))
            return [self._peer_info(record) for record in peers[:limit]]

    def chunk_peers(
        self,
        session_id: str,
        client_id: str,
        token: str,
        chunk_id: int,
        quality_idx: int,
        limit: int = 20,
        now_s: float | None = None,
    ) -> list[PeerInfo]:
        with self._lock:
            self.expire(now_s)
            self._require_client(session_id, client_id, token)
            owner_ids = []
            seen = set()
            for record in sorted(self._chunks, key=lambda item: item.download_ts_s, reverse=True):
                if record.session_id != session_id or record.client_id == client_id:
                    continue
                if record.chunk_id != chunk_id or record.quality_idx != quality_idx:
                    continue
                if record.client_id in seen:
                    continue
                seen.add(record.client_id)
                owner_ids.append(record.client_id)
            peers = []
            for owner_id in owner_ids[:limit]:
                record = self._clients.get((session_id, owner_id))
                if record is not None:
                    peers.append(self._peer_info(record))
            return peers

    def expire(self, now_s: float | None = None) -> None:
        now = time.time() if now_s is None else now_s
        min_chunk_ts = now - self.ttl_s
        min_client_ts = now - self.client_timeout_s
        self._chunks = [record for record in self._chunks if record.download_ts_s >= min_chunk_ts]
        expired_clients = [
            key for key, record in self._clients.items() if record.last_seen_s < min_client_ts
        ]
        for key in expired_clients:
            del self._clients[key]

    def snapshot(self) -> dict[str, Any]:
        with self._lock:
            self.expire(time.time())
            return {
                "clients": [self._client_to_dict(record) for record in self._clients.values()],
                "chunks": [record.__dict__ for record in self._chunks],
            }

    def _require_client(self, session_id: str, client_id: str, token: str) -> ClientRecord:
        record = self._clients.get((session_id, client_id))
        if record is None:
            raise KeyError("client is not registered")
        if record.token != token:
            raise PermissionError("invalid token")
        return record

    def _peer_info(self, record: ClientRecord) -> PeerInfo:
        return PeerInfo(
            client_id=record.client_id,
            token=record.token,
            playhead_s=record.playhead_s,
            candidates=record.candidates,
        )

    def _client_to_dict(self, record: ClientRecord) -> dict[str, Any]:
        return {
            "session_id": record.session_id,
            "client_id": record.client_id,
            "playhead_s": record.playhead_s,
            "last_seen_s": record.last_seen_s,
            "candidates": [candidate.to_dict() for candidate in record.candidates],
        }


def create_tracker_app(state: TrackerState) -> type[BaseHTTPRequestHandler]:
    class TrackerHandler(BaseHTTPRequestHandler):
        server_version = "SwarmAbrTracker/0.1"

        def do_GET(self) -> None:
            parsed = urlparse(self.path)
            query = {key: values[-1] for key, values in parse_qs(parsed.query).items()}
            try:
                if parsed.path == "/healthz":
                    self._send_json({"ok": True})
                elif parsed.path == "/swarm":
                    peers = state.swarm(
                        session_id=_required(query, "session_id"),
                        client_id=_required(query, "client_id"),
                        token=_required(query, "token"),
                        limit=int(query.get("limit", 20)),
                    )
                    self._send_json({"peers": [peer.to_dict() for peer in peers]})
                elif parsed.path == "/chunk_peers":
                    peers = state.chunk_peers(
                        session_id=_required(query, "session_id"),
                        client_id=_required(query, "client_id"),
                        token=_required(query, "token"),
                        chunk_id=int(_required(query, "chunk_id")),
                        quality_idx=int(_required(query, "quality_idx")),
                        limit=int(query.get("limit", 20)),
                    )
                    self._send_json({"peers": [peer.to_dict() for peer in peers]})
                elif parsed.path == "/snapshot":
                    self._send_json(state.snapshot())
                else:
                    self._send_json({"error": "not found"}, status=404)
            except Exception as exc:
                self._send_error(exc)

        def do_POST(self) -> None:
            try:
                payload = self._read_json()
                if self.path == "/register":
                    peer = state.register(
                        session_id=_required(payload, "session_id"),
                        client_id=_required(payload, "client_id"),
                        token=_required(payload, "token"),
                        playhead_s=float(payload.get("playhead_s", 0.0)),
                        candidates=parse_candidates(payload.get("candidates", [])),
                    )
                    self._send_json({"self": peer.to_dict()})
                elif self.path == "/heartbeat":
                    state.heartbeat(
                        session_id=_required(payload, "session_id"),
                        client_id=_required(payload, "client_id"),
                        token=_required(payload, "token"),
                        playhead_s=float(payload.get("playhead_s", 0.0)),
                    )
                    self._send_json({"ok": True})
                elif self.path == "/chunks":
                    state.register_chunk(
                        session_id=_required(payload, "session_id"),
                        client_id=_required(payload, "client_id"),
                        token=_required(payload, "token"),
                        chunk_id=int(_required(payload, "chunk_id")),
                        quality_idx=int(_required(payload, "quality_idx")),
                    )
                    self._send_json({"ok": True})
                else:
                    self._send_json({"error": "not found"}, status=404)
            except Exception as exc:
                self._send_error(exc)

        def log_message(self, format: str, *args: object) -> None:
            return

        def _read_json(self) -> dict[str, Any]:
            length = int(self.headers.get("content-length", "0"))
            data = self.rfile.read(length)
            decoded = json.loads(data.decode("utf-8") or "{}")
            if not isinstance(decoded, dict):
                raise ValueError("JSON body must be an object")
            return decoded

        def _send_json(self, payload: dict[str, Any], status: int = 200) -> None:
            body = json.dumps(payload, separators=(",", ":")).encode("utf-8")
            self.send_response(status)
            self.send_header("content-type", "application/json")
            self.send_header("content-length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def _send_error(self, exc: Exception) -> None:
            if isinstance(exc, PermissionError):
                status = 403
            elif isinstance(exc, KeyError):
                status = 404
            elif isinstance(exc, (ValueError, TypeError, json.JSONDecodeError)):
                status = 400
            else:
                status = 500
            self._send_json({"error": str(exc)}, status=status)

    return TrackerHandler


def run_tracker(host: str = "127.0.0.1", port: int = 9000, ttl_s: float = 30.0) -> ThreadingHTTPServer:
    state = TrackerState(ttl_s=ttl_s)
    server = ThreadingHTTPServer((host, port), create_tracker_app(state))
    server.serve_forever()
    return server


def _required(values: dict[str, Any], key: str) -> str:
    value = values.get(key)
    if value in (None, ""):
        raise ValueError(f"missing required field: {key}")
    return str(value)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Run the Swarm-ABR HTTP tracker.")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=9000)
    parser.add_argument("--ttl-s", type=float, default=30.0)
    args = parser.parse_args(argv)
    run_tracker(args.host, args.port, ttl_s=args.ttl_s)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
