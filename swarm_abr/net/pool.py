from __future__ import annotations

import concurrent.futures
import errno
import socket
import threading
from dataclasses import dataclass
from typing import Callable, TypeVar

from swarm_abr.net.framing import recv_json, send_frame
from swarm_abr.net.models import ChunkKey, PeerInfo
from swarm_abr.net.transport import DdlTimeout, TcpDirectTransport, TransportError, request_on_socket


T = TypeVar("T")
STALE_SOCKET_ERRNOS = {errno.EBADF, errno.ECONNRESET, errno.EPIPE, errno.ENOTCONN}


@dataclass
class PeerStats:
    bytes_received: int = 0
    successes: int = 0
    failures: int = 0


class PeerConnectionPool:
    def __init__(self, transport: TcpDirectTransport | None = None) -> None:
        self.transport = transport or TcpDirectTransport()
        self.peers: dict[str, PeerInfo] = {}
        self.stats: dict[str, PeerStats] = {}
        self.sockets: dict[str, socket.socket] = {}
        self.members: set[str] = set()
        self.locks: dict[str, threading.Lock] = {}
        self.used_since_refresh: set[str] = set()
        self._locks_guard = threading.Lock()

    def ensure_known(self, peers: list[PeerInfo] | tuple[PeerInfo, ...]) -> None:
        for peer in peers:
            self.peers[peer.client_id] = peer
            self.stats.setdefault(peer.client_id, PeerStats())
            self._lock_for(peer.client_id)

    def set_members(self, members: list[PeerInfo] | tuple[PeerInfo, ...]) -> None:
        self.ensure_known(members)
        self.members = {peer.client_id for peer in members}
        keep = set(self.members) | set(self.used_since_refresh)
        for peer_id in sorted(set(self.peers) - keep):
            self.close(peer_id)
            self.peers.pop(peer_id, None)
            self.stats.pop(peer_id, None)
            with self._locks_guard:
                self.locks.pop(peer_id, None)
        self.used_since_refresh.clear()

    def update_peers(self, peers: list[PeerInfo] | tuple[PeerInfo, ...]) -> None:
        self.ensure_known(peers)
        self.set_members(list(peers))

    def connectivity_check(self, peer: PeerInfo, deadline_s: float = 1.0) -> bool:
        self.ensure_known([peer])

        def do_ping(sock: socket.socket) -> bool:
            sock.settimeout(deadline_s)
            send_frame(sock, {"type": "ping"})
            response = recv_json(sock)
            return response.get("status") == "ok"

        try:
            return self._with_socket(peer.client_id, deadline_s, do_ping)
        except Exception:
            return False

    def request(
        self,
        peer: PeerInfo,
        key: ChunkKey,
        micro_chunks: int,
        deadline_s: float,
    ) -> bytes:
        self.ensure_known([peer])

        def do_request(sock: socket.socket) -> bytes:
            try:
                return request_on_socket(sock, peer, key, micro_chunks, deadline_s)
            except socket.timeout as exc:
                raise DdlTimeout(f"deadline exceeded requesting {key}") from exc

        payload = self._with_socket(peer.client_id, deadline_s, do_request)
        stats = self.stats.setdefault(peer.client_id, PeerStats())
        stats.bytes_received += len(payload)
        stats.successes += 1
        return payload

    def have(self, chunk_id: int, deadline_s: float) -> dict[str, list[int]]:
        member_ids = sorted(self.members)
        results: dict[str, list[int]] = {}
        if not member_ids:
            return results

        def query(peer_id: str) -> tuple[str, list[int] | None]:
            peer = self.peers[peer_id]

            def do_have(sock: socket.socket) -> list[int]:
                sock.settimeout(deadline_s)
                send_frame(sock, {"type": "have", "token": peer.token, "chunk_id": chunk_id})
                response = recv_json(sock)
                if response.get("status") != "ok":
                    raise TransportError(str(response))
                return sorted(int(quality) for quality in response.get("qualities", []))

            try:
                return peer_id, self._with_socket(peer_id, deadline_s, do_have)
            except Exception:
                return peer_id, None

        with concurrent.futures.ThreadPoolExecutor(max_workers=max(1, len(member_ids))) as executor:
            for peer_id, qualities in executor.map(query, member_ids):
                if qualities is not None:
                    results[peer_id] = qualities
        return results

    def close(self, peer_id: str) -> None:
        sock = self.sockets.pop(peer_id, None)
        if sock is not None:
            try:
                sock.close()
            except OSError:
                pass

    def close_all(self) -> None:
        for peer_id in list(self.sockets):
            self.close(peer_id)

    def _with_socket(self, peer_id: str, deadline_s: float, fn: Callable[[socket.socket], T]) -> T:
        del deadline_s
        lock = self._lock_for(peer_id)
        with lock:
            reused = peer_id in self.sockets
            try:
                result = fn(self._socket(peer_id))
            except (EOFError, BrokenPipeError, ConnectionResetError) as exc:
                if not reused:
                    self._record_failure(peer_id)
                    self.close(peer_id)
                    raise exc
                self.close(peer_id)
                try:
                    result = fn(self._socket(peer_id))
                except Exception:
                    self._record_failure(peer_id)
                    self.close(peer_id)
                    raise
            except OSError as exc:
                if not _is_stale_socket_error(exc):
                    self._record_failure(peer_id)
                    self.close(peer_id)
                    raise
                if not reused:
                    self._record_failure(peer_id)
                    self.close(peer_id)
                    raise
                self.close(peer_id)
                try:
                    result = fn(self._socket(peer_id))
                except Exception:
                    self._record_failure(peer_id)
                    self.close(peer_id)
                    raise
            except Exception:
                self._record_failure(peer_id)
                self.close(peer_id)
                raise
            self.used_since_refresh.add(peer_id)
            return result

    def _socket(self, peer_id: str) -> socket.socket:
        sock = self.sockets.get(peer_id)
        if sock is not None:
            return sock
        peer = self.peers[peer_id]
        sock = self.transport.connect(peer)
        self.sockets[peer_id] = sock
        return sock

    def _lock_for(self, peer_id: str) -> threading.Lock:
        with self._locks_guard:
            lock = self.locks.get(peer_id)
            if lock is None:
                lock = threading.Lock()
                self.locks[peer_id] = lock
            return lock

    def _record_failure(self, peer_id: str) -> None:
        self.stats.setdefault(peer_id, PeerStats()).failures += 1


def request_with_fallback_marker(
    pool: PeerConnectionPool,
    peer: PeerInfo,
    key: ChunkKey,
    micro_chunks: int,
    deadline_s: float,
) -> tuple[bytes | None, bool]:
    try:
        return pool.request(peer, key, micro_chunks, deadline_s), False
    except DdlTimeout:
        return None, True
    except Exception:
        return None, True


def _is_stale_socket_error(exc: OSError) -> bool:
    return getattr(exc, "errno", None) in STALE_SOCKET_ERRNOS
