from __future__ import annotations

import time
from dataclasses import dataclass, field
import socket

from swarm_abr.net.models import ChunkKey, PeerInfo
from swarm_abr.net.transport import DdlTimeout, TcpDirectTransport, request_on_socket


@dataclass
class PeerStats:
    peer_id: str
    successes: int = 0
    failures: int = 0
    bytes_received: int = 0
    last_rtt_s: float | None = None
    last_throughput_mbps: float | None = None


@dataclass
class PeerConnectionPool:
    transport: TcpDirectTransport = field(default_factory=TcpDirectTransport)
    peers: dict[str, PeerInfo] = field(default_factory=dict)
    stats: dict[str, PeerStats] = field(default_factory=dict)
    sockets: dict[str, socket.socket] = field(default_factory=dict)

    def update_peers(self, peers: list[PeerInfo]) -> None:
        old_ids = set(self.peers)
        self.peers = {peer.client_id: peer for peer in peers}
        for peer in peers:
            self.stats.setdefault(peer.client_id, PeerStats(peer_id=peer.client_id))
        for peer_id in old_ids - set(self.peers):
            self.close(peer_id)

    def connectivity_check(self) -> dict[str, float | None]:
        results: dict[str, float | None] = {}
        for peer_id, peer in self.peers.items():
            try:
                rtt = self.transport.ping(peer)
                self.stats.setdefault(peer_id, PeerStats(peer_id=peer_id)).last_rtt_s = rtt
                results[peer_id] = rtt
            except Exception:
                self.stats.setdefault(peer_id, PeerStats(peer_id=peer_id)).failures += 1
                results[peer_id] = None
        return results

    def request(self, peer_id: str, key: ChunkKey, micro_chunks: int, deadline_s: float) -> bytes:
        peer = self.peers[peer_id]
        stats = self.stats.setdefault(peer_id, PeerStats(peer_id=peer_id))
        start = time.monotonic()
        try:
            payload = request_on_socket(self._socket(peer_id), peer, key, micro_chunks, deadline_s)
        except Exception:
            self.close(peer_id)
            stats.failures += 1
            raise
        elapsed = max(time.monotonic() - start, 1e-9)
        stats.successes += 1
        stats.bytes_received += len(payload)
        stats.last_throughput_mbps = len(payload) * 8.0 / 1_000_000.0 / elapsed
        return payload

    def request_with_fallback_marker(
        self,
        peer_id: str,
        key: ChunkKey,
        micro_chunks: int,
        deadline_s: float,
    ) -> tuple[bytes | None, bool]:
        try:
            return self.request(peer_id, key, micro_chunks, deadline_s), False
        except DdlTimeout:
            return None, True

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

    def _socket(self, peer_id: str) -> socket.socket:
        sock = self.sockets.get(peer_id)
        if sock is not None:
            return sock
        peer = self.peers[peer_id]
        sock = self.transport.connect(peer)
        self.sockets[peer_id] = sock
        return sock
