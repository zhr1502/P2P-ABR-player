from __future__ import annotations

import hashlib
import socket
import time
from dataclasses import dataclass

from swarm_abr.config import SwarmAbrConfig
from swarm_abr.net.framing import recv_frame, recv_json, send_frame
from swarm_abr.net.models import Candidate, ChunkKey, PeerInfo


class DdlTimeout(TimeoutError):
    pass


class TransportError(RuntimeError):
    pass


@dataclass
class TcpDirectTransport:
    connect_timeout_s: float = 1.0
    idle_timeout_s: float = 10.0

    def connect(self, peer: PeerInfo) -> socket.socket:
        last_error: OSError | None = None
        for candidate in self._candidate_order(peer.candidates):
            try:
                sock = socket.socket(candidate.socket_family, socket.SOCK_STREAM)
                sock.settimeout(self.connect_timeout_s)
                address = (candidate.ip, candidate.port)
                if candidate.family == "ipv6":
                    address = (candidate.ip, candidate.port, 0, 0)
                sock.connect(address)
                sock.settimeout(self.idle_timeout_s)
                return sock
            except OSError as exc:
                last_error = exc
                try:
                    sock.close()
                except OSError:
                    pass
        raise TransportError(f"could not connect to peer {peer.client_id}: {last_error}")

    def ping(self, peer: PeerInfo) -> float:
        start = time.monotonic()
        with self.connect(peer) as sock:
            send_frame(sock, {"type": "ping"})
            response = recv_json(sock)
        if response.get("status") != "ok":
            raise TransportError(f"ping failed: {response}")
        return time.monotonic() - start

    def request(
        self,
        peer: PeerInfo,
        key: ChunkKey,
        micro_chunks: int,
        deadline_s: float,
    ) -> bytes:
        try:
            with self.connect(peer) as sock:
                payload = request_on_socket(sock, peer, key, micro_chunks, deadline_s)
        except socket.timeout as exc:
            raise DdlTimeout(f"deadline exceeded requesting {key}") from exc
        return payload

    def _candidate_order(self, candidates: tuple[Candidate, ...]) -> list[Candidate]:
        return sorted(candidates, key=lambda candidate: 0 if candidate.family == "ipv4" else 1)


def request_on_socket(
    sock: socket.socket,
    peer: PeerInfo,
    key: ChunkKey,
    micro_chunks: int,
    deadline_s: float,
) -> bytes:
    start = time.monotonic()
    sock.settimeout(deadline_s)
    send_frame(
        sock,
        {
            "type": "request_micro",
            "token": peer.token,
            **key.to_dict(),
            "micro_chunks": micro_chunks,
        },
    )
    meta = recv_json(sock)
    elapsed = time.monotonic() - start
    remaining = deadline_s - elapsed
    if remaining <= 0:
        raise DdlTimeout(f"deadline exceeded requesting {key}")
    sock.settimeout(remaining)
    if meta.get("status") == "missing":
        raise FileNotFoundError(f"peer does not have {key}")
    if meta.get("status") != "ok":
        raise TransportError(str(meta))
    payload = recv_frame(sock)
    if time.monotonic() - start > deadline_s:
        raise DdlTimeout(f"deadline exceeded requesting {key}")
    expected_size = int(meta.get("bytes", -1))
    if expected_size != len(payload):
        raise TransportError("payload size mismatch")
    expected_hash = meta.get("sha256")
    if expected_hash and hashlib.sha256(payload).hexdigest() != expected_hash:
        raise TransportError("payload checksum mismatch")
    return payload


class UdpPunchTransport:
    def connect(self, peer: PeerInfo) -> None:
        raise NotImplementedError("UDP punching transport is reserved for a later phase")

    def request(self, peer: PeerInfo, key: ChunkKey, micro_chunks: int, deadline_s: float) -> bytes:
        raise NotImplementedError("UDP punching transport is reserved for a later phase")


def create_transport(config: SwarmAbrConfig) -> TcpDirectTransport | UdpPunchTransport:
    if config.transport_mode == "tcp":
        return TcpDirectTransport()
    if config.transport_mode == "udp":
        return UdpPunchTransport()
    raise ValueError(f"unknown transport_mode: {config.transport_mode}")
