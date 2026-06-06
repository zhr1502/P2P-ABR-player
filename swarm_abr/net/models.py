from __future__ import annotations

import ipaddress
import socket
from dataclasses import asdict, dataclass
from typing import Any, Mapping


@dataclass(frozen=True)
class Candidate:
    ip: str
    port: int
    family: str
    type: str = "host"
    ifname: str | None = None

    @classmethod
    def from_mapping(cls, values: Mapping[str, Any]) -> Candidate:
        candidate = cls(
            ip=str(values["ip"]),
            port=int(values["port"]),
            family=str(values.get("family", "ipv4")),
            type=str(values.get("type", "host")),
            ifname=values.get("ifname"),
        )
        candidate.validate()
        return candidate

    def validate(self) -> None:
        if self.port <= 0 or self.port > 65535:
            raise ValueError("candidate port must be in 1..65535")
        if self.type != "host":
            raise ValueError("only host candidates are enabled in P2")
        address = ipaddress.ip_address(self.ip)
        if self.family not in {"ipv4", "ipv6"}:
            raise ValueError("candidate family must be ipv4 or ipv6")
        if self.family == "ipv4" and address.version != 4:
            raise ValueError("candidate family/ip version mismatch")
        if self.family == "ipv6" and address.version != 6:
            raise ValueError("candidate family/ip version mismatch")
        if address.is_unspecified or address.is_multicast:
            raise ValueError("candidate address must be directly reachable")

    @property
    def socket_family(self) -> socket.AddressFamily:
        return socket.AF_INET6 if self.family == "ipv6" else socket.AF_INET

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True)
class PeerInfo:
    client_id: str
    token: str
    playhead_s: float
    candidates: tuple[Candidate, ...]

    @classmethod
    def from_mapping(cls, values: Mapping[str, Any]) -> PeerInfo:
        return cls(
            client_id=str(values["client_id"]),
            token=str(values.get("token", "")),
            playhead_s=float(values.get("playhead_s", 0.0)),
            candidates=tuple(Candidate.from_mapping(item) for item in values.get("candidates", [])),
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "client_id": self.client_id,
            "token": self.token,
            "playhead_s": self.playhead_s,
            "candidates": [candidate.to_dict() for candidate in self.candidates],
        }


@dataclass(frozen=True)
class ChunkKey:
    chunk_id: int
    quality_idx: int
    micro_idx: int = 0

    @classmethod
    def from_mapping(cls, values: Mapping[str, Any]) -> ChunkKey:
        return cls(
            chunk_id=int(values["chunk_id"]),
            quality_idx=int(values["quality_idx"]),
            micro_idx=int(values.get("micro_idx", 0)),
        )

    def to_dict(self) -> dict[str, int]:
        return asdict(self)


def parse_candidates(values: Any) -> tuple[Candidate, ...]:
    if values is None:
        return ()
    if not isinstance(values, list):
        raise ValueError("candidates must be a list")
    result = []
    seen = set()
    for item in values:
        candidate = Candidate.from_mapping(item)
        key = (candidate.type, candidate.ip, candidate.port, candidate.family, candidate.ifname)
        if key in seen:
            continue
        seen.add(key)
        result.append(candidate)
    return tuple(result)
