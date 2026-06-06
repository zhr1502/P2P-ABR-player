from __future__ import annotations

import math
import random
from dataclasses import dataclass, field

from swarm_abr.constants import CHUNK_DURATION_S, VIDEO_BITRATES_KBPS


@dataclass(frozen=True)
class NetworkSegment:
    start_s: float
    cdn_capacity_mbps: float


@dataclass(frozen=True)
class PeerProfile:
    upload_mbps: float
    latency_ms: float = 30.0
    loss_rate: float = 0.0
    jitter: float = 0.0

    def sample_upload_mbps(self, rng: random.Random) -> float:
        if self.jitter <= 0:
            return max(self.upload_mbps, 1e-6)
        factor = rng.uniform(1.0 - self.jitter, 1.0 + self.jitter)
        return max(self.upload_mbps * factor, 1e-6)

    def sample_latency_s(self, rng: random.Random) -> float:
        if self.jitter <= 0:
            return max(self.latency_ms / 1000.0, 0.0)
        factor = rng.uniform(1.0 - self.jitter, 1.0 + self.jitter)
        return max(self.latency_ms * factor / 1000.0, 0.0)

    def sample_lost(self, rng: random.Random) -> bool:
        return rng.random() < self.loss_rate


@dataclass(frozen=True)
class SwarmWorkload:
    num_clients: int
    num_chunks: int
    start_times_s: list[float]
    bitrates_kbps: list[int] = field(default_factory=lambda: list(VIDEO_BITRATES_KBPS))
    chunk_duration_s: float = CHUNK_DURATION_S
    cdn_segments: list[NetworkSegment] = field(default_factory=lambda: [NetworkSegment(0.0, 12.0)])
    peer_profiles: dict[int, PeerProfile] = field(default_factory=dict)
    chunk_size_jitter: float = 0.0
    seed: int = 1

    def __post_init__(self) -> None:
        if self.num_clients <= 0:
            raise ValueError("num_clients must be positive")
        if self.num_chunks <= 0:
            raise ValueError("num_chunks must be positive")
        if len(self.start_times_s) != self.num_clients:
            raise ValueError("start_times_s length must match num_clients")
        if not self.bitrates_kbps:
            raise ValueError("bitrates_kbps must not be empty")
        if self.chunk_duration_s <= 0:
            raise ValueError("chunk_duration_s must be positive")

    def cdn_capacity_at(self, timestamp_s: float) -> float:
        selected = self.cdn_segments[0]
        for segment in sorted(self.cdn_segments, key=lambda item: item.start_s):
            if segment.start_s <= timestamp_s:
                selected = segment
            else:
                break
        return selected.cdn_capacity_mbps

    def chunk_sizes_bytes(self, chunk_id: int) -> list[int]:
        rng = random.Random(self.seed + chunk_id * 7919)
        sizes = []
        for bitrate_kbps in self.bitrates_kbps:
            base_bits = bitrate_kbps * 1000.0 * self.chunk_duration_s
            if self.chunk_size_jitter > 0:
                factor = rng.uniform(1.0 - self.chunk_size_jitter, 1.0 + self.chunk_size_jitter)
            else:
                factor = 1.0
            sizes.append(max(1, int(math.ceil(base_bits * factor / 8.0))))
        return sizes

    def peer_profile(self, peer_id: int) -> PeerProfile:
        return self.peer_profiles.get(peer_id, PeerProfile(upload_mbps=1.5))


def make_staggered_workload(
    num_clients: int = 6,
    num_chunks: int = 24,
    stagger_s: float = 2.0,
    cdn_capacity_mbps: float = 8.0,
    peer_upload_mbps: float = 2.5,
    slow_peer_ids: set[int] | None = None,
    slow_upload_mbps: float = 0.2,
    seed: int = 1,
) -> SwarmWorkload:
    slow_peer_ids = slow_peer_ids or set()
    start_times = [idx * stagger_s for idx in range(num_clients)]
    profiles = {
        idx: PeerProfile(
            upload_mbps=slow_upload_mbps if idx in slow_peer_ids else peer_upload_mbps,
            latency_ms=40.0 if idx in slow_peer_ids else 25.0,
            jitter=0.05,
        )
        for idx in range(num_clients)
    }
    return SwarmWorkload(
        num_clients=num_clients,
        num_chunks=num_chunks,
        start_times_s=start_times,
        cdn_segments=[NetworkSegment(0.0, cdn_capacity_mbps)],
        peer_profiles=profiles,
        seed=seed,
    )
