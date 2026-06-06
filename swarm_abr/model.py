from __future__ import annotations

from dataclasses import dataclass, field
from enum import StrEnum
from typing import Mapping

from swarm_abr.constants import BITS_PER_BYTE, CHUNK_DURATION_S, VIDEO_BITRATES_KBPS


class Source(StrEnum):
    CDN = "CDN"
    P2P = "P2P"
    SLEEP = "SLEEP"


@dataclass(frozen=True)
class ScoreBreakdown:
    """BOLA scores for one quality level.

    ``chunk_size_bits`` uses bits, while buffer and chunk duration use seconds.
    """

    quality_idx: int
    chunk_size_bits: float
    utility: float
    rho_cdn: float | None
    rho_p2p: float | None


@dataclass(frozen=True)
class SwarmAbrState:
    """State consumed by the Swarm-BOLA scheduler.

    Unit convention is intentionally explicit: ``chunk_sizes_bytes`` are bytes,
    derived BOLA sizes are bits, and all buffer/playback quantities are seconds.
    """

    client_id: int
    chunk_id: int
    timestamp_s: float
    q_buffer_s: float
    chunk_sizes_bytes: list[int]
    eta_global: float = 0.0
    peer_rates_mbps: Mapping[int, float] = field(default_factory=dict)
    w_incentive: float = 0.0
    gamma: float = 4.3
    p_chunk_s: float = CHUNK_DURATION_S
    q_max_s: float = 30.0
    last_quality_idx: int = 0
    throughput_history_mbps: list[float] = field(default_factory=list)
    available_bitrates_kbps: list[int] = field(default_factory=lambda: list(VIDEO_BITRATES_KBPS))

    def __post_init__(self) -> None:
        if not self.chunk_sizes_bytes:
            raise ValueError("chunk_sizes_bytes must not be empty")
        if any(size <= 0 for size in self.chunk_sizes_bytes):
            raise ValueError("chunk sizes must be positive")
        if self.p_chunk_s <= 0:
            raise ValueError("p_chunk_s must be positive")
        if self.q_max_s <= 1:
            raise ValueError("q_max_s must be greater than 1 second")
        if len(self.available_bitrates_kbps) != len(self.chunk_sizes_bytes):
            raise ValueError("bitrate ladder and chunk size ladder length must match")

    @property
    def chunk_sizes_bits(self) -> list[float]:
        return [float(size) * BITS_PER_BYTE for size in self.chunk_sizes_bytes]

    def bitrate_mbps(self, quality_idx: int) -> float:
        size_bits = self.chunk_sizes_bits[quality_idx]
        return size_bits / self.p_chunk_s / 1_000_000.0


@dataclass(frozen=True)
class Decision:
    quality_idx: int
    source: Source
    sleep_s: float = 0.0
    score: float | None = None
    scores: tuple[ScoreBreakdown, ...] = ()

    @property
    def should_sleep(self) -> bool:
        return self.source == Source.SLEEP


@dataclass(frozen=True)
class MicroChunkResult:
    micro_idx: int
    source: Source
    bytes: int
    download_s: float
    peer_id: int | None = None
    deadline_s: float | None = None
    success: bool = True
    ddl_fallback: bool = False


@dataclass(frozen=True)
class ChunkResult:
    client_id: int
    chunk_id: int
    source: Source
    quality_idx: int
    bytes: int
    download_s: float
    rebuffer_s: float
    cdn_bytes: int = 0
    p2p_bytes: int = 0
    ddl_fallback: bool = False
    p2p_success: bool = False
    micro_breakdown: tuple[MicroChunkResult, ...] = ()
    timestamp_s: float = 0.0
    buffer_before_s: float = 0.0
    buffer_after_s: float = 0.0
    sleep_s: float = 0.0
    bitrate_kbps: int | None = None
    qoe: float | None = None

    def __post_init__(self) -> None:
        if self.bytes < 0 or self.cdn_bytes < 0 or self.p2p_bytes < 0:
            raise ValueError("byte counters must be non-negative")
        if self.cdn_bytes + self.p2p_bytes not in (0, self.bytes):
            raise ValueError("cdn_bytes + p2p_bytes must equal total bytes when counters are set")

    @property
    def offload_ratio(self) -> float:
        total = self.cdn_bytes + self.p2p_bytes
        if total <= 0:
            return 0.0
        return self.p2p_bytes / total
