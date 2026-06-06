from __future__ import annotations

import math
from dataclasses import dataclass
from typing import Callable, TypeVar

from swarm_abr.config import SwarmAbrConfig
from swarm_abr.model import Decision, ScoreBreakdown, Source, SwarmAbrState

PeerT = TypeVar("PeerT")


@dataclass
class SwarmBolaPolicy:
    """Swarm-BOLA scheduler from TASK.md section 4.

    The policy computes BOLA scores from size-relative utilities and chunk-unit
    buffer occupancy. Chunk sizes are converted to bits; buffer and playback
    duration are seconds.
    """

    config: SwarmAbrConfig = SwarmAbrConfig()
    name: str = "swarm_bola"

    def select(self, state: SwarmAbrState) -> Decision:
        scores = self.compute_scores(state)
        best_score = -float("inf")
        best_quality = 0
        best_source = Source.CDN

        for score in scores:
            if score.rho_cdn is not None and score.rho_cdn > best_score:
                best_score = score.rho_cdn
                best_quality = score.quality_idx
                best_source = Source.CDN
            if score.rho_p2p is not None and score.rho_p2p > best_score:
                best_score = score.rho_p2p
                best_quality = score.quality_idx
                best_source = Source.P2P

        if best_score == -float("inf"):
            return Decision(
                quality_idx=best_quality,
                source=Source.SLEEP,
                sleep_s=self.config.sleep_interval_s,
                score=best_score,
                scores=tuple(scores),
            )
        return Decision(
            quality_idx=best_quality,
            source=best_source,
            score=best_score,
            scores=tuple(scores),
        )

    def compute_scores(self, state: SwarmAbrState) -> list[ScoreBreakdown]:
        sizes_bits = state.chunk_sizes_bits
        utilities = self.utilities(sizes_bits)
        q_buffer_chunks = state.q_buffer_s / state.p_chunk_s
        q_max_chunks = state.q_max_s / state.p_chunk_s
        v = (q_max_chunks - 1.0) / max(max(utilities) + state.gamma, 1e-9)
        rows = []
        for idx, size_bits in enumerate(sizes_bits):
            utility = v * (utilities[idx] + state.gamma)
            rho_cdn = None
            rho_p2p = None
            if self.config.cdn_enabled:
                rho_cdn = (utility - q_buffer_chunks) / size_bits
            if self.config.p2p_enabled:
                rho_p2p = (utility + state.w_incentive - q_buffer_chunks) / (
                    size_bits * (1.0 + max(state.eta_global, 0.0))
                )
            rows.append(
                ScoreBreakdown(
                    quality_idx=idx,
                    chunk_size_bits=size_bits,
                    utility=utility,
                    rho_cdn=rho_cdn,
                    rho_p2p=rho_p2p,
                )
            )
        return rows

    @staticmethod
    def utilities(sizes_bits: list[float]) -> list[float]:
        if not sizes_bits:
            raise ValueError("sizes_bits must not be empty")
        s1 = max(float(sizes_bits[0]), 1e-9)
        return [math.log(max(float(size), 1e-9) / s1) for size in sizes_bits]

    def select_quality_idx(self, state: SwarmAbrState) -> int:
        return self.select(state).quality_idx


class CdnOnlyBolaPolicy(SwarmBolaPolicy):
    def __init__(self, config: SwarmAbrConfig | None = None) -> None:
        base = config or SwarmAbrConfig()
        cdn_config = SwarmAbrConfig.from_mapping({**base.to_dict(), "p2p_enabled": False, "cdn_enabled": True})
        super().__init__(config=cdn_config, name="cdn_only_bola")


def select_with_quality_peers(
    policy: SwarmBolaPolicy,
    state: SwarmAbrState,
    p2p_enabled: bool,
    sleep_interval_s: float,
    peers_for_quality: Callable[[int], list[PeerT]],
    eta_for_quality: Callable[[int, list[PeerT]], float],
) -> tuple[Decision, dict[int, list[PeerT]]]:
    base_scores = policy.compute_scores(state)
    peers_by_quality: dict[int, list[PeerT]] = {}
    score_rows: list[ScoreBreakdown] = []
    best_score = -float("inf")
    best_quality = 0
    best_source = Source.CDN
    q_buffer_chunks = state.q_buffer_s / state.p_chunk_s

    for score in base_scores:
        rho_cdn = score.rho_cdn
        rho_p2p = None
        if rho_cdn is not None and rho_cdn > best_score:
            best_score = rho_cdn
            best_quality = score.quality_idx
            best_source = Source.CDN

        if p2p_enabled:
            peers = peers_for_quality(score.quality_idx)
            peers_by_quality[score.quality_idx] = peers
            if peers and score.rho_p2p is not None:
                eta = eta_for_quality(score.quality_idx, peers)
                rho_p2p = (score.utility + state.w_incentive - q_buffer_chunks) / (
                    score.chunk_size_bits * (1.0 + max(eta, 0.0))
                )
                if rho_p2p > best_score:
                    best_score = rho_p2p
                    best_quality = score.quality_idx
                    best_source = Source.P2P

        score_rows.append(
            ScoreBreakdown(
                quality_idx=score.quality_idx,
                chunk_size_bits=score.chunk_size_bits,
                utility=score.utility,
                rho_cdn=rho_cdn,
                rho_p2p=rho_p2p,
            )
        )

    if best_score == -float("inf"):
        return (
            Decision(
                quality_idx=best_quality,
                source=Source.SLEEP,
                sleep_s=sleep_interval_s,
                score=best_score,
                scores=tuple(score_rows),
            ),
            peers_by_quality,
        )
    return (
        Decision(
            quality_idx=best_quality,
            source=best_source,
            score=best_score,
            scores=tuple(score_rows),
        ),
        peers_by_quality,
    )
