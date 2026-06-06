from __future__ import annotations

import math
from dataclasses import dataclass

import numpy as np

from swarm_abr.config import SwarmAbrConfig
from swarm_abr.model import Decision, ScoreBreakdown, Source, SwarmAbrState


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


def argmax_quality(scores: list[ScoreBreakdown], source: Source) -> int:
    if source == Source.CDN:
        values = [score.rho_cdn if score.rho_cdn is not None else -float("inf") for score in scores]
    elif source == Source.P2P:
        values = [score.rho_p2p if score.rho_p2p is not None else -float("inf") for score in scores]
    else:
        raise ValueError("SLEEP has no source-specific quality scores")
    return int(np.argmax(values))
