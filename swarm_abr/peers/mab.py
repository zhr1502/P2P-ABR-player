from __future__ import annotations

import math
from dataclasses import dataclass
from typing import Iterable


@dataclass
class PeerEstimate:
    peer_id: int
    mean_mbps: float
    pulls: int = 0
    failures: int = 0

    @property
    def failure_rate(self) -> float:
        if self.pulls <= 0:
            return 0.0
        return self.failures / self.pulls


class UcbPeerSelector:
    def __init__(
        self,
        peer_ids: Iterable[int] = (),
        initial_rate_mbps: float = 1.0,
        exploration: float = 0.8,
        failure_penalty: float = 1.0,
    ) -> None:
        self.initial_rate_mbps = initial_rate_mbps
        self.exploration = exploration
        self.failure_penalty = failure_penalty
        self._peers: dict[int, PeerEstimate] = {}
        self.total_observations = 0
        for peer_id in peer_ids:
            self.add_peer(peer_id)

    def add_peer(self, peer_id: int, initial_rate_mbps: float | None = None) -> None:
        if peer_id not in self._peers:
            self._peers[peer_id] = PeerEstimate(
                peer_id=peer_id,
                mean_mbps=float(self.initial_rate_mbps if initial_rate_mbps is None else initial_rate_mbps),
            )

    def remove_peer(self, peer_id: int) -> None:
        self._peers.pop(peer_id, None)

    def observe(self, peer_id: int, throughput_mbps: float, success: bool = True) -> None:
        self.add_peer(peer_id)
        estimate = self._peers[peer_id]
        estimate.pulls += 1
        estimate.failures += 0 if success else 1
        observed = max(float(throughput_mbps), 0.0)
        estimate.mean_mbps += (observed - estimate.mean_mbps) / estimate.pulls
        self.total_observations += 1

    def select_top_n(self, n: int, candidates: Iterable[int] | None = None) -> list[int]:
        if n <= 0:
            return []
        if candidates is None:
            candidate_ids = list(self._peers)
        else:
            candidate_ids = list(dict.fromkeys(candidates))
            for peer_id in candidate_ids:
                self.add_peer(peer_id)
        scored = [(self.ucb_score(peer_id), peer_id) for peer_id in candidate_ids if peer_id in self._peers]
        scored.sort(key=lambda item: (-item[0], item[1]))
        return [peer_id for _, peer_id in scored[:n]]

    def eta_global(
        self,
        target_bitrate_mbps: float,
        top_n: int,
        beta: float = 1.0,
        penalty: float = 0.0,
        candidates: Iterable[int] | None = None,
        empty_eta: float = 1_000_000.0,
    ) -> float:
        selected = self.select_top_n(top_n, candidates=candidates)
        if not selected:
            return empty_eta
        c_top = sum(self._peers[peer_id].mean_mbps for peer_id in selected)
        if c_top <= 0:
            return empty_eta
        return max(0.0, float(target_bitrate_mbps) / c_top - 1.0) * beta + penalty

    def means(self) -> dict[int, float]:
        return {peer_id: estimate.mean_mbps for peer_id, estimate in self._peers.items()}

    def ucb_score(self, peer_id: int) -> float:
        estimate = self._peers[peer_id]
        if estimate.pulls == 0:
            confidence = self.exploration * math.sqrt(math.log(self.total_observations + 2.0))
        else:
            confidence = self.exploration * math.sqrt(
                math.log(self.total_observations + 2.0) / estimate.pulls
            )
        return estimate.mean_mbps + confidence - self.failure_penalty * estimate.failure_rate

    def estimate(self, peer_id: int) -> PeerEstimate:
        return self._peers[peer_id]
