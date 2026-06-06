from __future__ import annotations

import heapq
import math
import random
from dataclasses import dataclass, field

import pandas as pd

from swarm_abr.config import SwarmAbrConfig
from swarm_abr.metrics import quality_reward, summarize_events
from swarm_abr.model import ChunkResult, Decision, MicroChunkResult, ScoreBreakdown, Source, SwarmAbrState
from swarm_abr.peers import UcbPeerSelector
from swarm_abr.policy import CdnOnlyBolaPolicy, SwarmBolaPolicy
from swarm_abr.sim.workloads import SwarmWorkload


@dataclass
class ClientRuntime:
    client_id: int
    start_time_s: float
    next_action_time_s: float
    buffer_s: float = 0.0
    chunk_id: int = 0
    last_quality_idx: int = 0
    throughput_history_mbps: list[float] = field(default_factory=list)
    total_rebuffer_s: float = 0.0
    finished: bool = False
    mab: UcbPeerSelector | None = None


@dataclass(frozen=True)
class CacheEntry:
    client_id: int
    chunk_id: int
    quality_idx: int
    expires_at_s: float


@dataclass(frozen=True)
class SwarmSimulationResult:
    events: pd.DataFrame
    client_metrics: pd.DataFrame
    summary: dict


class SwarmSimulator:
    def __init__(
        self,
        workload: SwarmWorkload,
        config: SwarmAbrConfig | None = None,
        p2p_enabled: bool | None = None,
    ) -> None:
        self.workload = workload
        base_config = config or SwarmAbrConfig(p_chunk_s=workload.chunk_duration_s)
        if p2p_enabled is not None:
            base_config = SwarmAbrConfig.from_mapping({**base_config.to_dict(), "p2p_enabled": p2p_enabled})
        self.config = base_config
        self.rng = random.Random(workload.seed)
        self.clients = [
            ClientRuntime(
                client_id=idx,
                start_time_s=start,
                next_action_time_s=start,
                mab=UcbPeerSelector(
                    initial_rate_mbps=self.config.mab_initial_rate_mbps,
                    exploration=self.config.mab_exploration,
                    failure_penalty=self.config.mab_failure_penalty,
                ),
            )
            for idx, start in enumerate(workload.start_times_s)
        ]
        self.policy = SwarmBolaPolicy(self.config) if self.config.p2p_enabled else CdnOnlyBolaPolicy(self.config)
        self.cache: list[CacheEntry] = []
        self.results: list[ChunkResult] = []
        self._seq = 0

    def run(self) -> SwarmSimulationResult:
        queue: list[tuple[float, int, int]] = []
        for client in self.clients:
            heapq.heappush(queue, (client.start_time_s, self._next_seq(), client.client_id))

        while queue:
            timestamp_s, _, client_id = heapq.heappop(queue)
            client = self.clients[client_id]
            if client.finished:
                continue
            self._expire_cache(timestamp_s)
            next_time = self._handle_action(client, timestamp_s)
            if next_time is not None:
                heapq.heappush(queue, (next_time, self._next_seq(), client_id))

        events = self._events_frame()
        metrics, summary = summarize_events(events)
        return SwarmSimulationResult(events=events, client_metrics=metrics, summary=summary)

    def _next_seq(self) -> int:
        self._seq += 1
        return self._seq

    def _handle_action(self, client: ClientRuntime, timestamp_s: float) -> float | None:
        if client.chunk_id >= self.workload.num_chunks:
            client.finished = True
            return None

        chunk_sizes = self.workload.chunk_sizes_bytes(client.chunk_id)
        state = SwarmAbrState(
            client_id=client.client_id,
            chunk_id=client.chunk_id,
            timestamp_s=timestamp_s,
            q_buffer_s=client.buffer_s,
            chunk_sizes_bytes=chunk_sizes,
            eta_global=0.0,
            peer_rates_mbps=self._mab(client).means(),
            w_incentive=self.config.w_incentive,
            gamma=self.config.gamma,
            p_chunk_s=self.workload.chunk_duration_s,
            q_max_s=self.config.q_max_s,
            last_quality_idx=client.last_quality_idx,
            throughput_history_mbps=list(client.throughput_history_mbps),
            available_bitrates_kbps=self.workload.bitrates_kbps,
        )
        decision, peers_by_quality = self._select_with_quality_peers(client, state, timestamp_s)
        if decision.should_sleep:
            sleep_s = min(max(decision.sleep_s, 0.0), client.buffer_s)
            client.buffer_s = max(0.0, client.buffer_s - sleep_s)
            return timestamp_s + max(sleep_s, self.config.sleep_interval_s)

        if decision.source == Source.P2P:
            eligible = peers_by_quality.get(decision.quality_idx, [])
            if eligible:
                result = self._download_p2p(client, decision.quality_idx, timestamp_s, eligible)
            else:
                fallback_decision = CdnOnlyBolaPolicy(self.config).select(state)
                if fallback_decision.should_sleep:
                    sleep_s = min(max(fallback_decision.sleep_s, 0.0), client.buffer_s)
                    client.buffer_s = max(0.0, client.buffer_s - sleep_s)
                    return timestamp_s + max(sleep_s, self.config.sleep_interval_s)
                result = self._download_cdn(client, fallback_decision.quality_idx, timestamp_s, decision_source=Source.CDN)
        else:
            result = self._download_cdn(client, decision.quality_idx, timestamp_s, decision_source=Source.CDN)

        self._commit_result(client, result)
        if client.chunk_id >= self.workload.num_chunks:
            client.finished = True
            return None
        return timestamp_s + result.download_s + result.sleep_s

    def _download_cdn(
        self,
        client: ClientRuntime,
        quality_idx: int,
        timestamp_s: float,
        decision_source: Source,
    ) -> ChunkResult:
        size = self.workload.chunk_sizes_bytes(client.chunk_id)[quality_idx]
        cdn_mbps = self._cdn_fair_share_mbps(timestamp_s)
        download_s = size * 8.0 / 1_000_000.0 / cdn_mbps
        return self._make_result(
            client=client,
            quality_idx=quality_idx,
            timestamp_s=timestamp_s,
            source=decision_source,
            bytes_total=size,
            cdn_bytes=size,
            p2p_bytes=0,
            download_s=download_s,
            ddl_fallback=False,
            p2p_success=False,
            micro_breakdown=(),
        )

    def _download_p2p(
        self,
        client: ClientRuntime,
        quality_idx: int,
        timestamp_s: float,
        eligible: list[int],
    ) -> ChunkResult:
        size = self.workload.chunk_sizes_bytes(client.chunk_id)[quality_idx]
        mab = self._mab(client)
        selected = mab.select_top_n(self.config.micro_chunks, candidates=eligible)
        micro_sizes = _split_bytes(size, self.config.micro_chunks)
        deadline_s = self._deadline(client.buffer_s)
        cdn_mbps = self._cdn_fair_share_mbps(timestamp_s)
        p2p_bytes = 0
        cdn_bytes = 0
        ddl_fallback = False
        durations = []
        breakdown: list[MicroChunkResult] = []

        for micro_idx, micro_size in enumerate(micro_sizes):
            if micro_idx >= len(selected):
                duration = micro_size * 8.0 / 1_000_000.0 / cdn_mbps
                cdn_bytes += micro_size
                durations.append(duration)
                breakdown.append(
                    MicroChunkResult(
                        micro_idx=micro_idx,
                        source=Source.CDN,
                        bytes=micro_size,
                        download_s=duration,
                        success=True,
                    )
                )
                continue

            peer_id = selected[micro_idx]
            profile = self.workload.peer_profile(peer_id)
            upload_mbps = profile.sample_upload_mbps(self.rng)
            latency_s = profile.sample_latency_s(self.rng)
            p2p_duration = latency_s + micro_size * 8.0 / 1_000_000.0 / upload_mbps
            lost = profile.sample_lost(self.rng)
            if lost or p2p_duration > deadline_s:
                fallback_download_s = micro_size * 8.0 / 1_000_000.0 / cdn_mbps
                duration = deadline_s + fallback_download_s
                cdn_bytes += micro_size
                ddl_fallback = True
                observed = micro_size * 8.0 / 1_000_000.0 / max(deadline_s, 1e-9)
                mab.observe(peer_id, observed * 0.25, success=False)
                breakdown.append(
                    MicroChunkResult(
                        micro_idx=micro_idx,
                        source=Source.CDN,
                        bytes=micro_size,
                        download_s=duration,
                        peer_id=peer_id,
                        deadline_s=deadline_s,
                        success=False,
                        ddl_fallback=True,
                    )
                )
            else:
                duration = p2p_duration
                p2p_bytes += micro_size
                observed = micro_size * 8.0 / 1_000_000.0 / max(p2p_duration, 1e-9)
                mab.observe(peer_id, observed, success=True)
                breakdown.append(
                    MicroChunkResult(
                        micro_idx=micro_idx,
                        source=Source.P2P,
                        bytes=micro_size,
                        download_s=duration,
                        peer_id=peer_id,
                        deadline_s=deadline_s,
                        success=True,
                    )
                )
            durations.append(duration)

        download_s = max(durations) if durations else 0.0
        return self._make_result(
            client=client,
            quality_idx=quality_idx,
            timestamp_s=timestamp_s,
            source=Source.P2P,
            bytes_total=size,
            cdn_bytes=cdn_bytes,
            p2p_bytes=p2p_bytes,
            download_s=download_s,
            ddl_fallback=ddl_fallback,
            p2p_success=p2p_bytes == size and not ddl_fallback,
            micro_breakdown=tuple(breakdown),
        )

    def _make_result(
        self,
        client: ClientRuntime,
        quality_idx: int,
        timestamp_s: float,
        source: Source,
        bytes_total: int,
        cdn_bytes: int,
        p2p_bytes: int,
        download_s: float,
        ddl_fallback: bool,
        p2p_success: bool,
        micro_breakdown: tuple[MicroChunkResult, ...],
    ) -> ChunkResult:
        buffer_before = client.buffer_s
        rebuffer_s = max(download_s - buffer_before, 0.0)
        uncapped_buffer_after = max(buffer_before - download_s, 0.0) + self.workload.chunk_duration_s
        sleep_s = max(uncapped_buffer_after - self.config.q_max_s, 0.0)
        buffer_after = min(uncapped_buffer_after, self.config.q_max_s)
        previous_bitrate = self.workload.bitrates_kbps[client.last_quality_idx]
        bitrate = self.workload.bitrates_kbps[quality_idx]
        qoe = quality_reward(
            bitrate,
            previous_bitrate,
            rebuffer_s,
            gamma=self.config.gamma,
            smooth_penalty=self.config.smooth_penalty,
        )
        return ChunkResult(
            client_id=client.client_id,
            chunk_id=client.chunk_id,
            source=source,
            quality_idx=quality_idx,
            bytes=bytes_total,
            download_s=download_s,
            rebuffer_s=rebuffer_s,
            cdn_bytes=cdn_bytes,
            p2p_bytes=p2p_bytes,
            ddl_fallback=ddl_fallback,
            p2p_success=p2p_success,
            micro_breakdown=micro_breakdown,
            timestamp_s=timestamp_s + download_s,
            buffer_before_s=buffer_before,
            buffer_after_s=buffer_after,
            sleep_s=sleep_s,
            bitrate_kbps=bitrate,
            qoe=qoe,
        )

    def _commit_result(self, client: ClientRuntime, result: ChunkResult) -> None:
        client.buffer_s = result.buffer_after_s
        client.total_rebuffer_s += result.rebuffer_s
        throughput_mbps = result.bytes * 8.0 / 1_000_000.0 / max(result.download_s, 1e-9)
        client.throughput_history_mbps.append(throughput_mbps)
        client.last_quality_idx = result.quality_idx
        self.results.append(result)
        self.cache.append(
            CacheEntry(
                client_id=client.client_id,
                chunk_id=client.chunk_id,
                quality_idx=result.quality_idx,
                expires_at_s=result.timestamp_s + self.config.ttl_s,
            )
        )
        client.chunk_id += 1

    def _eligible_peers(
        self,
        client: ClientRuntime,
        chunk_id: int,
        quality_idx: int,
        timestamp_s: float,
    ) -> list[int]:
        self._expire_cache(timestamp_s)
        peers = []
        for entry in self.cache:
            if entry.client_id == client.client_id:
                continue
            if entry.chunk_id != chunk_id or entry.quality_idx != quality_idx:
                continue
            peers.append(entry.client_id)
        peers = sorted(set(peers), key=lambda peer_id: abs(self.clients[peer_id].chunk_id - client.chunk_id))
        return peers[: self.config.swarm_size]

    def _expire_cache(self, timestamp_s: float) -> None:
        self.cache = [entry for entry in self.cache if entry.expires_at_s > timestamp_s]

    def _cdn_fair_share_mbps(self, timestamp_s: float) -> float:
        active = sum(
            1
            for client in self.clients
            if client.start_time_s <= timestamp_s and not client.finished and client.chunk_id < self.workload.num_chunks
        )
        active = max(active, 1)
        return max(self.workload.cdn_capacity_at(timestamp_s) / active, 1e-6)

    def _deadline(self, buffer_s: float) -> float:
        return self.config.base_deadline_s * (1.0 + math.log1p(max(buffer_s, 0.0)))

    def _select_with_quality_peers(
        self,
        client: ClientRuntime,
        state: SwarmAbrState,
        timestamp_s: float,
    ) -> tuple[Decision, dict[int, list[int]]]:
        base_scores = self.policy.compute_scores(state)
        mab = self._mab(client)
        peers_by_quality: dict[int, list[int]] = {}
        score_rows: list[ScoreBreakdown] = []
        best_score = -float("inf")
        best_quality = 0
        best_source = Source.CDN

        for score in base_scores:
            rho_cdn = score.rho_cdn
            rho_p2p = None
            if rho_cdn is not None and rho_cdn > best_score:
                best_score = rho_cdn
                best_quality = score.quality_idx
                best_source = Source.CDN

            if self.config.p2p_enabled:
                peers = self._eligible_peers(client, state.chunk_id, score.quality_idx, timestamp_s)
                peers_by_quality[score.quality_idx] = peers
                for peer_id in peers:
                    mab.add_peer(peer_id)
                if peers and score.rho_p2p is not None:
                    target_mbps = state.bitrate_mbps(score.quality_idx)
                    q_buffer_chunks = state.q_buffer_s / state.p_chunk_s
                    eta = mab.eta_global(
                        target_bitrate_mbps=target_mbps,
                        top_n=self.config.micro_chunks,
                        beta=self.config.beta,
                        penalty=self.config.eta_penalty,
                        candidates=peers,
                    )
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
                    sleep_s=self.config.sleep_interval_s,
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

    def _mab(self, client: ClientRuntime) -> UcbPeerSelector:
        if client.mab is None:
            raise RuntimeError("client MAB was not initialized")
        return client.mab

    def _events_frame(self) -> pd.DataFrame:
        rows = []
        for result in self.results:
            rows.append(
                {
                    "client_id": result.client_id,
                    "timestamp_s": result.timestamp_s,
                    "chunk_id": result.chunk_id,
                    "source": result.source.value,
                    "quality_idx": result.quality_idx,
                    "bitrate_kbps": result.bitrate_kbps,
                    "chunk_size_bytes": result.bytes,
                    "cdn_bytes": result.cdn_bytes,
                    "p2p_bytes": result.p2p_bytes,
                    "download_duration_s": result.download_s,
                    "measured_throughput_mbps": result.bytes * 8.0 / 1_000_000.0 / max(result.download_s, 1e-9),
                    "buffer_before_s": result.buffer_before_s,
                    "buffer_after_s": result.buffer_after_s,
                    "sleep_s": result.sleep_s,
                    "rebuffer_s": result.rebuffer_s,
                    "ddl_fallback": result.ddl_fallback,
                    "p2p_success": result.p2p_success,
                    "qoe": result.qoe,
                }
            )
        return pd.DataFrame(rows)


def _split_bytes(size: int, parts: int) -> list[int]:
    base = size // parts
    remainder = size % parts
    return [base + (1 if idx < remainder else 0) for idx in range(parts)]
