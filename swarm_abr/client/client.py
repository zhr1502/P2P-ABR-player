from __future__ import annotations

import math
import time
from dataclasses import dataclass
from pathlib import Path

import pandas as pd

from swarm_abr.config import SwarmAbrConfig
from swarm_abr.constants import VIDEO_BITRATES_KBPS
from swarm_abr.metrics import quality_reward, summarize_events
from swarm_abr.model import Decision, ScoreBreakdown, Source, SwarmAbrState
from swarm_abr.net.models import PeerInfo
from swarm_abr.net.micro_fetch import MicroFetchResult, fetch_chunk_via_peers_with_size
from swarm_abr.net.origin import fetch_chunk, fetch_chunk_sizes
from swarm_abr.net.serve import ChunkStore, UploadService
from swarm_abr.peers import UcbPeerSelector
from swarm_abr.policy import CdnOnlyBolaPolicy, SwarmBolaPolicy
from swarm_abr.client.tracker_api import (
    get_chunk_peers,
    heartbeat,
    register_chunk,
    register_client,
)


@dataclass(frozen=True)
class ClientConfig:
    session_id: str
    client_id: str
    token: str
    tracker_url: str
    origin_url: str
    chunks: int = 8
    start_delay_s: float = 0.0
    p2p_enabled: bool = True
    upload_host: str = "127.0.0.1"
    upload_port: int = 0
    chunk_duration_s: float = 4.0
    bitrates_kbps: tuple[int, ...] = tuple(VIDEO_BITRATES_KBPS)
    realtime: bool = False
    stop_upload_on_finish: bool = True


@dataclass(frozen=True)
class ClientRunResult:
    events: pd.DataFrame
    metrics: pd.DataFrame
    summary: dict
    out_dir: Path | None = None


class SwarmClient:
    def __init__(self, client_config: ClientConfig, abr_config: SwarmAbrConfig | None = None) -> None:
        self.client_config = client_config
        base = abr_config or SwarmAbrConfig(p_chunk_s=client_config.chunk_duration_s)
        self.abr_config = SwarmAbrConfig.from_mapping({**base.to_dict(), "p2p_enabled": client_config.p2p_enabled})
        self.policy = SwarmBolaPolicy(self.abr_config) if self.abr_config.p2p_enabled else CdnOnlyBolaPolicy(self.abr_config)
        self.store = ChunkStore(ttl_s=self.abr_config.ttl_s)
        self.upload = UploadService(
            self.store,
            client_id=client_config.client_id,
            token=client_config.token,
            host=client_config.upload_host,
            port=client_config.upload_port,
        )
        self.mab = UcbPeerSelector(
            initial_rate_mbps=self.abr_config.mab_initial_rate_mbps,
            exploration=self.abr_config.mab_exploration,
            failure_penalty=self.abr_config.mab_failure_penalty,
        )
        self.buffer_s = 0.0
        self.chunk_id = 0
        self.last_quality_idx = 0
        self.throughput_history_mbps: list[float] = []
        self.events: list[dict] = []
        self.virtual_time_s = 0.0

    def run(self) -> pd.DataFrame:
        if self.client_config.start_delay_s > 0:
            self._advance_time(self.client_config.start_delay_s)
        self.upload.start()
        register_client(
            self.client_config.tracker_url,
            self.client_config.session_id,
            self.client_config.client_id,
            self.client_config.token,
            self.playhead_s,
            [self.upload.candidate()],
        )
        try:
            while self.chunk_id < self.client_config.chunks:
                heartbeat(
                    self.client_config.tracker_url,
                    self.client_config.session_id,
                    self.client_config.client_id,
                    self.client_config.token,
                    self.playhead_s,
                )
                self._step()
        finally:
            if self.client_config.stop_upload_on_finish:
                self.close()
        return pd.DataFrame(self.events)

    def close(self) -> None:
        self.upload.stop()

    @property
    def playhead_s(self) -> float:
        return max(0.0, self.chunk_id * self.client_config.chunk_duration_s - self.buffer_s)

    def _step(self) -> None:
        chunk_sizes = fetch_chunk_sizes(
            self.client_config.origin_url,
            self.chunk_id,
            len(self.client_config.bitrates_kbps),
        )
        state = SwarmAbrState(
            client_id=_numeric_client_id(self.client_config.client_id),
            chunk_id=self.chunk_id,
            timestamp_s=self.virtual_time_s,
            q_buffer_s=self.buffer_s,
            chunk_sizes_bytes=chunk_sizes,
            eta_global=0.0,
            peer_rates_mbps=self.mab.means(),
            w_incentive=self.abr_config.w_incentive,
            gamma=self.abr_config.gamma,
            p_chunk_s=self.client_config.chunk_duration_s,
            q_max_s=self.abr_config.q_max_s,
            last_quality_idx=self.last_quality_idx,
            throughput_history_mbps=list(self.throughput_history_mbps),
            available_bitrates_kbps=list(self.client_config.bitrates_kbps),
        )
        decision, peers_by_quality = self._select_with_quality_peers(state)
        if decision.should_sleep:
            self._sleep_buffer(decision.sleep_s)
            return
        if decision.source == Source.P2P:
            peers = peers_by_quality.get(decision.quality_idx, [])
            if not peers:
                decision = CdnOnlyBolaPolicy(self.abr_config).select(state)
                if decision.should_sleep:
                    self._sleep_buffer(decision.sleep_s)
                    return
                result = self._download_cdn(decision.quality_idx)
            else:
                result = self._download_p2p(decision.quality_idx, chunk_sizes[decision.quality_idx], peers)
        else:
            result = self._download_cdn(decision.quality_idx)
        self._commit_download(decision.source, decision.quality_idx, result)

    def _download_cdn(self, quality_idx: int) -> tuple[MicroFetchResult, float]:
        start = time.monotonic()
        data = fetch_chunk(self.client_config.origin_url, self.chunk_id, quality_idx)
        elapsed = max(time.monotonic() - start, 1e-6)
        return MicroFetchResult(
            data=data,
            cdn_bytes=len(data),
            p2p_bytes=0,
            ddl_fallbacks=0,
            parts=(),
        ), elapsed

    def _download_p2p(
        self,
        quality_idx: int,
        chunk_size_bytes: int,
        peers: list[PeerInfo],
    ) -> tuple[MicroFetchResult, float]:
        deadline_s = self._deadline()
        start = time.monotonic()
        result = fetch_chunk_via_peers_with_size(
            peers,
            self.client_config.origin_url,
            self.chunk_id,
            quality_idx,
            chunk_size_bytes=chunk_size_bytes,
            micro_chunks=self.abr_config.micro_chunks,
            deadline_s=deadline_s,
        )
        elapsed = max(time.monotonic() - start, 1e-6)
        for part in result.parts:
            if part.peer_id is None:
                continue
            peer_key = _peer_key(part.peer_id)
            throughput = 0.0 if part.source != "P2P" else part.bytes * 8.0 / 1_000_000.0 / elapsed
            self.mab.observe(peer_key, throughput, success=part.source == "P2P")
        return result, elapsed

    def _commit_download(self, source: Source, quality_idx: int, download: tuple[MicroFetchResult, float]) -> None:
        result, download_s = download
        buffer_before = self.buffer_s
        rebuffer_s = max(download_s - buffer_before, 0.0)
        uncapped_buffer_after = max(buffer_before - download_s, 0.0) + self.client_config.chunk_duration_s
        sleep_s = max(uncapped_buffer_after - self.abr_config.q_max_s, 0.0)
        buffer_after = min(uncapped_buffer_after, self.abr_config.q_max_s)
        previous_bitrate = self.client_config.bitrates_kbps[self.last_quality_idx]
        bitrate = self.client_config.bitrates_kbps[quality_idx]
        qoe = quality_reward(
            bitrate,
            previous_bitrate,
            rebuffer_s,
            gamma=self.abr_config.gamma,
            smooth_penalty=self.abr_config.smooth_penalty,
        )
        self.store.put(self.chunk_id, quality_idx, result.data)
        register_chunk(
            self.client_config.tracker_url,
            self.client_config.session_id,
            self.client_config.client_id,
            self.client_config.token,
            self.chunk_id,
            quality_idx,
        )
        throughput = len(result.data) * 8.0 / 1_000_000.0 / max(download_s, 1e-9)
        self.throughput_history_mbps.append(throughput)
        self.events.append(
            {
                "client_id": _numeric_client_id(self.client_config.client_id),
                "client_label": self.client_config.client_id,
                "timestamp_s": self.virtual_time_s + download_s,
                "chunk_id": self.chunk_id,
                "source": source.value,
                "quality_idx": quality_idx,
                "bitrate_kbps": bitrate,
                "chunk_size_bytes": len(result.data),
                "cdn_bytes": result.cdn_bytes,
                "p2p_bytes": result.p2p_bytes,
                "download_duration_s": download_s,
                "measured_throughput_mbps": throughput,
                "buffer_before_s": buffer_before,
                "buffer_after_s": buffer_after,
                "sleep_s": sleep_s,
                "rebuffer_s": rebuffer_s,
                "ddl_fallback": result.ddl_fallbacks > 0,
                "p2p_success": result.p2p_bytes == len(result.data) and result.cdn_bytes == 0,
                "qoe": qoe,
            }
        )
        self.buffer_s = buffer_after
        self.last_quality_idx = quality_idx
        self.chunk_id += 1
        self._advance_time(download_s + sleep_s)

    def _chunk_peers(self, chunk_id: int, quality_idx: int) -> list[PeerInfo]:
        peers = get_chunk_peers(
            self.client_config.tracker_url,
            self.client_config.session_id,
            self.client_config.client_id,
            self.client_config.token,
            chunk_id,
            quality_idx,
            limit=self.abr_config.swarm_size,
        )
        return peers

    def _select_with_quality_peers(self, state: SwarmAbrState) -> tuple[Decision, dict[int, list[PeerInfo]]]:
        base_scores = self.policy.compute_scores(state)
        peers_by_quality: dict[int, list[PeerInfo]] = {}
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

            if self.abr_config.p2p_enabled:
                peers = self._chunk_peers(state.chunk_id, score.quality_idx)
                peers_by_quality[score.quality_idx] = peers
                if peers and score.rho_p2p is not None:
                    candidate_ids = [_peer_key(peer.client_id) for peer in peers]
                    target_mbps = state.bitrate_mbps(score.quality_idx)
                    q_buffer_chunks = state.q_buffer_s / state.p_chunk_s
                    eta = self.mab.eta_global(
                        target_bitrate_mbps=target_mbps,
                        top_n=self.abr_config.micro_chunks,
                        beta=self.abr_config.beta,
                        penalty=self.abr_config.eta_penalty,
                        candidates=candidate_ids,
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
                    sleep_s=self.abr_config.sleep_interval_s,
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

    def _deadline(self) -> float:
        return self.abr_config.base_deadline_s * (1.0 + math.log1p(max(self.buffer_s, 0.0)))

    def _sleep_buffer(self, requested_s: float) -> None:
        sleep_s = min(max(requested_s, 0.0), self.buffer_s)
        self.buffer_s = max(0.0, self.buffer_s - sleep_s)
        self._advance_time(max(sleep_s, self.abr_config.sleep_interval_s))

    def _advance_time(self, elapsed_s: float) -> None:
        if self.client_config.realtime and elapsed_s > 0:
            time.sleep(elapsed_s)
        self.virtual_time_s += max(elapsed_s, 0.0)


def _numeric_client_id(client_id: str) -> int:
    digits = "".join(ch for ch in client_id if ch.isdigit())
    if digits:
        return int(digits)
    return sum(ord(ch) for ch in client_id) % 1_000_000


def _peer_key(peer_id: str) -> int:
    return _numeric_client_id(peer_id)
