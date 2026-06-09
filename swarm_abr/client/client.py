from __future__ import annotations

import math
import json
import threading
import time
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path

import pandas as pd

from swarm_abr.config import SwarmAbrConfig
from swarm_abr.constants import VIDEO_BITRATES_KBPS
from swarm_abr.metrics import quality_reward
from swarm_abr.model import Decision, Source, SwarmAbrState
from swarm_abr.net.models import Candidate, PeerInfo
from swarm_abr.net.candidates import upload_candidate_for_url
from swarm_abr.net.micro_fetch import MicroFetchResult, fetch_chunk_via_peers_with_size
from swarm_abr.net.origin import OriginManifest, fetch_chunk, fetch_origin_manifest
from swarm_abr.net.pool import PeerConnectionPool
from swarm_abr.net.runtime_logging import configure_event_logger, log_event
from swarm_abr.net.serve import ChunkStore, UploadService
from swarm_abr.net.transport import TcpDirectTransport, create_transport
from swarm_abr.peers import CdnBandwidthEstimator, UcbPeerSelector
from swarm_abr.policy import CdnOnlyBolaPolicy, SwarmBolaPolicy, select_with_quality_peers
from swarm_abr.client.tracker_api import (
    get_swarm,
    get_tracker_config,
    heartbeat,
    register_client,
    TrackerApiError,
)


@dataclass(frozen=True)
class ClientConfig:
    session_id: str
    client_id: str
    token: str
    tracker_url: str
    origin_url: str
    chunks: int | None = 8
    start_delay_s: float = 0.0
    p2p_enabled: bool = True
    upload_host: str = "127.0.0.1"
    upload_port: int = 0
    chunk_duration_s: float = 4.0
    bitrates_kbps: tuple[int, ...] = ()
    realtime: bool = False
    stop_upload_on_finish: bool = True
    log_level: str = "info"


@dataclass(frozen=True)
class ClientRunResult:
    events: pd.DataFrame
    metrics: pd.DataFrame
    summary: dict
    out_dir: Path | None = None


class SwarmClient:
    def __init__(
        self,
        client_config: ClientConfig,
        abr_config: SwarmAbrConfig | None = None,
        chunk_sink: Callable[[int, int, bytes], None] | None = None,
    ) -> None:
        self.client_config = client_config
        base = abr_config or SwarmAbrConfig(p_chunk_s=client_config.chunk_duration_s)
        self.abr_config = SwarmAbrConfig.from_mapping({**base.to_dict(), "p2p_enabled": client_config.p2p_enabled})
        self.policy = SwarmBolaPolicy(self.abr_config) if self.abr_config.p2p_enabled else CdnOnlyBolaPolicy(self.abr_config)
        transport = create_transport(self.abr_config)
        self.pool = (
            PeerConnectionPool(transport=transport if isinstance(transport, TcpDirectTransport) else None)
            if self.abr_config.p2p_enabled
            else None
        )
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
        self.cdn_estimator = CdnBandwidthEstimator(
            window=self.abr_config.cdn_estimator_window,
            initial_mbps=self.abr_config.mab_initial_rate_mbps,
        )
        self.chunks_since_cdn_sample = 0
        self.cdn_probe_pending = False
        self.buffer_s = 0.0
        self.chunk_id = 0
        self.last_quality_idx = 0
        self.throughput_history_mbps: list[float] = []
        self.events: list[dict] = []
        self.virtual_time_s = 0.0
        self.origin_manifest: OriginManifest | None = None
        self.target_chunks = client_config.chunks
        self.client_timeout_s = self.abr_config.ttl_s
        self.advertised_candidate: Candidate | None = None
        self._heartbeat_stop = threading.Event()
        self._heartbeat_thread: threading.Thread | None = None
        self.bitrates_kbps = tuple(client_config.bitrates_kbps or VIDEO_BITRATES_KBPS)
        self.chunk_duration_s = client_config.chunk_duration_s
        self._chunk_sink = chunk_sink
        self.logger = configure_event_logger(f"swarm_abr.client.{client_config.client_id}", level=client_config.log_level)
        log_event(
            self.logger,
            "client_init",
            client_id=client_config.client_id,
            session_id=client_config.session_id,
            chunks=client_config.chunks if client_config.chunks is not None else "manifest",
            p2p_enabled=self.abr_config.p2p_enabled,
            upload_host=client_config.upload_host,
            upload_port=client_config.upload_port,
            realtime=client_config.realtime,
            start_delay_s=client_config.start_delay_s,
            w_incentive=self.abr_config.w_incentive,
            base_deadline_s=self.abr_config.base_deadline_s,
            micro_chunks=self.abr_config.micro_chunks,
            pool_size=self.abr_config.pool_size,
            cdn_estimator_window=self.abr_config.cdn_estimator_window,
            cdn_probe_interval_chunks=self.abr_config.cdn_probe_interval_chunks,
            q_max_s=self.abr_config.q_max_s,
        )

    def run(self) -> pd.DataFrame:
        if self.client_config.start_delay_s > 0:
            log_event(
                self.logger,
                "client_start_delay",
                client_id=self.client_config.client_id,
                delay_s=self.client_config.start_delay_s,
                realtime=self.client_config.realtime,
            )
            self._advance_time(self.client_config.start_delay_s)
        self._load_tracker_config()
        self._load_origin_manifest()
        try:
            self.upload.start()
            self.advertised_candidate = upload_candidate_for_url(
                self.client_config.tracker_url,
                self.upload.port,
                bind_host=self.upload.host,
            )
            log_event(
                self.logger,
                "client_upload_start",
                client_id=self.client_config.client_id,
                upload_bind_host=self.upload.host,
                upload_advertise_host=self.advertised_candidate.ip,
                upload_port=self.upload.port,
                ttl_s=self.store.ttl_s,
            )
            self._register_with_tracker(reason="initial")
            self._start_heartbeat_loop()
            while self.chunk_id < self._target_chunks():
                self._send_heartbeat()
                self._refresh_pool()
                self._step()
        finally:
            if self.client_config.stop_upload_on_finish:
                self.close()
        return pd.DataFrame(self.events)

    def close(self) -> None:
        self._stop_heartbeat_loop()
        if self.pool is not None:
            self.pool.close_all()
        self.upload.stop()
        log_event(self.logger, "client_upload_stop", client_id=self.client_config.client_id)

    @property
    def playhead_s(self) -> float:
        return max(0.0, self.chunk_id * self.chunk_duration_s - self.buffer_s)

    def _step(self) -> None:
        chunk_sizes = self._chunk_sizes(self.chunk_id)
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
            p_chunk_s=self.chunk_duration_s,
            q_max_s=self.abr_config.q_max_s,
            last_quality_idx=self.last_quality_idx,
            throughput_history_mbps=list(self.throughput_history_mbps),
            available_bitrates_kbps=list(self.bitrates_kbps),
        )
        decision, peers_by_quality = self._select_with_quality_peers(state)
        peer_count = len(peers_by_quality.get(decision.quality_idx, []))
        log_event(
            self.logger,
            "client_decision",
            client_id=self.client_config.client_id,
            chunk_id=self.chunk_id,
            source=decision.source.value,
            quality_idx=decision.quality_idx,
            bitrate_kbps=self.bitrates_kbps[decision.quality_idx],
            score=decision.score,
            buffer_s=self.buffer_s,
            peers=peer_count,
            sleep_s=decision.sleep_s,
            cdn_bandwidth_mbps=self.cdn_estimator.estimate_mbps(),
            cdn_probe_pending=self.cdn_probe_pending,
        )
        if decision.should_sleep:
            self._sleep_buffer(decision.sleep_s)
            return
        if decision.source == Source.P2P:
            peers = peers_by_quality.get(decision.quality_idx, [])
            if not peers:
                log_event(
                    self.logger,
                    "client_p2p_no_peers_fallback",
                    level="warning",
                    client_id=self.client_config.client_id,
                    chunk_id=self.chunk_id,
                    quality_idx=decision.quality_idx,
                )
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
        log_event(
            self.logger,
            "client_download_start",
            level="debug",
            client_id=self.client_config.client_id,
            chunk_id=self.chunk_id,
            quality_idx=quality_idx,
            source=Source.CDN.value,
        )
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
        log_event(
            self.logger,
            "client_download_start",
            level="debug",
            client_id=self.client_config.client_id,
            chunk_id=self.chunk_id,
            quality_idx=quality_idx,
            source=Source.P2P.value,
            peers=len(peers),
            deadline_s=deadline_s,
            chunk_size_bytes=chunk_size_bytes,
        )
        start = time.monotonic()
        probe_micro_idx = self._cdn_probe_micro_idx()
        result = fetch_chunk_via_peers_with_size(
            peers,
            self.client_config.origin_url,
            self.chunk_id,
            quality_idx,
            chunk_size_bytes=chunk_size_bytes,
            micro_chunks=self.abr_config.micro_chunks,
            deadline_s=deadline_s,
            pool=self.pool,
            cdn_probe_micro_idx=probe_micro_idx,
        )
        elapsed = max(time.monotonic() - start, 1e-6)
        if probe_micro_idx is not None:
            log_event(
                self.logger,
                "client_cdn_probe",
                level="debug",
                client_id=self.client_config.client_id,
                chunk_id=self.chunk_id,
                quality_idx=quality_idx,
                micro_idx=probe_micro_idx,
                cdn_bytes=sum(part.bytes for part in result.parts if part.probe),
            )
        if result.ddl_fallbacks:
            fallback_peer_ids = ",".join(
                part.peer_id or "none"
                for part in result.parts
                if part.ddl_fallback
            )
            log_event(
                self.logger,
                "client_ddl_miss",
                level="warning",
                client_id=self.client_config.client_id,
                chunk_id=self.chunk_id,
                quality_idx=quality_idx,
                fallback_parts=result.ddl_fallbacks,
                cdn_bytes=result.cdn_bytes,
                p2p_bytes=result.p2p_bytes,
                deadline_s=deadline_s,
                elapsed_s=elapsed,
                peers=fallback_peer_ids,
            )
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
        uncapped_buffer_after = max(buffer_before - download_s, 0.0) + self.chunk_duration_s
        sleep_s = max(uncapped_buffer_after - self.abr_config.q_max_s, 0.0)
        buffer_after = min(uncapped_buffer_after, self.abr_config.q_max_s)
        previous_bitrate = self.bitrates_kbps[self.last_quality_idx]
        bitrate = self.bitrates_kbps[quality_idx]
        cdn_samples = self._observe_cdn_samples(source, result, download_s)
        qoe = quality_reward(
            bitrate,
            previous_bitrate,
            rebuffer_s,
            gamma=self.abr_config.gamma,
            smooth_penalty=self.abr_config.smooth_penalty,
        )
        self.store.put(self.chunk_id, quality_idx, result.data)
        if self._chunk_sink is not None:
            self._chunk_sink(self.chunk_id, quality_idx, result.data)
        throughput = len(result.data) * 8.0 / 1_000_000.0 / max(download_s, 1e-9)
        source_breakdown = _source_breakdown(result)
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
                "source_breakdown_json": json.dumps(source_breakdown, sort_keys=True),
                "download_duration_s": download_s,
                "measured_throughput_mbps": throughput,
                "buffer_before_s": buffer_before,
                "buffer_after_s": buffer_after,
                "sleep_s": sleep_s,
                "rebuffer_s": rebuffer_s,
                "ddl_fallback": result.ddl_fallbacks > 0,
                "cdn_probe": any(part.probe for part in result.parts),
                "cdn_bandwidth_mbps": self.cdn_estimator.estimate_mbps(),
                "p2p_success": result.p2p_bytes == len(result.data) and result.cdn_bytes == 0,
                "qoe": qoe,
            }
        )
        log_event(
            self.logger,
            "client_download_done",
            client_id=self.client_config.client_id,
            chunk_id=self.chunk_id,
            source=source.value,
            quality_idx=quality_idx,
            bitrate_kbps=bitrate,
            chunk_size_bytes=len(result.data),
            cdn_bytes=result.cdn_bytes,
            p2p_bytes=result.p2p_bytes,
            duration_s=download_s,
            throughput_mbps=throughput,
            buffer_before_s=buffer_before,
            buffer_after_s=buffer_after,
            sleep_s=sleep_s,
            rebuffer_s=rebuffer_s,
            ddl_fallbacks=result.ddl_fallbacks,
            cdn_samples=cdn_samples,
            cdn_bandwidth_mbps=self.cdn_estimator.estimate_mbps(),
            chunks_since_cdn_sample=self.chunks_since_cdn_sample,
            cdn_probe_pending=self.cdn_probe_pending,
            qoe=qoe,
        )
        self.buffer_s = buffer_after
        self.last_quality_idx = quality_idx
        self.chunk_id += 1
        self._advance_time(download_s + sleep_s, realtime_sleep_s=sleep_s)

    def _select_with_quality_peers(self, state: SwarmAbrState) -> tuple[Decision, dict[int, list[PeerInfo]]]:
        availability = self._member_availability(state.chunk_id)

        def peers_for_quality(quality_idx: int) -> list[PeerInfo]:
            return availability.get(quality_idx, [])

        def eta_for_quality(quality_idx: int, peers: list[PeerInfo]) -> float:
            candidate_ids = [_peer_key(peer.client_id) for peer in peers]
            return self.mab.eta_global(
                cdn_bandwidth_mbps=self.cdn_estimator.estimate_mbps(),
                top_n=self.abr_config.micro_chunks,
                beta=self.abr_config.beta,
                penalty=self.abr_config.eta_penalty,
                candidates=candidate_ids,
            )

        return select_with_quality_peers(
            self.policy,
            state,
            p2p_enabled=self.abr_config.p2p_enabled,
            sleep_interval_s=self.abr_config.sleep_interval_s,
            peers_for_quality=peers_for_quality,
            eta_for_quality=eta_for_quality,
        )

    def _deadline(self) -> float:
        return self.abr_config.base_deadline_s * (1.0 + math.log1p(max(self.buffer_s, 0.0)))

    def _cdn_probe_micro_idx(self) -> int | None:
        if not self.cdn_probe_pending or not self.abr_config.cdn_enabled:
            return None
        return max(0, self.abr_config.micro_chunks - 1)

    def _observe_cdn_samples(self, source: Source, result: MicroFetchResult, download_s: float) -> int:
        samples = 0
        for part in result.parts:
            if part.source != Source.CDN.value or part.bytes <= 0 or part.download_s <= 0:
                continue
            self.cdn_estimator.observe_transfer(part.bytes, part.download_s)
            samples += 1
        if samples == 0 and result.cdn_bytes > 0:
            self.cdn_estimator.observe_transfer(result.cdn_bytes, download_s)
            samples += 1
        if result.cdn_bytes > 0:
            self.chunks_since_cdn_sample = 0
            self.cdn_probe_pending = False
        else:
            self.chunks_since_cdn_sample += 1
            if self.chunks_since_cdn_sample >= self.abr_config.cdn_probe_interval_chunks:
                self.cdn_probe_pending = True
        return samples

    def _refresh_pool(self) -> None:
        if self.pool is None:
            return
        if self.chunk_id % self.abr_config.pool_refresh_interval_chunks != 0:
            return
        swarm = get_swarm(
            self.client_config.tracker_url,
            self.client_config.session_id,
            self.client_config.client_id,
            self.client_config.token,
            limit=self.abr_config.swarm_size,
        )
        by_key = {_peer_key(peer.client_id): peer for peer in swarm}
        ranked = self.mab.select_top_n(
            self.abr_config.pool_size,
            candidates=list(by_key),
        )
        members = [by_key[key] for key in ranked if key in by_key]
        self.pool.set_members(members)
        log_event(
            self.logger,
            "client_pool_refresh",
            level="debug",
            client_id=self.client_config.client_id,
            swarm=len(swarm),
            members=len(members),
            chunk_id=self.chunk_id,
        )

    def _member_availability(self, chunk_id: int) -> dict[int, list[PeerInfo]]:
        if self.pool is None:
            return {}
        raw = self.pool.have(chunk_id, deadline_s=self._deadline())
        availability: dict[int, list[PeerInfo]] = {}
        for peer_id, qualities in raw.items():
            peer = self.pool.peers.get(peer_id)
            if peer is None:
                continue
            for quality_idx in qualities:
                availability.setdefault(quality_idx, []).append(peer)
        log_event(
            self.logger,
            "client_pool_have",
            level="debug",
            client_id=self.client_config.client_id,
            chunk_id=chunk_id,
            members=len(self.pool.members),
            available_qualities=",".join(str(quality) for quality in sorted(availability)),
        )
        return availability

    def _load_tracker_config(self) -> None:
        tracker_config = get_tracker_config(self.client_config.tracker_url)
        ttl_s = tracker_config["ttl_s"]
        self.client_timeout_s = tracker_config["client_timeout_s"]
        self.abr_config = SwarmAbrConfig.from_mapping({**self.abr_config.to_dict(), "ttl_s": ttl_s})
        self.store.ttl_s = ttl_s
        self.policy = SwarmBolaPolicy(self.abr_config) if self.abr_config.p2p_enabled else CdnOnlyBolaPolicy(self.abr_config)
        if self.pool is not None:
            transport = create_transport(self.abr_config)
            if isinstance(transport, TcpDirectTransport):
                self.pool.transport = transport
        log_event(
            self.logger,
            "client_tracker_config",
            client_id=self.client_config.client_id,
            ttl_s=ttl_s,
            client_timeout_s=self.client_timeout_s,
        )

    def _register_with_tracker(self, reason: str) -> None:
        if self.advertised_candidate is None:
            raise RuntimeError("upload candidate is not ready")
        register_client(
            self.client_config.tracker_url,
            self.client_config.session_id,
            self.client_config.client_id,
            self.client_config.token,
            self.playhead_s,
            [self.advertised_candidate],
        )
        log_event(
            self.logger,
            "client_registered",
            client_id=self.client_config.client_id,
            tracker_url=self.client_config.tracker_url,
            playhead_s=self.playhead_s,
            reason=reason,
        )

    def _send_heartbeat(self) -> None:
        try:
            heartbeat(
                self.client_config.tracker_url,
                self.client_config.session_id,
                self.client_config.client_id,
                self.client_config.token,
                self.playhead_s,
            )
        except TrackerApiError as exc:
            if exc.status != 404:
                raise
            log_event(
                self.logger,
                "client_tracker_reregister",
                level="warning",
                client_id=self.client_config.client_id,
                reason="heartbeat_404",
            )
            self._register_with_tracker(reason="heartbeat_retry")

    def _start_heartbeat_loop(self) -> None:
        if self._heartbeat_thread is not None and self._heartbeat_thread.is_alive():
            return
        interval_s = self._heartbeat_interval_s()
        self._heartbeat_stop.clear()
        self._heartbeat_thread = threading.Thread(
            target=self._heartbeat_loop,
            args=(interval_s,),
            daemon=True,
            name=f"heartbeat-{self.client_config.client_id}",
        )
        self._heartbeat_thread.start()
        log_event(
            self.logger,
            "client_heartbeat_start",
            level="debug",
            client_id=self.client_config.client_id,
            interval_s=interval_s,
            client_timeout_s=self.client_timeout_s,
        )

    def _stop_heartbeat_loop(self) -> None:
        thread = self._heartbeat_thread
        if thread is None:
            return
        self._heartbeat_stop.set()
        thread.join(timeout=2.0)
        self._heartbeat_thread = None
        self._heartbeat_stop.clear()
        log_event(self.logger, "client_heartbeat_stop", level="debug", client_id=self.client_config.client_id)

    def _heartbeat_loop(self, interval_s: float) -> None:
        while not self._heartbeat_stop.wait(interval_s):
            try:
                self._send_heartbeat()
            except Exception as exc:
                log_event(
                    self.logger,
                    "client_heartbeat_error",
                    level="warning",
                    client_id=self.client_config.client_id,
                    error=str(exc),
                )

    def _heartbeat_interval_s(self) -> float:
        return max(0.1, min(self.client_timeout_s / 3.0, 10.0))

    def _load_origin_manifest(self) -> None:
        manifest = fetch_origin_manifest(self.client_config.origin_url)
        if self.client_config.chunks is None:
            self.target_chunks = len(manifest.chunk_sizes_bytes)
        elif self.client_config.chunks <= 0:
            raise ValueError("chunks must be positive")
        elif self.client_config.chunks > len(manifest.chunk_sizes_bytes):
            raise ValueError(
                f"origin exposes only {len(manifest.chunk_sizes_bytes)} chunks, "
                f"requested {self.client_config.chunks}"
            )
        else:
            self.target_chunks = self.client_config.chunks
        if len(manifest.bitrates_kbps) == 0:
            raise ValueError("origin manifest has no bitrate ladder")
        for chunk_id, sizes in enumerate(manifest.chunk_sizes_bytes):
            if len(sizes) != len(manifest.bitrates_kbps):
                raise ValueError(
                    f"origin manifest chunk {chunk_id} has {len(sizes)} sizes for "
                    f"{len(manifest.bitrates_kbps)} bitrates"
                )
        self.origin_manifest = manifest
        self.bitrates_kbps = tuple(manifest.bitrates_kbps)
        self.chunk_duration_s = manifest.chunk_duration_s
        self.abr_config = SwarmAbrConfig.from_mapping({**self.abr_config.to_dict(), "p_chunk_s": self.chunk_duration_s})
        self.policy = SwarmBolaPolicy(self.abr_config) if self.abr_config.p2p_enabled else CdnOnlyBolaPolicy(self.abr_config)
        log_event(
            self.logger,
            "client_origin_manifest",
            client_id=self.client_config.client_id,
            chunks=len(manifest.chunk_sizes_bytes),
            target_chunks=self.target_chunks,
            qualities=len(manifest.bitrates_kbps),
            chunk_duration_s=manifest.chunk_duration_s,
            bitrates_kbps=",".join(str(value) for value in manifest.bitrates_kbps),
        )

    def _chunk_sizes(self, chunk_id: int) -> list[int]:
        if self.origin_manifest is None:
            self._load_origin_manifest()
        assert self.origin_manifest is not None
        return list(self.origin_manifest.chunk_sizes_bytes[chunk_id])

    def _target_chunks(self) -> int:
        if self.target_chunks is None:
            self._load_origin_manifest()
        assert self.target_chunks is not None
        return self.target_chunks

    def _sleep_buffer(self, requested_s: float) -> None:
        sleep_s = min(max(requested_s, 0.0), self.buffer_s)
        log_event(
            self.logger,
            "client_sleep",
            client_id=self.client_config.client_id,
            requested_s=requested_s,
            sleep_s=sleep_s,
            buffer_before_s=self.buffer_s,
        )
        self.buffer_s = max(0.0, self.buffer_s - sleep_s)
        self._advance_time(max(sleep_s, self.abr_config.sleep_interval_s))

    def _advance_time(self, elapsed_s: float, realtime_sleep_s: float | None = None) -> None:
        sleep_s = elapsed_s if realtime_sleep_s is None else realtime_sleep_s
        if self.client_config.realtime and sleep_s > 0:
            time.sleep(sleep_s)
        self.virtual_time_s += max(elapsed_s, 0.0)


def _numeric_client_id(client_id: str) -> int:
    digits = "".join(ch for ch in client_id if ch.isdigit())
    if digits:
        return int(digits)
    return sum(ord(ch) for ch in client_id) % 1_000_000


def _peer_key(peer_id: str) -> int:
    return _numeric_client_id(peer_id)


def _source_breakdown(result: MicroFetchResult) -> dict[str, int]:
    breakdown: dict[str, int] = {}
    for part in result.parts:
        if part.source == Source.CDN.value:
            key = "CDN"
        else:
            key = part.peer_id or "P2P"
        breakdown[key] = breakdown.get(key, 0) + int(part.bytes)
    accounted = sum(breakdown.values())
    if accounted < len(result.data):
        if result.cdn_bytes:
            breakdown["CDN"] = breakdown.get("CDN", 0) + int(result.cdn_bytes)
        if result.p2p_bytes:
            breakdown["P2P"] = breakdown.get("P2P", 0) + int(result.p2p_bytes)
    return breakdown
