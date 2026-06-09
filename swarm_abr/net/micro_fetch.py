from __future__ import annotations

import concurrent.futures
import time
from dataclasses import dataclass

from swarm_abr.net.models import ChunkKey, PeerInfo
from swarm_abr.net.origin import fetch_chunk, fetch_chunk_range
from swarm_abr.net.pool import PeerConnectionPool
from swarm_abr.net.serve import micro_range
from swarm_abr.net.transport import TcpDirectTransport


@dataclass(frozen=True)
class MicroFetchPart:
    micro_idx: int
    source: str
    bytes: int
    peer_id: str | None = None
    ddl_fallback: bool = False
    download_s: float = 0.0
    probe: bool = False


@dataclass(frozen=True)
class MicroFetchResult:
    data: bytes
    cdn_bytes: int
    p2p_bytes: int
    ddl_fallbacks: int
    parts: tuple[MicroFetchPart, ...]


def fetch_chunk_via_peers(
    peers: list[PeerInfo],
    origin_base_url: str,
    chunk_id: int,
    quality_idx: int,
    micro_chunks: int,
    deadline_s: float,
    transport: TcpDirectTransport | None = None,
    pool: PeerConnectionPool | None = None,
    cdn_probe_micro_idx: int | None = None,
) -> MicroFetchResult:
    if micro_chunks <= 0:
        raise ValueError("micro_chunks must be positive")
    origin_data = fetch_chunk(origin_base_url, chunk_id, quality_idx)
    return fetch_chunk_via_peers_with_size(
        peers=peers,
        origin_base_url=origin_base_url,
        chunk_id=chunk_id,
        quality_idx=quality_idx,
        chunk_size_bytes=len(origin_data),
        micro_chunks=micro_chunks,
        deadline_s=deadline_s,
        transport=transport,
        pool=pool,
        known_origin_data=origin_data,
        cdn_probe_micro_idx=cdn_probe_micro_idx,
    )


def fetch_chunk_via_peers_with_size(
    peers: list[PeerInfo],
    origin_base_url: str,
    chunk_id: int,
    quality_idx: int,
    chunk_size_bytes: int,
    micro_chunks: int,
    deadline_s: float,
    transport: TcpDirectTransport | None = None,
    known_origin_data: bytes | None = None,
    pool: PeerConnectionPool | None = None,
    cdn_probe_micro_idx: int | None = None,
) -> MicroFetchResult:
    if micro_chunks <= 0:
        raise ValueError("micro_chunks must be positive")
    if chunk_size_bytes < 0:
        raise ValueError("chunk_size_bytes must be non-negative")
    if cdn_probe_micro_idx is not None and not 0 <= cdn_probe_micro_idx < micro_chunks:
        raise ValueError("cdn_probe_micro_idx must be within micro chunk range")
    close_pool = pool is None
    if pool is None:
        pool = PeerConnectionPool(transport=transport or TcpDirectTransport())
    else:
        pool.ensure_known(peers)
    p2p_results: dict[int, tuple[str, bytes]] = {}
    failed: dict[int, str] = {}
    p2p_micro_indices = [idx for idx in range(micro_chunks) if idx != cdn_probe_micro_idx]
    selected_pairs = list(zip(p2p_micro_indices, peers[: len(p2p_micro_indices)]))

    try:
        with concurrent.futures.ThreadPoolExecutor(max_workers=max(1, len(selected_pairs))) as executor:
            futures = {}
            for micro_idx, peer in selected_pairs:
                key = ChunkKey(chunk_id=chunk_id, quality_idx=quality_idx, micro_idx=micro_idx)
                future = executor.submit(pool.request, peer, key, micro_chunks, deadline_s)
                futures[future] = (micro_idx, peer.client_id)
            for future in concurrent.futures.as_completed(futures):
                micro_idx, peer_id = futures[future]
                try:
                    p2p_results[micro_idx] = (peer_id, future.result())
                except Exception:
                    failed[micro_idx] = peer_id
    finally:
        if close_pool:
            pool.close_all()

    parts: list[MicroFetchPart] = []
    assembled = []
    cdn_bytes = 0
    p2p_bytes = 0
    ddl_fallbacks = 0
    for micro_idx in range(micro_chunks):
        if micro_idx in p2p_results:
            peer_id, payload = p2p_results[micro_idx]
            p2p_bytes += len(payload)
            parts.append(MicroFetchPart(micro_idx, "P2P", len(payload), peer_id=peer_id))
            assembled.append(payload)
            continue
        start, end = micro_range(chunk_size_bytes, micro_idx, micro_chunks)
        cdn_start = time.monotonic()
        if known_origin_data is None:
            payload = fetch_chunk_range(origin_base_url, chunk_id, quality_idx, start, end)
        else:
            payload = known_origin_data[start:end]
        cdn_elapsed = max(time.monotonic() - cdn_start, 1e-9)
        cdn_bytes += len(payload)
        fallback = micro_idx in failed
        probe = micro_idx == cdn_probe_micro_idx
        ddl_fallbacks += 1 if fallback else 0
        parts.append(
            MicroFetchPart(
                micro_idx,
                "CDN",
                len(payload),
                peer_id=failed.get(micro_idx),
                ddl_fallback=fallback,
                download_s=cdn_elapsed,
                probe=probe,
            )
        )
        assembled.append(payload)

    return MicroFetchResult(
        data=b"".join(assembled),
        cdn_bytes=cdn_bytes,
        p2p_bytes=p2p_bytes,
        ddl_fallbacks=ddl_fallbacks,
        parts=tuple(parts),
    )
