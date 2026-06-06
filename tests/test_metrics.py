from swarm_abr.metrics import jain_index, offload_ratio, p2p_success_rate, summarize_results
from swarm_abr.model import ChunkResult, Source


def test_offload_ratio_goldens() -> None:
    assert offload_ratio(100, 0) == 0.0
    assert offload_ratio(0, 100) == 1.0
    assert offload_ratio(75, 25) == 0.25


def test_summarize_results_counts_cdn_p2p_and_fallback() -> None:
    results = [
        ChunkResult(0, 0, Source.CDN, 0, 100, 1.0, 0.0, cdn_bytes=100, bitrate_kbps=300, qoe=0.3),
        ChunkResult(
            0,
            1,
            Source.P2P,
            0,
            100,
            1.0,
            0.0,
            p2p_bytes=50,
            cdn_bytes=50,
            ddl_fallback=True,
            bitrate_kbps=300,
            qoe=0.3,
        ),
    ]
    summary = summarize_results(results)
    assert summary["cdn_bytes"] == 150
    assert summary["p2p_bytes"] == 50
    assert summary["offload_ratio"] == 0.25
    assert summary["ddl_fallback_rate"] == 0.5


def test_jain_index_handles_equal_and_empty_values() -> None:
    assert jain_index([1.0, 1.0, 1.0]) == 1.0
    assert jain_index([0.0, 0.0]) == 1.0


def test_p2p_success_rate_only_uses_p2p_attempts() -> None:
    results = [
        ChunkResult(0, 0, Source.CDN, 0, 100, 1.0, 0.0, cdn_bytes=100),
        ChunkResult(0, 1, Source.P2P, 0, 100, 1.0, 0.0, p2p_bytes=100, p2p_success=True),
        ChunkResult(0, 2, Source.P2P, 0, 100, 1.0, 0.0, cdn_bytes=100, ddl_fallback=True),
    ]
    assert p2p_success_rate(results) == 0.5
