import pandas as pd

from swarm_abr.metrics import build_source_matrix, offload_ratio, summarize_events, write_outputs


def test_offload_ratio_goldens() -> None:
    assert offload_ratio(100, 0) == 0.0
    assert offload_ratio(0, 100) == 1.0
    assert offload_ratio(75, 25) == 0.25


def test_summarize_events_counts_cdn_p2p_and_fallback() -> None:
    events = [
        {
            "client_id": 0,
            "timestamp_s": 1.0,
            "source": "CDN",
            "bitrate_kbps": 300,
            "cdn_bytes": 100,
            "p2p_bytes": 0,
            "buffer_after_s": 4.0,
            "rebuffer_s": 0.0,
            "ddl_fallback": False,
            "p2p_success": False,
            "qoe": 0.3,
        },
        {
            "client_id": 0,
            "timestamp_s": 2.0,
            "source": "P2P",
            "bitrate_kbps": 300,
            "cdn_bytes": 50,
            "p2p_bytes": 50,
            "buffer_after_s": 7.0,
            "rebuffer_s": 0.5,
            "ddl_fallback": True,
            "p2p_success": False,
            "qoe": -1.85,
        },
    ]
    metrics, summary = summarize_events(events)
    assert int(metrics.iloc[0]["cdn_bytes"]) == 150
    assert int(metrics.iloc[0]["p2p_bytes"]) == 50
    assert metrics.iloc[0]["offload_ratio"] == 0.25
    assert metrics.iloc[0]["ddl_fallback_rate"] == 0.5
    assert metrics.iloc[0]["p2p_success_rate"] == 0.0
    assert summary["cdn_bytes"] == 150
    assert summary["p2p_bytes"] == 50
    assert summary["offload_ratio"] == 0.25
    assert summary["ddl_fallback_rate"] == 0.5
    assert summary["total_rebuffer_s"] == 0.5


def test_summarize_events_p2p_success_rate_only_uses_p2p_attempts() -> None:
    events = pd.DataFrame(
        [
            {
                "client_id": 0,
                "timestamp_s": 1.0,
                "source": "CDN",
                "bitrate_kbps": 300,
                "cdn_bytes": 100,
                "p2p_bytes": 0,
                "buffer_after_s": 4.0,
                "rebuffer_s": 0.0,
                "ddl_fallback": False,
                "p2p_success": False,
                "qoe": 0.3,
            },
            {
                "client_id": 0,
                "timestamp_s": 2.0,
                "source": "P2P",
                "bitrate_kbps": 300,
                "cdn_bytes": 0,
                "p2p_bytes": 100,
                "buffer_after_s": 8.0,
                "rebuffer_s": 0.0,
                "ddl_fallback": False,
                "p2p_success": True,
                "qoe": 0.3,
            },
            {
                "client_id": 0,
                "timestamp_s": 3.0,
                "source": "P2P",
                "bitrate_kbps": 300,
                "cdn_bytes": 100,
                "p2p_bytes": 0,
                "buffer_after_s": 12.0,
                "rebuffer_s": 0.0,
                "ddl_fallback": True,
                "p2p_success": False,
                "qoe": 0.3,
            },
        ]
    )
    metrics, summary = summarize_events(events)
    assert metrics.iloc[0]["p2p_success_rate"] == 0.5
    assert summary["p2p_success_rate"] == 0.5


def test_build_source_matrix_uses_peer_and_cdn_breakdown() -> None:
    events = pd.DataFrame(
        [
            {
                "client_id": 0,
                "client_label": "client-0",
                "source_breakdown_json": '{"client-1": 60, "CDN": 40}',
            },
            {
                "client_id": 1,
                "client_label": "client-1",
                "source_breakdown_json": '{"client-0": 25, "client-2": 25, "CDN": 50}',
            },
            {
                "client_id": 2,
                "client_label": "client-2",
                "source_breakdown_json": '{"CDN": 100}',
            },
        ]
    )

    matrix = build_source_matrix(events)

    assert list(matrix.index) == ["client-0", "client-1", "client-2"]
    assert list(matrix.columns) == ["client-0", "client-1", "client-2", "CDN"]
    assert matrix.loc["client-0", "client-1"] == 0.6
    assert matrix.loc["client-0", "CDN"] == 0.4
    assert matrix.loc["client-1", "client-0"] == 0.25
    assert matrix.loc["client-1", "client-2"] == 0.25
    assert matrix.loc["client-2", "CDN"] == 1.0


def test_build_source_matrix_labels_client_profiles() -> None:
    events = pd.DataFrame(
        [
            {
                "client_id": 0,
                "client_label": "client-0",
                "client_profile": "fast",
                "source_breakdown_json": '{"client-1": 50, "CDN": 50}',
            },
            {
                "client_id": 1,
                "client_label": "client-1",
                "client_profile": "slow",
                "source_breakdown_json": '{"CDN": 100}',
            },
        ]
    )

    matrix = build_source_matrix(events)

    assert list(matrix.index) == ["client-0\nfast", "client-1\nslow"]
    assert list(matrix.columns) == ["client-0\nfast", "client-1\nslow", "CDN"]
    assert matrix.loc["client-0\nfast", "client-1\nslow"] == 0.5


def test_write_outputs_writes_source_matrix_csv_and_png(tmp_path) -> None:
    events = pd.DataFrame(
        [
            {
                "client_id": 0,
                "client_label": "client-0",
                "timestamp_s": 1.0,
                "source": "P2P",
                "bitrate_kbps": 300,
                "cdn_bytes": 50,
                "p2p_bytes": 50,
                "buffer_after_s": 4.0,
                "rebuffer_s": 0.0,
                "ddl_fallback": False,
                "p2p_success": False,
                "qoe": 0.3,
                "source_breakdown_json": '{"client-1": 50, "CDN": 50}',
            },
            {
                "client_id": 1,
                "client_label": "client-1",
                "timestamp_s": 1.0,
                "source": "CDN",
                "bitrate_kbps": 300,
                "cdn_bytes": 100,
                "p2p_bytes": 0,
                "buffer_after_s": 4.0,
                "rebuffer_s": 0.0,
                "ddl_fallback": False,
                "p2p_success": False,
                "qoe": 0.3,
                "source_breakdown_json": '{"CDN": 100}',
            },
        ]
    )

    write_outputs(events, tmp_path)

    assert (tmp_path / "source_matrix.csv").is_file()
    assert (tmp_path / "source_matrix.png").is_file()
