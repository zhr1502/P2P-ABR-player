from swarm_abr.client.client import ClientConfig, SwarmClient
from swarm_abr.client.tracker_api import register_chunk, register_client
from swarm_abr.client.runner import run_client_smoke, start_local_runtime
from swarm_abr.config import SwarmAbrConfig
from swarm_abr.metrics import summarize_events
from swarm_abr.net.origin import fetch_chunk, sizes_from_bitrates_kbps


def test_swarm_client_cdn_only_has_zero_offload() -> None:
    config = SwarmAbrConfig(p2p_enabled=False, w_incentive=0.0)
    runtime = start_local_runtime("127.0.0.1", chunks=3, qualities=6, ttl_s=config.ttl_s)
    try:
        client = SwarmClient(
            ClientConfig(
                session_id="s",
                client_id="client-0",
                token="token-0",
                tracker_url=runtime.tracker_url,
                origin_url=runtime.origin_url,
                chunks=3,
                p2p_enabled=False,
            ),
            config,
        )
        events = client.run()
        _, summary = summarize_events(events)
        assert len(events) == 3
        assert summary["offload_ratio"] == 0.0
        assert int(events["p2p_bytes"].sum()) == 0
    finally:
        runtime.stop()


def test_run_client_smoke_offloads_with_staggered_clients(tmp_path) -> None:
    result = run_client_smoke(
        clients=3,
        chunks=4,
        stagger_s=4.0,
        out_dir=tmp_path,
        p2p_enabled=True,
        abr_config=SwarmAbrConfig(w_incentive=8.0, base_deadline_s=2.0, mab_initial_rate_mbps=5.0),
    )
    assert result.summary["offload_ratio"] > 0.0
    assert int(result.events["p2p_bytes"].sum()) > 0
    assert (tmp_path / "events.csv").exists()


def test_run_client_smoke_cdn_only_outputs_zero_offload(tmp_path) -> None:
    result = run_client_smoke(
        clients=2,
        chunks=3,
        stagger_s=4.0,
        out_dir=tmp_path,
        p2p_enabled=False,
        abr_config=SwarmAbrConfig(p2p_enabled=False, w_incentive=0.0),
    )
    assert result.summary["offload_ratio"] == 0.0


def test_single_client_never_labels_origin_fallback_as_p2p(tmp_path) -> None:
    result = run_client_smoke(
        clients=1,
        chunks=10,
        stagger_s=4.0,
        out_dir=tmp_path,
        p2p_enabled=True,
        abr_config=SwarmAbrConfig(w_incentive=20.0, base_deadline_s=2.0, mab_initial_rate_mbps=5.0),
    )
    assert int(result.events["p2p_bytes"].sum()) == 0
    assert set(result.events["source"]) <= {"CDN"}


def test_client_waits_for_buffer_space_before_downloading_more(tmp_path) -> None:
    result = run_client_smoke(
        clients=1,
        chunks=10,
        stagger_s=4.0,
        out_dir=tmp_path,
        p2p_enabled=False,
        abr_config=SwarmAbrConfig(p2p_enabled=False, q_max_s=30.0, p_chunk_s=4.0, w_incentive=0.0),
    )
    events = result.events.sort_values("chunk_id")
    assert len(events) == 10
    assert events["buffer_after_s"].max() <= 30.0
    assert events.iloc[8]["buffer_before_s"] >= 29.9
    assert events["sleep_s"].max() > 0.0
    assert events.iloc[7]["sleep_s"] > 0.0
    assert events.iloc[8]["sleep_s"] > 0.0


def test_later_clients_can_p2p_after_quality_ramp(tmp_path) -> None:
    result = run_client_smoke(
        clients=8,
        chunks=12,
        stagger_s=4.0,
        out_dir=tmp_path,
        p2p_enabled=True,
        abr_config=SwarmAbrConfig(w_incentive=6.0, base_deadline_s=2.0, mab_initial_rate_mbps=5.0),
    )
    for label in ("client-4", "client-5"):
        tail = result.events[(result.events["client_label"] == label) & (result.events["chunk_id"] >= 7)]
        assert int(tail["p2p_bytes"].sum()) > 0
        assert "P2P" in set(tail["source"])


def test_swarm_client_falls_back_to_cdn_when_peer_fails() -> None:
    config = SwarmAbrConfig(w_incentive=20.0, base_deadline_s=0.1, micro_chunks=2, mab_initial_rate_mbps=5.0)
    runtime = start_local_runtime("127.0.0.1", chunks=1, qualities=1, ttl_s=config.ttl_s)
    try:
        register_client(
            runtime.tracker_url,
            "s",
            "owner-1",
            "owner-token",
            0.0,
            [{"type": "host", "ip": "127.0.0.1", "port": 1, "family": "ipv4"}],
        )
        register_chunk(runtime.tracker_url, "s", "owner-1", "owner-token", 0, 0)
        client = SwarmClient(
            ClientConfig(
                session_id="s",
                client_id="client-0",
                token="token-0",
                tracker_url=runtime.tracker_url,
                origin_url=runtime.origin_url,
                chunks=1,
                p2p_enabled=True,
                bitrates_kbps=(300,),
            ),
            config,
        )
        events = client.run()
        assert len(events) == 1
        row = events.iloc[0]
        assert row["source"] == "P2P"
        assert row["ddl_fallback"]
        assert row["cdn_bytes"] == row["chunk_size_bytes"]
        assert row["p2p_bytes"] == 0
        assert client.store.get(0, 0) == fetch_chunk(runtime.origin_url, 0, 0)
        _, summary = summarize_events(events)
        assert summary["ddl_fallback_rate"] > 0.0
        assert client.mab.estimate(1).failures > 0
    finally:
        runtime.stop()


def test_swarm_client_high_buffer_decides_before_post_download_sleep() -> None:
    config = SwarmAbrConfig(p2p_enabled=False)
    runtime = start_local_runtime("127.0.0.1", chunks=1, qualities=6, ttl_s=config.ttl_s)
    try:
        client = SwarmClient(
            ClientConfig(
                session_id="s",
                client_id="client-0",
                token="token-0",
                tracker_url=runtime.tracker_url,
                origin_url=runtime.origin_url,
                chunks=1,
                p2p_enabled=False,
            ),
            config,
        )
        client.upload.start()
        from swarm_abr.client.tracker_api import register_client

        register_client(runtime.tracker_url, "s", "client-0", "token-0", 0.0, [client.upload.candidate()])
        client.buffer_s = 30.0
        client._step()
        assert len(client.events) == 1
        assert client.events[0]["quality_idx"] == 5
        assert client.events[0]["sleep_s"] > 0.0
        assert client.buffer_s <= config.q_max_s
    finally:
        client.upload.stop()
        runtime.stop()


def test_run_client_smoke_events_have_expected_columns(tmp_path) -> None:
    result = run_client_smoke(clients=1, chunks=2, out_dir=tmp_path, p2p_enabled=False)
    expected = {
        "client_id",
        "timestamp_s",
        "chunk_id",
        "source",
        "quality_idx",
        "bitrate_kbps",
        "chunk_size_bytes",
        "cdn_bytes",
        "p2p_bytes",
        "download_duration_s",
        "buffer_before_s",
        "buffer_after_s",
        "rebuffer_s",
        "ddl_fallback",
        "p2p_success",
        "qoe",
    }
    assert expected.issubset(set(result.events.columns))


def test_run_client_smoke_uses_real_bitrate_sized_origin(tmp_path) -> None:
    result = run_client_smoke(
        clients=1,
        chunks=1,
        out_dir=tmp_path,
        p2p_enabled=False,
        bitrates_kbps=[500, 1000],
        abr_config=SwarmAbrConfig(p2p_enabled=False, p_chunk_s=2.0, w_incentive=0.0),
    )
    row = result.events.iloc[0]
    expected_sizes = sizes_from_bitrates_kbps([500, 1000], 2.0)
    assert row["bitrate_kbps"] in {500, 1000}
    assert row["chunk_size_bytes"] in expected_sizes
    assert row["chunk_size_bytes"] == expected_sizes[int(row["quality_idx"])]
