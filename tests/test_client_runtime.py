import socket
import time

from swarm_abr.client.client import ClientConfig, SwarmClient
from swarm_abr.client.tracker_api import register_client
from swarm_abr.client.runner import run_loopback_clients, start_local_runtime, upload_port_for_client
from swarm_abr.config import SwarmAbrConfig
from swarm_abr.metrics import summarize_events
from swarm_abr.net.origin import fetch_chunk, sizes_from_bitrates_kbps
from swarm_abr.net.serve import ChunkStore, UploadService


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


def test_swarm_client_logs_initialization_and_decisions(capsys) -> None:
    config = SwarmAbrConfig(p2p_enabled=False, w_incentive=0.0)
    runtime = start_local_runtime("127.0.0.1", chunks=1, qualities=1, ttl_s=config.ttl_s)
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
                log_level="debug",
            ),
            config,
        )
        client.run()
    finally:
        runtime.stop()

    text = capsys.readouterr().out
    assert "client_init" in text
    assert "client_tracker_config" in text
    assert "client_origin_manifest" in text
    assert "client_decision" in text
    assert "client_download_done" in text
    assert "[DEBUG]" in text


def test_run_loopback_clients_offloads_with_staggered_clients(tmp_path) -> None:
    result = run_loopback_clients(
        clients=3,
        chunks=4,
        stagger_s=4.0,
        out_dir=tmp_path,
        p2p_enabled=True,
        abr_config=SwarmAbrConfig(
            w_incentive=20.0,
            base_deadline_s=2.0,
            mab_initial_rate_mbps=5_000.0,
            cdn_estimator_window=1,
            cdn_probe_interval_chunks=10,
        ),
    )
    assert result.summary["offload_ratio"] > 0.0
    assert int(result.events["p2p_bytes"].sum()) > 0
    assert (tmp_path / "events.csv").exists()


def test_run_loopback_clients_cdn_only_outputs_zero_offload(tmp_path) -> None:
    result = run_loopback_clients(
        clients=2,
        chunks=3,
        stagger_s=4.0,
        out_dir=tmp_path,
        p2p_enabled=False,
        abr_config=SwarmAbrConfig(p2p_enabled=False, w_incentive=0.0),
    )
    assert result.summary["offload_ratio"] == 0.0


def test_single_client_never_labels_origin_fallback_as_p2p(tmp_path) -> None:
    result = run_loopback_clients(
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
    result = run_loopback_clients(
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
    result = run_loopback_clients(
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


def test_swarm_client_marks_stale_cdn_and_probes_next_p2p_chunk() -> None:
    from swarm_abr.net.micro_fetch import MicroFetchPart, MicroFetchResult
    from swarm_abr.model import Source

    config = SwarmAbrConfig(cdn_probe_interval_chunks=2, micro_chunks=4)
    client = SwarmClient(
        ClientConfig(
            session_id="s",
            client_id="client-0",
            token="token-0",
            tracker_url="http://tracker",
            origin_url="http://origin",
            chunks=1,
            p2p_enabled=True,
        ),
        config,
    )

    p2p_result = MicroFetchResult(
        data=b"abcd",
        cdn_bytes=0,
        p2p_bytes=4,
        ddl_fallbacks=0,
        parts=(
            MicroFetchPart(0, "P2P", 1, peer_id="peer-1"),
            MicroFetchPart(1, "P2P", 1, peer_id="peer-2"),
            MicroFetchPart(2, "P2P", 1, peer_id="peer-3"),
            MicroFetchPart(3, "P2P", 1, peer_id="peer-4"),
        ),
    )
    client._commit_download(Source.P2P, 0, (p2p_result, 1.0))
    assert not client.cdn_probe_pending
    client._commit_download(Source.P2P, 0, (p2p_result, 1.0))
    assert client.cdn_probe_pending
    assert client._cdn_probe_micro_idx() == 3

    probe_result = MicroFetchResult(
        data=b"abcd",
        cdn_bytes=1,
        p2p_bytes=3,
        ddl_fallbacks=0,
        parts=(
            MicroFetchPart(0, "P2P", 1, peer_id="peer-1"),
            MicroFetchPart(1, "P2P", 1, peer_id="peer-2"),
            MicroFetchPart(2, "P2P", 1, peer_id="peer-3"),
            MicroFetchPart(3, "CDN", 1, download_s=0.5, probe=True),
        ),
    )
    client._commit_download(Source.P2P, 0, (probe_result, 1.0))

    assert not client.cdn_probe_pending
    assert client.chunks_since_cdn_sample == 0
    assert client.cdn_estimator.estimate_mbps() == 0.000016
    assert not client.events[-1]["ddl_fallback"]
    assert client.events[-1]["cdn_probe"]


def test_swarm_client_falls_back_to_cdn_when_peer_fails(capsys) -> None:
    config = SwarmAbrConfig(w_incentive=20.0, base_deadline_s=0.0001, micro_chunks=2, mab_initial_rate_mbps=5.0)
    runtime = start_local_runtime("127.0.0.1", chunks=1, qualities=1, ttl_s=config.ttl_s)
    owner_store = ChunkStore(ttl_s=30.0)
    owner_store.put(0, 0, fetch_chunk(runtime.origin_url, 0, 0))
    owner = UploadService(owner_store, client_id="owner-1", token="owner-token", host="127.0.0.1", port=0)
    owner.start()
    try:
        register_client(
            runtime.tracker_url,
            "s",
            "owner-1",
            "owner-token",
            0.0,
            [owner.candidate()],
        )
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
        text = capsys.readouterr().out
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
        assert "client_ddl_miss" in text
        assert "[WARN]" in text
    finally:
        owner.stop()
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


def test_realtime_commit_does_not_sleep_download_duration_twice(monkeypatch) -> None:
    from swarm_abr.net.micro_fetch import MicroFetchResult
    from swarm_abr.model import Source

    sleeps: list[float] = []
    monkeypatch.setattr("swarm_abr.client.client.time.sleep", sleeps.append)
    client = SwarmClient(
        ClientConfig(
            session_id="s",
            client_id="client-0",
            token="token-0",
            tracker_url="http://tracker",
            origin_url="http://origin",
            chunks=1,
            p2p_enabled=False,
            realtime=True,
        ),
        SwarmAbrConfig(p2p_enabled=False, w_incentive=0.0),
    )
    client.buffer_s = 20.0

    client._commit_download(
        Source.CDN,
        0,
        (
            MicroFetchResult(
                data=b"x",
                cdn_bytes=1,
                p2p_bytes=0,
                ddl_fallbacks=0,
                parts=(),
            ),
            5.0,
        ),
    )

    assert sleeps == []
    assert client.virtual_time_s == 5.0
    assert client.buffer_s == 19.0


def test_realtime_commit_only_sleeps_post_download_sleep(monkeypatch) -> None:
    from swarm_abr.net.micro_fetch import MicroFetchResult
    from swarm_abr.model import Source

    sleeps: list[float] = []
    monkeypatch.setattr("swarm_abr.client.client.time.sleep", sleeps.append)
    client = SwarmClient(
        ClientConfig(
            session_id="s",
            client_id="client-0",
            token="token-0",
            tracker_url="http://tracker",
            origin_url="http://origin",
            chunks=1,
            p2p_enabled=False,
            realtime=True,
        ),
        SwarmAbrConfig(p2p_enabled=False, q_max_s=30.0, w_incentive=0.0),
    )
    client.buffer_s = 30.0

    client._commit_download(
        Source.CDN,
        0,
        (
            MicroFetchResult(
                data=b"x",
                cdn_bytes=1,
                p2p_bytes=0,
                ddl_fallbacks=0,
                parts=(),
            ),
            1.0,
        ),
    )

    assert sleeps == [3.0]
    assert client.virtual_time_s == 4.0
    assert client.buffer_s == 30.0


def test_run_loopback_clients_events_have_expected_columns(tmp_path) -> None:
    result = run_loopback_clients(clients=1, chunks=2, out_dir=tmp_path, p2p_enabled=False)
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


def test_run_loopback_clients_uses_real_bitrate_sized_origin(tmp_path) -> None:
    result = run_loopback_clients(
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


def test_swarm_client_loads_origin_manifest_for_ladder_and_sizes() -> None:
    config = SwarmAbrConfig(p2p_enabled=False, p_chunk_s=2.0, w_incentive=0.0)
    runtime = start_local_runtime(
        "127.0.0.1",
        chunks=1,
        qualities=2,
        ttl_s=config.ttl_s,
        bitrates_kbps=[500, 1000],
        chunk_duration_s=2.0,
    )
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
                bitrates_kbps=(1, 2, 3),
                chunk_duration_s=99.0,
            ),
            config,
        )
        events = client.run()
        row = events.iloc[0]
        assert client.bitrates_kbps == (500, 1000)
        assert client.chunk_duration_s == 2.0
        assert row["bitrate_kbps"] in {500, 1000}
        assert row["chunk_size_bytes"] in sizes_from_bitrates_kbps([500, 1000], 2.0)
    finally:
        runtime.stop()


def test_swarm_client_can_use_all_manifest_chunks() -> None:
    config = SwarmAbrConfig(p2p_enabled=False, w_incentive=0.0)
    runtime = start_local_runtime("127.0.0.1", chunks=3, qualities=1, ttl_s=config.ttl_s)
    try:
        client = SwarmClient(
            ClientConfig(
                session_id="s",
                client_id="client-0",
                token="token-0",
                tracker_url=runtime.tracker_url,
                origin_url=runtime.origin_url,
                chunks=None,
                p2p_enabled=False,
            ),
            config,
        )
        events = client.run()
        assert len(events) == 3
        assert client.target_chunks == 3
    finally:
        runtime.stop()


def test_swarm_client_uses_tracker_ttl_for_upload_store() -> None:
    runtime = start_local_runtime("127.0.0.1", chunks=1, qualities=1, ttl_s=7.5)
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
            SwarmAbrConfig(p2p_enabled=False, ttl_s=99.0, w_incentive=0.0),
        )
        client.run()
        assert client.abr_config.ttl_s == 7.5
        assert client.store.ttl_s == 7.5
    finally:
        runtime.stop()


def test_swarm_client_advertises_reachable_address_when_bound_to_all_interfaces() -> None:
    config = SwarmAbrConfig(p2p_enabled=False, w_incentive=0.0)
    runtime = start_local_runtime("127.0.0.1", chunks=1, qualities=1, ttl_s=config.ttl_s)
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
                upload_host="0.0.0.0",
            ),
            config,
        )
        client.run()
        snapshot = runtime.tracker_state.snapshot()
        candidates = snapshot["clients"][0]["candidates"]
        assert candidates[0]["ip"] == "127.0.0.1"
    finally:
        runtime.stop()


def test_run_loopback_clients_can_pin_upload_port_range(tmp_path) -> None:
    base_port = _unused_tcp_port_range(2)
    result = run_loopback_clients(
        clients=2,
        chunks=1,
        out_dir=tmp_path,
        p2p_enabled=False,
        upload_port=base_port,
        abr_config=SwarmAbrConfig(p2p_enabled=False, w_incentive=0.0),
    )
    assert len(result.events) == 2


def test_loopback_upload_port_helper_assigns_incrementing_ports() -> None:
    assert upload_port_for_client(0, 3) == 0
    assert upload_port_for_client(12100, 0) == 12100
    assert upload_port_for_client(12100, 2) == 12102


def test_swarm_client_uses_explicit_upload_port() -> None:
    port = _unused_tcp_port()
    config = SwarmAbrConfig(p2p_enabled=False, w_incentive=0.0)
    runtime = start_local_runtime("127.0.0.1", chunks=1, qualities=1, ttl_s=config.ttl_s)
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
                upload_port=port,
            ),
            config,
        )
        client.run()
        snapshot = runtime.tracker_state.snapshot()
        candidates = snapshot["clients"][0]["candidates"]
        assert candidates[0]["port"] == port
    finally:
        runtime.stop()


def test_swarm_client_background_heartbeat_keeps_tracker_registration_alive() -> None:
    runtime = start_local_runtime(
        "127.0.0.1",
        chunks=1,
        qualities=1,
        ttl_s=30.0,
        client_timeout_s=0.2,
        expire_interval_s=0.02,
    )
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
                stop_upload_on_finish=False,
            ),
            SwarmAbrConfig(p2p_enabled=False, w_incentive=0.0),
        )
        client._load_tracker_config()
        client._load_origin_manifest()
        client.upload.start()
        from swarm_abr.net.candidates import upload_candidate_for_url

        client.advertised_candidate = upload_candidate_for_url(runtime.tracker_url, client.upload.port, client.upload.host)
        client._register_with_tracker(reason="test")
        client._start_heartbeat_loop()
        time.sleep(0.5)
        snapshot = runtime.tracker_state.snapshot()
        assert [row["client_id"] for row in snapshot["clients"]] == ["client-0"]
    finally:
        client.close()
        runtime.stop()


def _unused_tcp_port() -> int:
    return _unused_tcp_port_range(1)


def _unused_tcp_port_range(count: int) -> int:
    for base_port in range(20000, 65000 - count):
        sockets = []
        try:
            for offset in range(count):
                sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
                sock.bind(("127.0.0.1", base_port + offset))
                sockets.append(sock)
            return base_port
        except OSError:
            for sock in sockets:
                sock.close()
            continue
        finally:
            for sock in sockets:
                sock.close()
    raise RuntimeError("could not find an unused TCP port range")
