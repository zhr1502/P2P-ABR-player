from swarm_abr.client.tracker_api import get_tracker_config
from swarm_abr.net.origin import fetch_origin_manifest
from swarm_abr.net.run_services import start_services


def test_start_services_runs_tracker_and_origin_with_shared_lifecycle(capsys) -> None:
    runtime = start_services(
        host="127.0.0.1",
        tracker_port=0,
        origin_port=0,
        ttl_s=13.0,
        chunks=1,
        qualities=1,
        base_size=123,
    )
    try:
        assert get_tracker_config(runtime.tracker_url)["ttl_s"] == 13.0
        manifest = fetch_origin_manifest(runtime.origin_url)
        assert manifest.chunk_sizes_bytes == [[123]]
    finally:
        runtime.stop()

    text = capsys.readouterr().out
    assert "tracker_start" in text
    assert "tracker_stop" in text
    assert "origin_start" in text
    assert "origin_manifest" in text
    assert "{" not in text


def test_start_services_exposes_all_m4s_chunks_when_unspecified(tmp_path) -> None:
    root = tmp_path / "video_server"
    (root / "video0").mkdir(parents=True)
    for number in range(1, 4):
        (root / "video0" / f"{number}.m4s").write_bytes(b"x" * number)

    runtime = start_services(
        host="127.0.0.1",
        tracker_port=0,
        origin_port=0,
        ttl_s=13.0,
        m4s_root=root,
    )
    try:
        manifest = fetch_origin_manifest(runtime.origin_url)
        assert len(manifest.chunk_sizes_bytes) == 3
    finally:
        runtime.stop()
