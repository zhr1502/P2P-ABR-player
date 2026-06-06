from swarm_abr.client.player import PlayerConfig, run_player
from swarm_abr.client.runner import start_local_runtime


def test_player_runs_from_minimal_config_and_uses_server_manifest(tmp_path) -> None:
    runtime = start_local_runtime("127.0.0.1", chunks=3, qualities=2, ttl_s=30.0)
    config_path = tmp_path / "player.yaml"
    out_dir = tmp_path / "out"
    config_path.write_text(
        "\n".join(
            [
                f"tracker_url: {runtime.tracker_url}",
                f"origin_url: {runtime.origin_url}",
                f"out_dir: {out_dir}",
                "session_id: movie-a",
                "client_id_prefix: viewer",
                "realtime: false",
                "log_level: error",
                "p2p_enabled: false",
                "abr:",
                "  w_incentive: 0.0",
            ]
        ),
        encoding="utf-8",
    )
    try:
        result = run_player(PlayerConfig.from_yaml(config_path))
    finally:
        runtime.stop()

    assert len(result.events) == 3
    assert result.events["client_label"].iloc[0] == "viewer-0"
    assert result.summary["offload_ratio"] == 0.0
    assert (out_dir / "events.csv").exists()
    assert (out_dir / "metrics.csv").exists()
    assert (out_dir / "summary.json").exists()
