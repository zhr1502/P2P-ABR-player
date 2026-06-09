import pytest

import swarm_abr.client.runner_netns as runner_netns
from swarm_abr.client.runner_netns import (
    NetnsTopology,
    build_cleanup_script,
    build_experiment_plan,
    build_parser,
    build_client_commands,
    build_runtime_commands,
    build_server_probe_commands,
    build_server_commands,
    build_service_probe_commands,
    bridge_netfilter_dry_run_note,
    client_network_profile,
    disable_bridge_netfilter,
    expand_client_network_mix,
    format_commands,
    order_client_network_profiles,
    parse_client_network_profiles,
    parse_start_delays_s,
    poisson_start_delays_s,
    restore_bridge_netfilter,
    run_experiment,
    topology_from_args,
)


def test_netns_runner_builds_unlocked_plan() -> None:
    topology = NetnsTopology(clients=2, chunks=3, stagger_s=4.0)
    rendered = format_commands(build_experiment_plan(topology))
    assert "flock" not in rendered
    assert "ip netns add abr-server" in rendered
    assert "ip link add abr-srvh type veth peer name abr-srvp" in rendered
    assert "ip link set dev abr-br0 type bridge stp_state 0 forward_delay 0" in rendered
    assert "ip netns add abr-client-0" in rendered
    assert "tc qdisc replace" in rendered
    assert "ip netns exec abr-server tc qdisc replace dev abr-srvp root netem" in rendered
    assert "ip netns exec abr-client-0 tc qdisc replace dev abr-v0p root netem" in rendered
    assert "ip netns exec abr-client-0" in rendered
    assert "http://10.88.0.1:9000/healthz" in rendered
    assert "# cleanup script" not in rendered
    assert "swarm-client-standalone" in rendered
    assert "ip netns exec abr-client-0 swarm-client-standalone" in rendered
    assert "ip netns exec abr-client-0 python -c" in rendered


def test_netns_runner_distinguishes_cdn_egress_and_client_upload_limits() -> None:
    topology = NetnsTopology(
        clients=1,
        chunks=3,
        client_upload_mbit=7,
        client_delay_ms=5,
        client_loss_pct=1.5,
        cdn_egress_mbit=33,
        cdn_delay_ms=10,
        cdn_loss_pct=0.25,
    )
    rendered = format_commands(build_experiment_plan(topology))
    assert (
        "ip netns exec abr-server tc qdisc replace dev abr-srvp root netem "
        "delay 10ms loss 0.25% rate 33mbit"
    ) in rendered
    assert (
        "ip netns exec abr-client-0 tc qdisc replace dev abr-v0p root netem "
        "delay 5ms loss 1.5% rate 7mbit"
    ) in rendered


def test_netns_runner_builds_builtin_mixed_client_profiles() -> None:
    topology = NetnsTopology(clients=24, chunks=3, client_profiles=expand_client_network_mix("mix-a", 24))
    rendered = format_commands(build_experiment_plan(topology))
    assert client_network_profile(topology, 0).label == "fast"
    assert client_network_profile(topology, 12).label == "slow"
    assert (
        "ip netns exec abr-client-0 tc qdisc replace dev abr-v0p root netem "
        "delay 10ms loss 0.0% rate 20mbit"
    ) in rendered
    assert (
        "ip netns exec abr-client-12 tc qdisc replace dev abr-v12p root netem "
        "delay 40ms loss 1.0% rate 3mbit"
    ) in rendered


def test_netns_runner_rejects_mixed_client_count_mismatch() -> None:
    with pytest.raises(ValueError, match="defines 24 clients"):
        expand_client_network_mix("mix-c", 23)


def test_netns_runner_parses_explicit_client_network_profiles() -> None:
    profiles = parse_client_network_profiles("fast:2x20mbit/10ms/0%,slow:1x3/40/1")
    assert [profile.label for profile in profiles] == ["fast", "fast", "slow"]
    assert [(profile.upload_mbit, profile.delay_ms, profile.loss_pct) for profile in profiles] == [
        (20, 10, 0.0),
        (20, 10, 0.0),
        (3, 40, 1.0),
    ]


def test_netns_runner_parses_client_network_mix_arg() -> None:
    args = build_parser().parse_args(["--dry-run", "--clients", "24", "--client-network-mix", "mix-b"])
    topology = topology_from_args(args)
    assert topology.client_profiles is not None
    counts = {profile.label: 0 for profile in topology.client_profiles}
    for profile in topology.client_profiles:
        counts[profile.label] += 1
    assert counts == {"fiber": 6, "home": 12, "weak_mobile": 6}


def test_netns_runner_can_shuffle_mixed_client_profiles() -> None:
    profiles = expand_client_network_mix("mix-a", 24)
    shuffled = order_client_network_profiles(profiles, "shuffle", seed=7)
    assert shuffled == order_client_network_profiles(profiles, "shuffle", seed=7)
    assert sorted(profile.label for profile in shuffled) == sorted(profile.label for profile in profiles)
    assert [profile.label for profile in shuffled] != [profile.label for profile in profiles]
    assert len({profile.label for profile in shuffled[:12]}) > 1


def test_netns_runner_parses_client_network_shuffle_arg() -> None:
    args = build_parser().parse_args(
        ["--dry-run", "--clients", "24", "--client-network-mix", "mix-c", "--client-network-shuffle"]
    )
    topology = topology_from_args(args)
    assert topology.client_network_order == "shuffle"
    assert topology.client_profiles is not None
    assert [profile.label for profile in topology.client_profiles] != [
        profile.label for profile in expand_client_network_mix("mix-c", 24)
    ]


def test_netns_runner_keeps_old_bottleneck_cli_alias() -> None:
    args = build_parser().parse_args(
        [
            "--dry-run",
            "--bottleneck-mbit",
            "9",
            "--delay-ms",
            "11",
            "--loss-pct",
            "0.5",
            "--cdn-egress-mbit",
            "44",
        ]
    )
    topology = topology_from_args(args)
    assert topology.client_upload_mbit == 9
    assert topology.client_delay_ms == 11
    assert topology.client_loss_pct == 0.5
    assert topology.cdn_egress_mbit == 44


def test_netns_runner_can_keep_bridge_netfilter() -> None:
    args = build_parser().parse_args(["--dry-run", "--keep-bridge-netfilter"])
    topology = topology_from_args(args)
    assert not topology.disable_bridge_netfilter
    assert bridge_netfilter_dry_run_note(topology) == "# bridge netfilter left unchanged"


def test_netns_runtime_commands_include_per_client_urls() -> None:
    commands = build_runtime_commands(NetnsTopology(clients=2, chunks=3))
    server_commands = build_server_commands(NetnsTopology(clients=2, chunks=3))
    client_commands = [command for command in commands if "swarm-client-standalone" in command]
    assert commands[:2] == server_commands
    assert len(client_commands) == 2
    assert "--tracker-url" in client_commands[0]
    assert "http://10.88.0.1:9000" in client_commands[0]
    assert "--origin-url" in client_commands[0]
    assert "http://10.88.0.1:9100" in client_commands[0]
    assert "--bitrates-kbps" not in client_commands[0]
    assert "--chunk-duration-s" not in client_commands[0]
    assert "--ttl-s" not in client_commands[0]
    assert "--log-level" in client_commands[0]
    assert "info" in client_commands[0]
    assert "--base-deadline-s" in client_commands[0]
    assert "2.0" in client_commands[0]
    assert "--realtime" in client_commands[0]
    assert "--upload-port" in client_commands[0]
    assert "0" in client_commands[0]


def test_netns_client_commands_can_use_explicit_start_delays() -> None:
    commands = build_client_commands(NetnsTopology(clients=3, chunks=3, start_delays_s=(0.0, 0.25, 2.5)))
    delays = [command[command.index("--start-delay-s") + 1] for command in commands]
    assert delays == ["0.0", "0.25", "2.5"]


def test_netns_runner_parses_poisson_arrivals_with_fixed_seed() -> None:
    args = build_parser().parse_args(
        [
            "--dry-run",
            "--clients",
            "4",
            "--arrival-process",
            "poisson",
            "--arrival-seed",
            "7",
            "--poisson-mean-interarrival-s",
            "1.5",
        ]
    )
    topology = topology_from_args(args)
    assert topology.start_delays_s == poisson_start_delays_s(4, 1.5, 7)
    assert topology.start_delays_s == pytest.approx((0.0, 0.5869723, 0.8322500, 2.4109934))


def test_netns_runner_explicit_start_delays_override_arrival_process() -> None:
    args = build_parser().parse_args(
        [
            "--dry-run",
            "--clients",
            "3",
            "--arrival-process",
            "poisson",
            "--start-delays-s",
            "0,2,3.5",
        ]
    )
    topology = topology_from_args(args)
    assert topology.start_delays_s == (0.0, 2.0, 3.5)


def test_netns_runner_rejects_wrong_number_of_start_delays() -> None:
    args = build_parser().parse_args(["--dry-run", "--clients", "3", "--start-delays-s", "0,1"])
    with pytest.raises(ValueError, match="length must match"):
        topology_from_args(args)


def test_parse_start_delays_rejects_negative_values() -> None:
    with pytest.raises(ValueError, match="non-negative"):
        parse_start_delays_s("0,-1")


def test_netns_client_commands_can_pin_upload_port() -> None:
    commands = build_client_commands(NetnsTopology(clients=2, chunks=3, upload_port=12000))
    assert len(commands) == 2
    for command in commands:
        upload_port_flag = command.index("--upload-port")
        assert command[upload_port_flag + 1] == "12000"


def test_netns_server_uses_real_default_bitrate_ladder() -> None:
    commands = build_server_commands(NetnsTopology(clients=1, chunks=3))
    tracker = commands[0]
    origin = commands[1]
    assert "--ttl-s" in tracker
    assert "30.0" in tracker
    assert "--client-timeout-s" in tracker
    assert "60.0" in tracker
    assert "--expire-interval-s" in tracker
    assert "1.0" in tracker
    assert "--log-level" in tracker
    assert "info" in tracker
    assert "--qualities" in origin
    assert "6" in origin
    assert "--bitrates-kbps" not in origin
    assert "--chunk-duration-s" in origin
    assert "4.0" in origin
    assert "--log-level" in origin
    assert "info" in origin
    assert "--log-file" not in tracker
    assert "--log-file" not in origin


def test_netns_runner_parses_origin_ladder_args(tmp_path) -> None:
    manifest = tmp_path / "manifest.json"
    manifest.write_text(
        '{"chunk_duration_s":2.0,"bitrates_kbps":[500,1000],"chunk_sizes_bytes":[[125000,250000]]}',
        encoding="utf-8",
    )
    args = build_parser().parse_args(["--dry-run", "--chunks", "1", "--origin-manifest", str(manifest)])
    topology = topology_from_args(args)
    rendered = format_commands(build_experiment_plan(topology))
    assert topology.bitrates_kbps == (500, 1000)
    assert topology.chunk_duration_s == 2.0
    assert f"--manifest {manifest}" in rendered
    assert "--bitrates-kbps 500,1000" not in rendered
    assert "--chunk-duration-s 2.0" in rendered
    client_command = next(command for command in build_client_commands(topology) if "swarm-client-standalone" in command)
    assert "--bitrates-kbps" not in client_command
    assert "--chunk-duration-s" not in client_command


def test_netns_runner_parses_origin_m4s_root(tmp_path) -> None:
    root = tmp_path / "video_server"
    (root / "video1").mkdir(parents=True)
    (root / "video2").mkdir(parents=True)
    (root / "video1" / "1.m4s").write_bytes(b"a" * 3)
    (root / "video2" / "1.m4s").write_bytes(b"b" * 5)
    (root / "Manifest.mpd").write_text(
        """<?xml version="1.0"?>
<MPD xmlns="urn:mpeg:dash:schema:mpd:2011"><Period><AdaptationSet>
<SegmentTemplate timescale="1000" duration="4000" startNumber="1"/>
<Representation id="video2" bandwidth="2000000"/>
<Representation id="video1" bandwidth="500000"/>
</AdaptationSet></Period></MPD>
""",
        encoding="utf-8",
    )
    args = build_parser().parse_args(["--dry-run", "--chunks", "1", "--origin-m4s-root", str(root)])
    topology = topology_from_args(args)
    rendered = format_commands(build_experiment_plan(topology))
    assert topology.bitrates_kbps == (500, 2000)
    assert f"--m4s-root {root}" in rendered
    assert "--bitrates-kbps 500,2000" not in rendered
    client_command = next(command for command in build_client_commands(topology) if "swarm-client-standalone" in command)
    assert "--bitrates-kbps" not in client_command


def test_netns_runner_uses_all_m4s_chunks_when_chunks_unspecified(tmp_path) -> None:
    root = tmp_path / "video_server"
    (root / "video1").mkdir(parents=True)
    for number in range(1, 4):
        (root / "video1" / f"{number}.m4s").write_bytes(b"x" * number)

    args = build_parser().parse_args(["--dry-run", "--origin-m4s-root", str(root)])
    topology = topology_from_args(args)
    origin_command = build_server_commands(topology)[1]
    client_command = build_client_commands(topology)[0]

    assert topology.chunks == 3
    assert "--chunks" in client_command
    assert "3" in client_command
    assert "--chunks" in origin_command
    assert "3" in origin_command


def test_netns_runner_passes_explicit_bitrate_override_to_origin() -> None:
    args = build_parser().parse_args(["--dry-run", "--chunks", "1", "--bitrates-kbps", "500,1000"])
    topology = topology_from_args(args)
    origin_command = build_server_commands(topology)[1]
    assert "--bitrates-kbps" in origin_command
    assert "500,1000" in origin_command
    client_command = build_client_commands(topology)[0]
    assert "--bitrates-kbps" not in client_command


def test_netns_client_commands_can_disable_realtime() -> None:
    commands = build_client_commands(NetnsTopology(clients=1, chunks=3, client_realtime=False))
    assert len(commands) == 1
    assert "--realtime" not in commands[0]


def test_netns_client_commands_can_disable_p2p() -> None:
    commands = build_client_commands(NetnsTopology(clients=2, chunks=3, disable_p2p=True))
    assert len(commands) == 2
    assert "--disable-p2p" in commands[0]
    assert "--disable-p2p" in commands[1]


def test_netns_runner_parses_disable_p2p() -> None:
    args = build_parser().parse_args(["--dry-run", "--disable-p2p"])
    topology = topology_from_args(args)
    assert topology.disable_p2p


def test_netns_runner_parses_base_deadline() -> None:
    args = build_parser().parse_args(["--dry-run", "--base-deadline-s", "0.8"])
    topology = topology_from_args(args)
    assert topology.base_deadline_s == 0.8
    client_command = build_client_commands(topology)[0]
    assert "--base-deadline-s" in client_command
    assert client_command[client_command.index("--base-deadline-s") + 1] == "0.8"


def test_netns_runner_parses_w_incentive() -> None:
    args = build_parser().parse_args(["--dry-run", "--w-incentive", "1.0"])
    topology = topology_from_args(args)
    assert topology.abr_w_incentive == 1.0
    client_command = build_client_commands(topology)[0]
    assert "--w-incentive" in client_command
    assert client_command[client_command.index("--w-incentive") + 1] == "1.0"


def test_netns_runner_parses_upload_port() -> None:
    args = build_parser().parse_args(["--dry-run", "--upload-port", "12000"])
    topology = topology_from_args(args)
    assert topology.upload_port == 12000


def test_netns_service_probe_commands_run_from_client_namespace() -> None:
    commands = build_service_probe_commands(NetnsTopology(clients=2, startup_timeout_s=8.0))
    rendered = format_commands(commands)
    assert "ip netns exec abr-client-0" in rendered
    assert "http://10.88.0.1:9000/healthz" in rendered
    assert "http://10.88.0.1:9100/manifest" in rendered
    assert "timeout=4.0" in rendered


def test_netns_server_probe_commands_run_from_server_namespace() -> None:
    commands = build_server_probe_commands(NetnsTopology(clients=2, startup_timeout_s=8.0))
    rendered = format_commands(commands)
    assert "ip netns exec abr-server" in rendered
    assert "http://10.88.0.1:9000/healthz" in rendered


def test_netns_cleanup_script_is_idempotent_shell() -> None:
    script = build_cleanup_script(NetnsTopology(clients=1))
    assert script.startswith("#!/usr/bin/env bash\nset +e\n")
    assert "ip netns del abr-client-0 >/dev/null 2>&1 || true" in script
    assert "ip link del abr-v0h >/dev/null 2>&1 || true" in script
    assert "ip netns del abr-server >/dev/null 2>&1 || true" in script
    assert "ip link del abr-br0 >/dev/null 2>&1 || true" in script


def test_netns_cleanup_only_uses_ip_requirement(monkeypatch) -> None:
    monkeypatch.setattr(runner_netns.shutil, "which", lambda name: "/bin/ip" if name == "ip" else None)
    monkeypatch.setattr(runner_netns.os, "geteuid", lambda: 0)
    cleaned = []
    monkeypatch.setattr(runner_netns, "cleanup", lambda topology: cleaned.append(topology))
    assert runner_netns.main(["--cleanup-only", "--clients", "1"]) == 0
    assert cleaned


def test_bridge_netfilter_disable_and_restore(tmp_path, monkeypatch) -> None:
    first = tmp_path / "bridge-nf-call-iptables"
    second = tmp_path / "bridge-nf-call-ip6tables"
    first.write_text("1\n", encoding="ascii")
    second.write_text("0\n", encoding="ascii")
    missing = tmp_path / "bridge-nf-call-arptables"
    monkeypatch.setattr(runner_netns, "BRIDGE_NETFILTER_PATHS", (first, second, missing))

    state = disable_bridge_netfilter()
    assert state.previous_values == {first: "1", second: "0"}
    assert first.read_text(encoding="ascii") == "0\n"
    assert second.read_text(encoding="ascii") == "0\n"

    restore_bridge_netfilter(state)
    assert first.read_text(encoding="ascii") == "1\n"
    assert second.read_text(encoding="ascii") == "0\n"


def test_netns_runner_supervises_long_lived_servers(monkeypatch, tmp_path) -> None:
    calls = []

    class FakeProcess:
        def __init__(self, name: str) -> None:
            self.name = name
            self.terminated = False

        def poll(self):
            return None if not self.terminated else -15

        def wait(self, timeout=None):
            if self.name.startswith("client"):
                return 0
            if self.terminated:
                return -15
            return None

        def terminate(self):
            self.terminated = True

        def kill(self):
            self.terminated = True

    def fake_start(command, log_dir=None):
        name = runner_netns._process_name(command)
        calls.append(("start", name))
        return runner_netns.ManagedProcess(name, command, FakeProcess(name))

    monkeypatch.setattr(runner_netns, "run_commands", lambda commands: calls.append(("setup", len(commands))))
    monkeypatch.setattr(runner_netns, "_start_process", fake_start)
    monkeypatch.setattr(runner_netns, "_wait_for_servers", lambda processes: calls.append(("servers-ready", len(processes))))
    monkeypatch.setattr(runner_netns, "_wait_for_services", lambda topology, processes: calls.append(("services-ready", len(processes))))
    monkeypatch.setattr(runner_netns, "cleanup", lambda topology: calls.append(("cleanup", topology.clients)))
    monkeypatch.setattr(
        runner_netns,
        "disable_bridge_netfilter",
        lambda: calls.append(("disable-bridge-netfilter", None)) or runner_netns.BridgeNetfilterState({}),
    )
    monkeypatch.setattr(runner_netns, "restore_bridge_netfilter", lambda state: calls.append(("restore-bridge-netfilter", state)))

    code = run_experiment(NetnsTopology(clients=2, chunks=1, out_dir=tmp_path))
    assert code == 0
    assert ("disable-bridge-netfilter", None) in calls
    assert any(call[0] == "setup" for call in calls)
    assert ("start", "tracker") in calls
    assert ("start", "origin") in calls
    assert ("servers-ready", 2) in calls
    assert ("services-ready", 2) in calls
    assert ("start", "client-0") in calls
    assert ("start", "client-1") in calls
    assert ("cleanup", 2) in calls
    assert any(call[0] == "restore-bridge-netfilter" for call in calls)


def test_netns_runner_cleans_up_on_keyboard_interrupt(monkeypatch, tmp_path) -> None:
    calls = []

    class FakeProcess:
        def poll(self):
            return None

        def wait(self, timeout=None):
            return 0

        def terminate(self):
            calls.append(("terminate", None))

        def kill(self):
            calls.append(("kill", None))

    def fake_wait_for_clients(_processes):
        raise KeyboardInterrupt

    monkeypatch.setattr(runner_netns, "run_commands", lambda commands: calls.append(("setup", len(commands))))
    monkeypatch.setattr(
        runner_netns,
        "_start_process",
        lambda command, log_dir=None: runner_netns.ManagedProcess(
            runner_netns._process_name(command),
            command,
            FakeProcess(),
        ),
    )
    monkeypatch.setattr(runner_netns, "_wait_for_servers", lambda processes: None)
    monkeypatch.setattr(runner_netns, "_wait_for_services", lambda topology, processes: None)
    monkeypatch.setattr(runner_netns, "_wait_for_clients", fake_wait_for_clients)
    monkeypatch.setattr(runner_netns, "cleanup", lambda topology: calls.append(("cleanup", topology.clients)))
    monkeypatch.setattr(runner_netns, "disable_bridge_netfilter", lambda: runner_netns.BridgeNetfilterState({}))
    monkeypatch.setattr(runner_netns, "restore_bridge_netfilter", lambda state: calls.append(("restore-bridge-netfilter", state)))

    assert run_experiment(NetnsTopology(clients=1, chunks=1, out_dir=tmp_path)) == 1
    assert ("cleanup", 1) in calls
    assert any(call[0] == "terminate" for call in calls)
    assert any(call[0] == "restore-bridge-netfilter" for call in calls)


def test_netns_service_wait_reports_server_namespace_failure(monkeypatch) -> None:
    class FakeProcess:
        def poll(self):
            return None

    class FakeCompleted:
        returncode = 1
        stderr = "connection timed out"

    monkeypatch.setattr(runner_netns.subprocess, "run", lambda *args, **kwargs: FakeCompleted())

    with pytest.raises(RuntimeError, match="inside abr-server"):
        runner_netns._wait_for_services(
            NetnsTopology(clients=1, startup_timeout_s=0.01),
            [runner_netns.ManagedProcess("tracker", ["tracker"], FakeProcess())],
        )


def test_netns_service_wait_reports_client_namespace_failure(monkeypatch) -> None:
    class FakeProcess:
        def poll(self):
            return None

    responses = [
        (0, ""),
        (0, ""),
        (1, "client timeout"),
        (1, "client timeout"),
    ]

    class FakeCompleted:
        def __init__(self, returncode, stderr) -> None:
            self.returncode = returncode
            self.stderr = stderr

    def fake_run(*args, **kwargs):
        if responses:
            returncode, stderr = responses.pop(0)
            return FakeCompleted(returncode, stderr)
        return FakeCompleted(1, "client timeout")

    monkeypatch.setattr(runner_netns.subprocess, "run", fake_run)

    with pytest.raises(RuntimeError, match="but not from abr-client-0"):
        runner_netns._wait_for_services(
            NetnsTopology(clients=1, startup_timeout_s=0.01),
            [runner_netns.ManagedProcess("tracker", ["tracker"], FakeProcess())],
        )


def test_netns_runner_reports_missing_system_tools(monkeypatch) -> None:
    monkeypatch.setattr(runner_netns.shutil, "which", lambda _: None)
    monkeypatch.setattr(runner_netns.os, "geteuid", lambda: 0)
    with pytest.raises(RuntimeError, match="missing required system tools"):
        runner_netns.check_netns_requirements()


def test_netns_runner_requires_root_when_tools_exist(monkeypatch) -> None:
    monkeypatch.setattr(runner_netns.shutil, "which", lambda name: f"/run/current-system/sw/bin/{name}")
    monkeypatch.setattr(runner_netns.os, "geteuid", lambda: 1000)
    with pytest.raises(PermissionError, match="requires root"):
        runner_netns.check_netns_requirements()
