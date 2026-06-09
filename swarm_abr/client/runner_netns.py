from __future__ import annotations

import argparse
import os
import random
import signal
import shutil
import subprocess
import sys
import time
from dataclasses import dataclass, field
from typing import BinaryIO
from pathlib import Path

import pandas as pd

from swarm_abr.constants import CHUNK_DURATION_S, VIDEO_BITRATES_KBPS
from swarm_abr.metrics import write_outputs
from swarm_abr.net.origin import parse_bitrates_kbps, resolve_origin_ladder
from swarm_abr.plotting import plot_timeseries


BRIDGE_NETFILTER_PATHS = (
    Path("/proc/sys/net/bridge/bridge-nf-call-iptables"),
    Path("/proc/sys/net/bridge/bridge-nf-call-ip6tables"),
    Path("/proc/sys/net/bridge/bridge-nf-call-arptables"),
)
TRACKER_COMMAND = "swarm-tracker"
ORIGIN_COMMAND = "swarm-origin"
CLIENT_COMMAND = "swarm-client-standalone"
PYTHON_COMMAND = "python"


@dataclass(frozen=True)
class ClientNetworkProfile:
    upload_mbit: int
    delay_ms: int
    loss_pct: float
    label: str = "custom"


CLIENT_NETWORK_MIX_SPECS: dict[str, tuple[tuple[str, int, int, int, float], ...]] = {
    "mix-a": (
        ("fast", 12, 20, 10, 0.0),
        ("slow", 12, 3, 40, 1.0),
    ),
    "mix-b": (
        ("fiber", 6, 30, 5, 0.0),
        ("home", 12, 10, 20, 0.3),
        ("weak_mobile", 6, 2, 60, 2.0),
    ),
    "mix-c": (
        ("normal", 21, 15, 15, 0.2),
        ("straggler", 3, 12, 100, 4.0),
    ),
    "mix-d": (
        ("delay_5ms", 6, 15, 5, 0.0),
        ("delay_20ms", 6, 15, 20, 0.0),
        ("delay_40ms", 6, 15, 40, 0.0),
        ("delay_80ms", 6, 15, 80, 0.0),
    ),
}


@dataclass(frozen=True)
class NetnsTopology:
    clients: int = 4
    chunks: int = 8
    stagger_s: float = 4.0
    out_dir: Path = Path("results/netns_client")
    bridge: str = "abr-br0"
    server_ns: str = "abr-server"
    server_veth_host: str = "abr-srvh"
    server_veth_peer: str = "abr-srvp"
    client_prefix: str = "abr-client"
    subnet_cidr: str = "10.88.0.0/24"
    server_ip: str = "10.88.0.1"
    tracker_port: int = 9000
    origin_port: int = 9100
    ttl_s: float = 30.0
    client_timeout_s: float = 60.0
    expire_interval_s: float = 1.0
    client_upload_mbit: int = 20
    client_delay_ms: int = 20
    client_loss_pct: float = 0.0
    client_profiles: tuple[ClientNetworkProfile, ...] | None = None
    client_network_order: str = "block"
    client_network_seed: int = 20260608
    cdn_egress_mbit: int = 100
    cdn_delay_ms: int = 0
    cdn_loss_pct: float = 0.0
    client_realtime: bool = True
    disable_p2p: bool = False
    base_deadline_s: float = 2.0
    abr_w_incentive: float | None = None
    abr_beta: float | None = None
    abr_eta_penalty: float | None = None
    upload_port: int = 0
    start_delays_s: tuple[float, ...] | None = None
    bitrates_kbps: tuple[int, ...] = tuple(VIDEO_BITRATES_KBPS)
    chunk_duration_s: float = CHUNK_DURATION_S
    origin_bitrates_override: tuple[int, ...] | None = None
    origin_manifest: Path | None = None
    origin_m4s_root: Path | None = None
    origin_base_size: int | None = None
    startup_timeout_s: float = 10.0
    disable_bridge_netfilter: bool = True
    log_level: str = "info"
    extra_client_args: tuple[str, ...] = field(default_factory=tuple)


@dataclass(frozen=True)
class BridgeNetfilterState:
    previous_values: dict[Path, str]


@dataclass
class ManagedProcess:
    name: str
    command: list[str]
    process: subprocess.Popen
    stdout_file: BinaryIO | None = None
    stderr_file: BinaryIO | None = None
    stdout_path: Path | None = None
    stderr_path: Path | None = None


def check_netns_requirements() -> None:
    missing = [tool for tool in ("ip", "tc") if shutil.which(tool) is None]
    if missing:
        raise RuntimeError(f"missing required system tools: {', '.join(missing)}")
    if os.geteuid() != 0:
        raise PermissionError("netns/tc runner requires root; use loopback client runner in this environment")


def check_cleanup_requirements() -> None:
    if shutil.which("ip") is None:
        raise RuntimeError("missing required system tools: ip")
    if os.geteuid() != 0:
        raise PermissionError("netns/tc cleanup requires root")


def disable_bridge_netfilter() -> BridgeNetfilterState:
    previous_values: dict[Path, str] = {}
    for path in BRIDGE_NETFILTER_PATHS:
        if not path.exists():
            continue
        try:
            previous = path.read_text(encoding="ascii").strip()
            previous_values[path] = previous
            if previous != "0":
                path.write_text("0\n", encoding="ascii")
        except OSError as exc:
            raise RuntimeError(f"failed to disable bridge netfilter at {path}: {exc}") from exc
    return BridgeNetfilterState(previous_values=previous_values)


def restore_bridge_netfilter(state: BridgeNetfilterState | None) -> None:
    if state is None:
        return
    for path, value in state.previous_values.items():
        if not path.exists():
            continue
        try:
            path.write_text(f"{value}\n", encoding="ascii")
        except OSError as exc:
            print(f"warning: failed to restore bridge netfilter at {path}: {exc}", file=sys.stderr)


def bridge_netfilter_dry_run_note(topology: NetnsTopology) -> str:
    if not topology.disable_bridge_netfilter:
        return "# bridge netfilter left unchanged"
    paths = " ".join(str(path) for path in BRIDGE_NETFILTER_PATHS)
    return f"# temporarily set bridge netfilter sysctls to 0 and restore on exit: {paths}"


def build_netns_commands(topology: NetnsTopology) -> list[list[str]]:
    commands: list[list[str]] = []
    commands.extend(
        [
            ["ip", "netns", "add", topology.server_ns],
            ["ip", "link", "add", topology.bridge, "type", "bridge"],
            ["ip", "link", "set", "dev", topology.bridge, "type", "bridge", "stp_state", "0", "forward_delay", "0"],
            ["ip", "link", "set", topology.bridge, "up"],
            [
                "ip",
                "link",
                "add",
                topology.server_veth_host,
                "type",
                "veth",
                "peer",
                "name",
                topology.server_veth_peer,
            ],
            ["ip", "link", "set", topology.server_veth_peer, "netns", topology.server_ns],
            ["ip", "link", "set", topology.server_veth_host, "master", topology.bridge],
            ["ip", "link", "set", topology.server_veth_host, "up"],
            [
                "ip",
                "netns",
                "exec",
                topology.server_ns,
                "ip",
                "addr",
                "add",
                topology.server_ip + "/24",
                "dev",
                topology.server_veth_peer,
            ],
            [
                "ip",
                "netns",
                "exec",
                topology.server_ns,
                "ip",
                "link",
                "set",
                topology.server_veth_peer,
                "up",
            ],
            ["ip", "netns", "exec", topology.server_ns, "ip", "link", "set", "lo", "up"],
            [
                "ip",
                "netns",
                "exec",
                topology.server_ns,
                "tc",
                "qdisc",
                "replace",
                "dev",
                topology.server_veth_peer,
                "root",
                "netem",
                "delay",
                f"{topology.cdn_delay_ms}ms",
                "loss",
                f"{topology.cdn_loss_pct}%",
                "rate",
                f"{topology.cdn_egress_mbit}mbit",
            ],
        ]
    )
    for idx in range(topology.clients):
        ns = f"{topology.client_prefix}-{idx}"
        v_host = f"abr-v{idx}h"
        v_peer = f"abr-v{idx}p"
        client_ip = f"10.88.0.{idx + 10}"
        profile = client_network_profile(topology, idx)
        commands.extend(
            [
                ["ip", "netns", "add", ns],
                ["ip", "link", "add", v_host, "type", "veth", "peer", "name", v_peer],
                ["ip", "link", "set", v_peer, "netns", ns],
                ["ip", "link", "set", v_host, "master", topology.bridge],
                ["ip", "link", "set", v_host, "up"],
                ["ip", "netns", "exec", ns, "ip", "addr", "add", client_ip + "/24", "dev", v_peer],
                ["ip", "netns", "exec", ns, "ip", "link", "set", v_peer, "up"],
                ["ip", "netns", "exec", ns, "ip", "link", "set", "lo", "up"],
                [
                    "ip",
                    "netns",
                    "exec",
                    ns,
                    "tc",
                    "qdisc",
                    "replace",
                    "dev",
                    v_peer,
                    "root",
                    "netem",
                    "delay",
                    f"{profile.delay_ms}ms",
                    "loss",
                    f"{profile.loss_pct}%",
                    "rate",
                    f"{profile.upload_mbit}mbit",
                ],
            ]
        )
    return commands


def client_network_profile(topology: NetnsTopology, idx: int) -> ClientNetworkProfile:
    if idx < 0 or idx >= topology.clients:
        raise IndexError("client index out of range")
    if topology.client_profiles is None:
        return ClientNetworkProfile(
            upload_mbit=topology.client_upload_mbit,
            delay_ms=topology.client_delay_ms,
            loss_pct=topology.client_loss_pct,
            label="uniform",
        )
    if len(topology.client_profiles) != topology.clients:
        raise ValueError("client_profiles length must match clients")
    return topology.client_profiles[idx]


def build_server_commands(topology: NetnsTopology) -> list[list[str]]:
    commands = [
        [
            "ip",
            "netns",
            "exec",
            topology.server_ns,
            TRACKER_COMMAND,
            "--host",
            topology.server_ip,
            "--port",
            str(topology.tracker_port),
            "--ttl-s",
            str(topology.ttl_s),
            "--client-timeout-s",
            str(topology.client_timeout_s),
            "--expire-interval-s",
            str(topology.expire_interval_s),
            "--log-level",
            topology.log_level,
        ],
        [
            "ip",
            "netns",
            "exec",
            topology.server_ns,
            ORIGIN_COMMAND,
            "--host",
            topology.server_ip,
            "--port",
            str(topology.origin_port),
            "--chunks",
            str(topology.chunks),
            "--qualities",
            str(len(topology.bitrates_kbps)),
            "--chunk-duration-s",
            str(topology.chunk_duration_s),
            "--log-level",
            topology.log_level,
        ],
    ]
    origin_command = commands[-1]
    if topology.origin_manifest is not None:
        origin_command.extend(["--manifest", str(topology.origin_manifest)])
    if topology.origin_m4s_root is not None:
        origin_command.extend(["--m4s-root", str(topology.origin_m4s_root)])
    elif topology.origin_base_size is not None:
        origin_command.extend(["--base-size", str(topology.origin_base_size)])
    if topology.origin_bitrates_override is not None:
        origin_command.extend(["--bitrates-kbps", _format_bitrates(topology.origin_bitrates_override)])
    return commands


def build_client_commands(topology: NetnsTopology) -> list[list[str]]:
    tracker_url = f"http://{topology.server_ip}:{topology.tracker_port}"
    origin_url = f"http://{topology.server_ip}:{topology.origin_port}"
    commands: list[list[str]] = []
    for idx in range(topology.clients):
        ns = f"{topology.client_prefix}-{idx}"
        client_ip = f"10.88.0.{idx + 10}"
        command = [
            "ip",
            "netns",
            "exec",
            ns,
            CLIENT_COMMAND,
            "--session-id",
            "netns-run",
            "--client-id",
            f"client-{idx}",
            "--token",
            f"token-{idx}",
            "--tracker-url",
            tracker_url,
            "--origin-url",
            origin_url,
            "--chunks",
            str(topology.chunks),
            "--start-delay-s",
            str(_client_start_delay_s(topology, idx)),
            "--upload-host",
            client_ip,
            "--upload-port",
            str(topology.upload_port),
            "--out-dir",
            str(topology.out_dir / f"client-{idx}"),
            "--base-deadline-s",
            str(topology.base_deadline_s),
            "--log-level",
            topology.log_level,
        ]
        if topology.client_realtime:
            command.append("--realtime")
        if topology.disable_p2p:
            command.append("--disable-p2p")
        if topology.abr_w_incentive is not None:
            command.extend(["--w-incentive", str(topology.abr_w_incentive)])
        if topology.abr_beta is not None:
            command.extend(["--beta", str(topology.abr_beta)])
        if topology.abr_eta_penalty is not None:
            command.extend(["--eta-penalty", str(topology.abr_eta_penalty)])
        command.extend(topology.extra_client_args)
        commands.append(command)
    return commands


def _client_start_delay_s(topology: NetnsTopology, idx: int) -> float:
    if topology.start_delays_s is None:
        return idx * topology.stagger_s
    if len(topology.start_delays_s) != topology.clients:
        raise ValueError("start_delays_s length must match clients")
    delay_s = topology.start_delays_s[idx]
    if delay_s < 0:
        raise ValueError("start delays must be non-negative")
    return delay_s


def build_runtime_commands(topology: NetnsTopology) -> list[list[str]]:
    return [*build_server_commands(topology), *build_client_commands(topology)]


def build_service_probe_commands(topology: NetnsTopology) -> list[list[str]]:
    probe_ns = _probe_namespace(topology)
    return _build_probe_commands(topology, probe_ns)


def build_server_probe_commands(topology: NetnsTopology) -> list[list[str]]:
    return _build_probe_commands(topology, topology.server_ns)


def _build_probe_commands(topology: NetnsTopology, namespace: str) -> list[list[str]]:
    tracker_url = f"http://{topology.server_ip}:{topology.tracker_port}/healthz"
    origin_url = f"http://{topology.server_ip}:{topology.origin_port}/manifest"
    timeout_s = _service_probe_timeout_s(topology)
    return [
        _python_urlopen_command(namespace, tracker_url, timeout_s),
        _python_urlopen_command(namespace, origin_url, timeout_s),
    ]


def _probe_namespace(topology: NetnsTopology) -> str:
    if topology.clients > 0:
        return f"{topology.client_prefix}-0"
    return topology.server_ns


def _service_probe_timeout_s(topology: NetnsTopology) -> float:
    return max(1.0, min(5.0, topology.startup_timeout_s / 2.0))


def _python_urlopen_command(namespace: str, url: str, timeout_s: float) -> list[str]:
    return [
        "ip",
        "netns",
        "exec",
        namespace,
        PYTHON_COMMAND,
        "-c",
        f"from urllib.request import urlopen; urlopen({url!r}, timeout={timeout_s!r}).read()",
    ]


def build_cleanup_script(topology: NetnsTopology) -> str:
    lines = ["#!/usr/bin/env bash", "set +e"]
    for command in build_cleanup_commands(topology):
        lines.append(" ".join(command) + " >/dev/null 2>&1 || true")
    return "\n".join(lines) + "\n"


def write_cleanup_script(topology: NetnsTopology) -> Path:
    topology.out_dir.mkdir(parents=True, exist_ok=True)
    path = topology.out_dir / "cleanup_netns.sh"
    path.write_text(build_cleanup_script(topology), encoding="utf-8")
    path.chmod(0o755)
    return path


def _process_name(command: list[str]) -> str:
    if TRACKER_COMMAND in command:
        return "tracker"
    if ORIGIN_COMMAND in command:
        return "origin"
    if CLIENT_COMMAND in command:
        try:
            return command[command.index("--client-id") + 1]
        except (ValueError, IndexError):
            return "client"
    return command[0]


def _start_process(
    command: list[str],
    log_dir: Path | None = None,
) -> ManagedProcess:
    name = _process_name(command)
    stdout_file: BinaryIO | None = None
    stderr_file: BinaryIO | None = None
    stdout_path: Path | None = None
    stderr_path: Path | None = None
    try:
        if log_dir is not None:
            log_dir.mkdir(parents=True, exist_ok=True)
            stdout_path = log_dir / f"{name}.stdout.log"
            stderr_path = log_dir / f"{name}.stderr.log"
            stdout_file = stdout_path.open("ab")
            stderr_file = stderr_path.open("ab")
        process = subprocess.Popen(command, stdout=stdout_file, stderr=stderr_file)
    except Exception:
        if stdout_file is not None:
            stdout_file.close()
        if stderr_file is not None:
            stderr_file.close()
        raise
    return ManagedProcess(
        name=name,
        command=command,
        process=process,
        stdout_file=stdout_file,
        stderr_file=stderr_file,
        stdout_path=stdout_path,
        stderr_path=stderr_path,
    )


def _terminate_processes(processes: list[ManagedProcess], timeout_s: float = 5.0) -> None:
    for managed in processes:
        if managed.process.poll() is None:
            managed.process.terminate()
    deadline = time.monotonic() + timeout_s
    for managed in processes:
        remaining = max(deadline - time.monotonic(), 0.0)
        if managed.process.poll() is None:
            try:
                managed.process.wait(timeout=remaining)
            except subprocess.TimeoutExpired:
                managed.process.kill()
    for managed in processes:
        if managed.process.poll() is None:
            managed.process.wait(timeout=1.0)
    for managed in processes:
        if managed.stdout_file is not None and not managed.stdout_file.closed:
            managed.stdout_file.close()
        if managed.stderr_file is not None and not managed.stderr_file.closed:
            managed.stderr_file.close()


def run_experiment(topology: NetnsTopology) -> int:
    setup_started = False
    bridge_netfilter_state: BridgeNetfilterState | None = None
    managed_processes: list[ManagedProcess] = []
    previous_handlers: dict[int, signal.Handlers] = {}
    interrupted = False

    def _handle_signal(signum: int, _frame: object) -> None:
        nonlocal interrupted
        interrupted = True
        print(f"received signal {signum}; stopping netns experiment and cleaning up", file=sys.stderr)
        _terminate_processes(managed_processes)
        if setup_started:
            cleanup(topology)
        raise KeyboardInterrupt

    for signum in (signal.SIGINT, signal.SIGTERM):
        previous_handlers[signum] = signal.getsignal(signum)
        signal.signal(signum, _handle_signal)

    try:
        cleanup_script = write_cleanup_script(topology)
        print(f"cleanup script: {cleanup_script}", file=sys.stderr)
        if topology.disable_bridge_netfilter:
            bridge_netfilter_state = disable_bridge_netfilter()
            if bridge_netfilter_state.previous_values:
                print("temporarily disabled bridge netfilter sysctls", file=sys.stderr)
        setup_started = True
        run_commands(build_netns_commands(topology))

        log_dir = topology.out_dir / "logs"
        server_processes = [
            _start_process(command, log_dir=log_dir)
            for command in build_server_commands(topology)
        ]
        managed_processes.extend(server_processes)
        _wait_for_servers(server_processes)
        _wait_for_services(topology, server_processes)

        client_processes = [
            _start_process(command, log_dir=log_dir)
            for command in build_client_commands(topology)
        ]
        managed_processes.extend(client_processes)
        failures = _wait_for_clients(client_processes)
        if not failures:
            write_combined_outputs(topology)
        return 1 if failures else 0
    except KeyboardInterrupt:
        return 130 if interrupted else 1
    finally:
        _terminate_processes(managed_processes)
        if setup_started:
            cleanup(topology)
        restore_bridge_netfilter(bridge_netfilter_state)
        for signum, handler in previous_handlers.items():
            signal.signal(signum, handler)


def _wait_for_servers(processes: list[ManagedProcess], startup_s: float = 1.0) -> None:
    deadline = time.monotonic() + startup_s
    while time.monotonic() < deadline:
        for managed in processes:
            returncode = managed.process.poll()
            if returncode is not None:
                raise RuntimeError(f"{managed.name} exited during startup with code {returncode}")
        time.sleep(0.05)


def _wait_for_services(topology: NetnsTopology, processes: list[ManagedProcess]) -> None:
    deadline = time.monotonic() + topology.startup_timeout_s
    probe_ns = _probe_namespace(topology)
    server_probe_commands = build_server_probe_commands(topology)
    client_probe_commands = build_service_probe_commands(topology)
    server_ready = False
    server_last_error = "server namespace probes did not run"
    client_last_error = "client namespace probes did not run"
    while time.monotonic() < deadline:
        for managed in processes:
            returncode = managed.process.poll()
            if returncode is not None:
                raise RuntimeError(
                    f"{managed.name} exited before services became reachable with code {returncode}. "
                    f"{_process_log_hint(processes)}"
                )

        if not server_ready:
            server_ready, server_last_error = _run_probe_commands(topology, server_probe_commands)
            if not server_ready:
                time.sleep(0.2)
                continue

        client_ready, client_last_error = _run_probe_commands(topology, client_probe_commands)
        if client_ready:
            return
        time.sleep(0.2)

    if not server_ready:
        raise RuntimeError(
            "tracker/origin did not become reachable inside "
            f"{topology.server_ns} within {topology.startup_timeout_s:.1f}s; "
            f"last probe: {server_last_error}. {_process_log_hint(processes)}"
        )
    raise RuntimeError(
        "tracker/origin is reachable inside "
        f"{topology.server_ns}, but not from {probe_ns} within {topology.startup_timeout_s:.1f}s; "
        f"last client probe: {client_last_error}. This usually means bridge/veth forwarding, "
        "ARP, firewall, or bridge netfilter is blocking client-to-server traffic. "
        f"{_process_log_hint(processes)}"
    )


def _run_probe_commands(topology: NetnsTopology, commands: list[list[str]]) -> tuple[bool, str]:
    last_error = "probes did not run"
    for command in commands:
        try:
            result = subprocess.run(
                command,
                check=False,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.PIPE,
                text=True,
                timeout=_service_probe_timeout_s(topology) + 1.0,
            )
        except subprocess.TimeoutExpired:
            last_error = f"{' '.join(command)} timed out"
            return False, last_error
        if result.returncode != 0:
            stderr = result.stderr.strip()
            last_error = f"{' '.join(command)} exited {result.returncode}: {stderr}"
            return False, last_error
    return True, "ok"


def _process_log_hint(processes: list[ManagedProcess]) -> str:
    paths = []
    for managed in processes:
        if managed.stderr_path is not None:
            paths.append(f"{managed.name} stderr={managed.stderr_path}")
        if managed.stdout_path is not None:
            paths.append(f"{managed.name} stdout={managed.stdout_path}")
    if not paths:
        return "no process log files configured"
    return "logs: " + ", ".join(paths)


def _wait_for_clients(processes: list[ManagedProcess]) -> int:
    failures = 0
    for managed in processes:
        returncode = managed.process.wait()
        if returncode != 0:
            failures += 1
            print(f"{managed.name} exited with code {returncode}", file=sys.stderr)
    return failures


def cleanup(topology: NetnsTopology) -> None:
    for command in build_cleanup_commands(topology):
        subprocess.run(command, check=False, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)


def build_cleanup_commands(topology: NetnsTopology) -> list[list[str]]:
    commands: list[list[str]] = []
    for idx in range(topology.clients):
        commands.extend(
            [
                ["ip", "netns", "del", f"{topology.client_prefix}-{idx}"],
                ["ip", "link", "del", f"abr-v{idx}h"],
                ["ip", "link", "del", f"abr-v{idx}p"],
            ]
        )
    commands.extend(
        [
            ["ip", "netns", "del", topology.server_ns],
            ["ip", "link", "del", topology.server_veth_host],
            ["ip", "link", "del", topology.server_veth_peer],
            ["ip", "link", "del", topology.bridge],
        ]
    )
    return commands


def write_combined_outputs(topology: NetnsTopology) -> None:
    frames: list[pd.DataFrame] = []
    for idx in range(topology.clients):
        events_path = topology.out_dir / f"client-{idx}" / "events.csv"
        if not events_path.is_file():
            continue
        frame = pd.read_csv(events_path)
        frame["client_profile"] = client_network_profile(topology, idx).label
        frames.append(frame)
    if not frames:
        return
    events = pd.concat(frames, ignore_index=True)
    sort_columns = [column for column in ("timestamp_s", "client_id", "chunk_id") if column in events]
    if sort_columns:
        events = events.sort_values(sort_columns)
    write_outputs(events, topology.out_dir)
    plot_timeseries(events, topology.out_dir / "plots")
    write_client_network_profiles(topology)


def write_client_network_profiles(topology: NetnsTopology) -> Path:
    topology.out_dir.mkdir(parents=True, exist_ok=True)
    rows = []
    for idx in range(topology.clients):
        profile = client_network_profile(topology, idx)
        rows.append(
            {
                "client_id": f"client-{idx}",
                "profile": profile.label,
                "upload_mbit": profile.upload_mbit,
                "delay_ms": profile.delay_ms,
                "loss_pct": profile.loss_pct,
            }
        )
    path = topology.out_dir / "client_network_profiles.csv"
    pd.DataFrame(rows).to_csv(path, index=False)
    return path


def build_experiment_plan(topology: NetnsTopology) -> list[list[str]]:
    return [
        *build_netns_commands(topology),
        *build_server_commands(topology),
        *build_server_probe_commands(topology),
        *build_service_probe_commands(topology),
        *build_client_commands(topology),
        *build_cleanup_commands(topology),
    ]


def format_commands(commands: list[list[str]]) -> str:
    return "\n".join(" ".join(command) for command in commands)


def _format_bitrates(bitrates_kbps: tuple[int, ...] | list[int]) -> str:
    return ",".join(str(bitrate) for bitrate in bitrates_kbps)


def expand_client_network_mix(name: str, clients: int) -> tuple[ClientNetworkProfile, ...]:
    key = _normalize_mix_name(name)
    if key not in CLIENT_NETWORK_MIX_SPECS:
        raise ValueError(f"unknown client network mix: {name}")
    profiles: list[ClientNetworkProfile] = []
    for label, count, upload_mbit, delay_ms, loss_pct in CLIENT_NETWORK_MIX_SPECS[key]:
        profiles.extend(
            ClientNetworkProfile(
                upload_mbit=upload_mbit,
                delay_ms=delay_ms,
                loss_pct=loss_pct,
                label=label,
            )
            for _ in range(count)
        )
    if len(profiles) != clients:
        raise ValueError(f"--client-network-mix {key} defines {len(profiles)} clients; got --clients {clients}")
    return tuple(profiles)


def order_client_network_profiles(
    profiles: tuple[ClientNetworkProfile, ...],
    order: str,
    seed: int,
) -> tuple[ClientNetworkProfile, ...]:
    normalized = order.strip().lower()
    if normalized == "block":
        return profiles
    if normalized != "shuffle":
        raise ValueError("--client-network-order must be block or shuffle")
    shuffled = list(profiles)
    random.Random(seed).shuffle(shuffled)
    return tuple(shuffled)


def parse_client_network_profiles(value: str) -> tuple[ClientNetworkProfile, ...]:
    profiles: list[ClientNetworkProfile] = []
    for raw_group in value.replace(";", ",").split(","):
        group = raw_group.strip()
        if not group:
            continue
        label = "custom"
        if ":" in group:
            raw_label, group = group.split(":", 1)
            label = raw_label.strip() or label
        count = 1
        if "x" in group:
            raw_count, group = group.split("x", 1)
            count = int(raw_count.strip())
            if count <= 0:
                raise ValueError("client network profile counts must be positive")
        upload, delay, loss = _parse_client_network_triplet(group)
        profiles.extend(ClientNetworkProfile(upload, delay, loss, label=label) for _ in range(count))
    if not profiles:
        raise ValueError("--client-network-profiles must contain at least one profile")
    return tuple(profiles)


def _parse_client_network_triplet(value: str) -> tuple[int, int, float]:
    parts = [part.strip() for part in value.split("/")]
    if len(parts) != 3:
        raise ValueError("client network profiles must use upload_mbit/delay_ms/loss_pct")
    upload_mbit = _parse_int_with_suffix(parts[0], "mbit", "upload rate")
    delay_ms = _parse_int_with_suffix(parts[1], "ms", "delay")
    loss_pct = _parse_float_with_suffix(parts[2], "%", "loss")
    if upload_mbit <= 0:
        raise ValueError("client upload rates must be positive")
    if delay_ms < 0:
        raise ValueError("client delays must be non-negative")
    if loss_pct < 0:
        raise ValueError("client loss percentages must be non-negative")
    return upload_mbit, delay_ms, loss_pct


def _parse_int_with_suffix(value: str, suffix: str, label: str) -> int:
    normalized = value.strip().lower()
    if normalized.endswith(suffix):
        normalized = normalized[: -len(suffix)]
    try:
        return int(normalized)
    except ValueError as exc:
        raise ValueError(f"invalid {label}: {value}") from exc


def _parse_float_with_suffix(value: str, suffix: str, label: str) -> float:
    normalized = value.strip().lower()
    if normalized.endswith(suffix):
        normalized = normalized[: -len(suffix)]
    try:
        return float(normalized)
    except ValueError as exc:
        raise ValueError(f"invalid {label}: {value}") from exc


def _normalize_mix_name(name: str) -> str:
    normalized = name.strip().lower().replace("_", "-")
    if normalized in {"a", "mixa"}:
        return "mix-a"
    if normalized in {"b", "mixb"}:
        return "mix-b"
    if normalized in {"c", "mixc"}:
        return "mix-c"
    if normalized in {"d", "mixd"}:
        return "mix-d"
    return normalized


def parse_start_delays_s(value: str) -> tuple[float, ...]:
    delays: list[float] = []
    for raw in value.split(","):
        item = raw.strip()
        if not item:
            continue
        delay = float(item)
        if delay < 0:
            raise ValueError("--start-delays-s values must be non-negative")
        delays.append(delay)
    if not delays:
        raise ValueError("--start-delays-s must contain at least one value")
    return tuple(delays)


def poisson_start_delays_s(clients: int, mean_interarrival_s: float, seed: int) -> tuple[float, ...]:
    if clients <= 0:
        raise ValueError("clients must be positive")
    if mean_interarrival_s <= 0:
        raise ValueError("mean interarrival time must be positive")
    rng = random.Random(seed)
    delays = [0.0]
    current_s = 0.0
    rate = 1.0 / mean_interarrival_s
    for _ in range(1, clients):
        current_s += rng.expovariate(rate)
        delays.append(current_s)
    return tuple(delays)


def run_commands(commands: list[list[str]]) -> None:
    for command in commands:
        subprocess.run(command, check=True)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Build or run a netns/tc Swarm-ABR client experiment plan.")
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--cleanup-only", action="store_true", help="delete the namespaces and bridge for this topology, then exit")
    parser.add_argument("--clients", type=int, default=4)
    parser.add_argument("--chunks", type=int, help="number of chunks to run; defaults to origin manifest length or 8 synthetic chunks")
    parser.add_argument("--stagger-s", type=float, default=4.0)
    parser.add_argument(
        "--arrival-process",
        choices=["stagger", "poisson"],
        default="stagger",
        help="client arrival process; stagger uses idx * --stagger-s, poisson uses exponential inter-arrivals",
    )
    parser.add_argument("--arrival-seed", type=int, default=20260607, help="fixed seed for Poisson client arrivals")
    parser.add_argument(
        "--poisson-mean-interarrival-s",
        type=float,
        default=1.0,
        help="mean inter-arrival time for --arrival-process poisson",
    )
    parser.add_argument(
        "--start-delays-s",
        help="comma-separated explicit per-client start delays; overrides --arrival-process",
    )
    parser.add_argument("--out-dir", type=Path, default=Path("results/netns_client"))
    parser.add_argument(
        "--startup-timeout-s",
        type=float,
        default=10.0,
        help="seconds to wait until tracker/origin are reachable from a client namespace",
    )
    parser.add_argument(
        "--no-client-realtime",
        action="store_true",
        help="do not pass --realtime to swarm-client-standalone commands",
    )
    parser.add_argument("--disable-p2p", action="store_true", help="run all clients in CDN-only mode")
    parser.add_argument("--base-deadline-s", type=float, default=2.0, help="base P2P deadline passed to each client")
    parser.add_argument(
        "--w-incentive",
        type=float,
        default=None,
        help="override ABR P2P incentive W for every client",
    )
    parser.add_argument(
        "--beta",
        type=float,
        default=None,
        help="override ABR beta (eta capacity-shortfall scaler) for every client; naive_p2p uses 0",
    )
    parser.add_argument(
        "--eta-penalty",
        type=float,
        default=None,
        help="override ABR eta_penalty (constant P2P tax) for every client; naive_p2p uses 0",
    )
    parser.add_argument("--upload-port", type=int, default=0, help="TCP upload port inside each client namespace; 0 uses an ephemeral port")
    parser.add_argument("--qualities", type=int, help="number of quality levels to expose from the origin ladder")
    parser.add_argument("--bitrates-kbps", help="comma-separated bitrate ladder for origin bytes and client labels")
    parser.add_argument("--chunk-duration-s", type=float, default=CHUNK_DURATION_S)
    parser.add_argument("--ttl-s", type=float, default=30.0, help="tracker chunk TTL advertised to clients")
    parser.add_argument("--client-timeout-s", type=float, default=60.0, help="tracker heartbeat timeout for clients")
    parser.add_argument("--expire-interval-s", type=float, default=1.0, help="tracker background expiration interval")
    parser.add_argument("--origin-manifest", type=Path, help="JSON/YAML/DASH/HLS manifest for synthetic origin sizes")
    parser.add_argument("--origin-m4s-root", type=Path, help="directory containing Manifest.mpd/manifest.json and video*/N.m4s")
    parser.add_argument("--origin-base-size", type=int, help="use old linear origin sizes instead of bitrate sizing")
    parser.add_argument(
        "--keep-bridge-netfilter",
        action="store_true",
        help="do not temporarily set bridge-nf-call-* sysctls to 0 during the experiment",
    )
    parser.add_argument(
        "--client-upload-mbit",
        "--bottleneck-mbit",
        dest="client_upload_mbit",
        type=int,
        default=20,
        help="client namespace egress rate, i.e. peer upload capacity; --bottleneck-mbit is kept as an alias",
    )
    parser.add_argument(
        "--client-delay-ms",
        "--delay-ms",
        dest="client_delay_ms",
        type=int,
        default=20,
        help="client namespace egress delay; --delay-ms is kept as an alias",
    )
    parser.add_argument(
        "--client-loss-pct",
        "--loss-pct",
        dest="client_loss_pct",
        type=float,
        default=0.0,
        help="client namespace egress loss percentage; --loss-pct is kept as an alias",
    )
    parser.add_argument(
        "--client-network-mix",
        choices=sorted(CLIENT_NETWORK_MIX_SPECS),
        help="built-in per-client network mix; mix-a/mix-b use video_sizes, mix-c/mix-d use pensieve",
    )
    parser.add_argument(
        "--client-network-profiles",
        help=(
            "explicit per-client upload/delay/loss profiles, e.g. "
            "'fast:12x20mbit/10ms/0%,slow:12x3mbit/40ms/1%'"
        ),
    )
    parser.add_argument(
        "--client-network-order",
        choices=["block", "shuffle"],
        default="block",
        help="how to assign expanded client network profiles to client ids",
    )
    parser.add_argument(
        "--client-network-shuffle",
        action="store_true",
        help="alias for --client-network-order shuffle",
    )
    parser.add_argument(
        "--client-network-seed",
        type=int,
        default=20260608,
        help="fixed seed used when --client-network-order shuffle is enabled",
    )
    parser.add_argument("--cdn-egress-mbit", type=int, default=100, help="server namespace egress rate for CDN/origin bytes")
    parser.add_argument("--cdn-delay-ms", type=int, default=0, help="server namespace egress delay for CDN/origin bytes")
    parser.add_argument("--cdn-loss-pct", type=float, default=0.0, help="server namespace egress loss percentage")
    parser.add_argument("--log-level", choices=["debug", "info", "warning", "error"], default="info")
    return parser


def topology_from_args(args: argparse.Namespace) -> NetnsTopology:
    if args.clients <= 0:
        raise ValueError("--clients must be positive")
    if args.origin_manifest is not None and args.origin_m4s_root is not None:
        raise ValueError("--origin-manifest and --origin-m4s-root are mutually exclusive")
    if args.upload_port < 0 or args.upload_port > 65535:
        raise ValueError("--upload-port must be in 0..65535")
    if args.base_deadline_s <= 0:
        raise ValueError("--base-deadline-s must be positive")
    start_delays_s: tuple[float, ...] | None = None
    if args.start_delays_s:
        start_delays_s = parse_start_delays_s(args.start_delays_s)
        if len(start_delays_s) != args.clients:
            raise ValueError("--start-delays-s length must match --clients")
    elif args.arrival_process == "poisson":
        start_delays_s = poisson_start_delays_s(
            args.clients,
            args.poisson_mean_interarrival_s,
            args.arrival_seed,
        )
    client_profiles: tuple[ClientNetworkProfile, ...] | None = None
    network_order = "shuffle" if args.client_network_shuffle else args.client_network_order
    if args.client_network_profiles:
        client_profiles = parse_client_network_profiles(args.client_network_profiles)
        if len(client_profiles) != args.clients:
            raise ValueError("--client-network-profiles length must match --clients")
    elif args.client_network_mix:
        client_profiles = expand_client_network_mix(args.client_network_mix, args.clients)
    if client_profiles is not None:
        client_profiles = order_client_network_profiles(client_profiles, network_order, args.client_network_seed)
    requested_bitrates = parse_bitrates_kbps(args.bitrates_kbps) if args.bitrates_kbps else None
    origin_uses_m4s = args.origin_m4s_root is not None or (
        args.origin_manifest is not None and args.origin_manifest.is_dir()
    )
    origin_ladder = resolve_origin_ladder(
        num_chunks=args.chunks,
        qualities=args.qualities,
        base_size=args.origin_base_size,
        bitrates_kbps=requested_bitrates if requested_bitrates is not None or not origin_uses_m4s else None,
        chunk_duration_s=args.chunk_duration_s,
        manifest=args.origin_manifest,
        m4s_root=args.origin_m4s_root,
    )
    return NetnsTopology(
        clients=args.clients,
        chunks=len(origin_ladder.chunk_sizes_bytes),
        stagger_s=args.stagger_s,
        out_dir=args.out_dir,
        client_upload_mbit=args.client_upload_mbit,
        client_delay_ms=args.client_delay_ms,
        client_loss_pct=args.client_loss_pct,
        client_profiles=client_profiles,
        client_network_order=network_order,
        client_network_seed=args.client_network_seed,
        cdn_egress_mbit=args.cdn_egress_mbit,
        cdn_delay_ms=args.cdn_delay_ms,
        cdn_loss_pct=args.cdn_loss_pct,
        ttl_s=args.ttl_s,
        client_timeout_s=args.client_timeout_s,
        expire_interval_s=args.expire_interval_s,
        client_realtime=not args.no_client_realtime,
        disable_p2p=args.disable_p2p,
        base_deadline_s=args.base_deadline_s,
        abr_w_incentive=args.w_incentive,
        abr_beta=args.beta,
        abr_eta_penalty=args.eta_penalty,
        upload_port=args.upload_port,
        start_delays_s=start_delays_s,
        bitrates_kbps=tuple(origin_ladder.bitrates_kbps),
        chunk_duration_s=origin_ladder.chunk_duration_s,
        origin_bitrates_override=tuple(requested_bitrates) if requested_bitrates is not None else None,
        origin_manifest=args.origin_manifest,
        origin_m4s_root=args.origin_m4s_root,
        origin_base_size=args.origin_base_size,
        startup_timeout_s=args.startup_timeout_s,
        disable_bridge_netfilter=not args.keep_bridge_netfilter,
        log_level=args.log_level,
    )


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    topology = topology_from_args(args)
    plan = build_experiment_plan(topology)
    if args.dry_run:
        write_client_network_profiles(topology)
        print(f"# client network profiles: {topology.out_dir / 'client_network_profiles.csv'}")
        print(bridge_netfilter_dry_run_note(topology))
        print(format_commands(plan))
        print("# cleanup script")
        print(build_cleanup_script(topology), end="")
        return 0
    if args.cleanup_only:
        check_cleanup_requirements()
        cleanup(topology)
        return 0
    check_netns_requirements()
    return run_experiment(topology)


if __name__ == "__main__":
    raise SystemExit(main())
