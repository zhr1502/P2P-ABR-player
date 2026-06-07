from __future__ import annotations

import argparse
import threading
from dataclasses import dataclass
from http.server import ThreadingHTTPServer
from pathlib import Path

import pandas as pd

from swarm_abr.client.client import ClientConfig, ClientRunResult, SwarmClient
from swarm_abr.config import SwarmAbrConfig
from swarm_abr.constants import VIDEO_BITRATES_KBPS
from swarm_abr.metrics import write_outputs
from swarm_abr.net.origin import OriginServer, build_origin_store, parse_bitrates_kbps
from swarm_abr.net.tracker import TrackerState, create_tracker_app
from swarm_abr.plotting import plot_timeseries


@dataclass
class LocalRuntime:
    tracker: ThreadingHTTPServer
    tracker_thread: threading.Thread
    tracker_state: TrackerState
    origin: OriginServer
    bitrates_kbps: list[int]
    chunk_duration_s: float
    chunks: int

    @property
    def tracker_url(self) -> str:
        host, port = self.tracker.server_address[:2]
        return f"http://{host}:{port}"

    @property
    def origin_url(self) -> str:
        return self.origin.url

    def stop(self) -> None:
        self.tracker.shutdown()
        self.tracker_state.stop_expirer()
        self.tracker.server_close()
        self.tracker_thread.join(timeout=2.0)
        self.origin.stop()


def start_local_runtime(
    host: str,
    chunks: int | None,
    qualities: int | None,
    ttl_s: float,
    client_timeout_s: float = 60.0,
    base_size: int | None = None,
    bitrates_kbps: list[int] | tuple[int, ...] | None = None,
    chunk_duration_s: float = SwarmAbrConfig.p_chunk_s,
    origin_manifest: Path | None = None,
    origin_m4s_root: Path | None = None,
    expire_interval_s: float = 1.0,
) -> LocalRuntime:
    store, manifest_model = build_origin_store(
        num_chunks=chunks,
        qualities=qualities,
        base_size=base_size,
        bitrates_kbps=bitrates_kbps,
        chunk_duration_s=chunk_duration_s,
        manifest=origin_manifest,
        m4s_root=origin_m4s_root,
    )
    origin = OriginServer(store, host=host, port=0)
    origin.start()
    tracker_state = TrackerState(ttl_s=ttl_s, client_timeout_s=client_timeout_s)
    tracker = ThreadingHTTPServer((host, 0), create_tracker_app(tracker_state))
    tracker_thread = threading.Thread(target=tracker.serve_forever, daemon=True)
    tracker_state.start_expirer(expire_interval_s)
    tracker_thread.start()
    return LocalRuntime(
        tracker=tracker,
        tracker_thread=tracker_thread,
        tracker_state=tracker_state,
        origin=origin,
        bitrates_kbps=manifest_model.bitrates_kbps,
        chunk_duration_s=manifest_model.chunk_duration_s,
        chunks=len(manifest_model.chunk_sizes_bytes),
    )


def run_loopback_clients(
    clients: int = 4,
    chunks: int | None = None,
    stagger_s: float = 4.0,
    out_dir: Path = Path("results/client_loopback"),
    p2p_enabled: bool = True,
    host: str = "127.0.0.1",
    upload_port: int = 0,
    abr_config: SwarmAbrConfig | None = None,
    realtime: bool = False,
    bitrates_kbps: list[int] | tuple[int, ...] | None = None,
    origin_manifest: Path | None = None,
    origin_m4s_root: Path | None = None,
    origin_base_size: int | None = None,
    log_level: str = "info",
) -> ClientRunResult:
    if clients <= 0:
        raise ValueError("clients must be positive")
    if chunks is not None and chunks <= 0:
        raise ValueError("chunks must be positive")
    if upload_port < 0 or upload_port > 65535:
        raise ValueError("upload_port must be in 0..65535")
    if upload_port and upload_port + clients - 1 > 65535:
        raise ValueError("upload_port range exceeds 65535")
    config = abr_config or SwarmAbrConfig(w_incentive=6.0, mab_initial_rate_mbps=5.0, base_deadline_s=2.0)
    requested_bitrates = list(bitrates_kbps or VIDEO_BITRATES_KBPS)
    origin_uses_m4s = origin_m4s_root is not None or (origin_manifest is not None and origin_manifest.is_dir())
    origin_bitrates = None
    if origin_base_size is None and not origin_uses_m4s:
        origin_bitrates = requested_bitrates
    elif bitrates_kbps is not None:
        origin_bitrates = requested_bitrates
    runtime = start_local_runtime(
        host,
        chunks,
        qualities=len(requested_bitrates) if bitrates_kbps is not None else None,
        ttl_s=config.ttl_s,
        base_size=origin_base_size,
        bitrates_kbps=origin_bitrates,
        chunk_duration_s=config.p_chunk_s,
        origin_manifest=origin_manifest,
        origin_m4s_root=origin_m4s_root,
    )
    bitrates = runtime.bitrates_kbps
    effective_chunks = runtime.chunks
    client_config_model = SwarmAbrConfig.from_mapping({**config.to_dict(), "p_chunk_s": runtime.chunk_duration_s})
    event_frames: list[pd.DataFrame] = []
    live_clients: list[SwarmClient] = []
    errors: list[BaseException] = []
    lock = threading.Lock()

    def run_one(idx: int) -> None:
        try:
            client = SwarmClient(
                ClientConfig(
                    session_id="client-loopback",
                    client_id=f"client-{idx}",
                    token=f"token-{idx}",
                    tracker_url=runtime.tracker_url,
                    origin_url=runtime.origin_url,
                    chunks=effective_chunks,
                    start_delay_s=idx * stagger_s,
                    p2p_enabled=p2p_enabled,
                    upload_host=host,
                    upload_port=upload_port_for_client(upload_port, idx),
                    chunk_duration_s=runtime.chunk_duration_s,
                    realtime=realtime,
                    stop_upload_on_finish=False,
                    log_level=log_level,
                ),
                abr_config=client_config_model,
            )
            with lock:
                live_clients.append(client)
            frame = client.run()
            with lock:
                event_frames.append(frame)
        except BaseException as exc:
            with lock:
                errors.append(exc)

    try:
        if realtime:
            threads = [threading.Thread(target=run_one, args=(idx,), daemon=True) for idx in range(clients)]
            for thread in threads:
                thread.start()
            for thread in threads:
                thread.join()
        else:
            for idx in range(clients):
                run_one(idx)
                if errors:
                    break
    finally:
        for client in live_clients:
            client.close()
        runtime.stop()
    if errors:
        raise RuntimeError(f"loopback client run failed: {errors[0]}") from errors[0]
    events = pd.concat(event_frames, ignore_index=True).sort_values(["timestamp_s", "client_id", "chunk_id"])
    metrics, summary = write_outputs(events, out_dir)
    plot_timeseries(events, out_dir / "plots")
    return ClientRunResult(events=events, metrics=metrics, summary=summary, out_dir=out_dir)


def upload_port_for_client(base_port: int, client_idx: int) -> int:
    if base_port == 0:
        return 0
    return base_port + client_idx


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Run local end-to-end Swarm-ABR Python clients.")
    parser.add_argument("--clients", type=int, default=4)
    parser.add_argument("--chunks", type=int, help="number of chunks to run; defaults to origin manifest length or 8 synthetic chunks")
    parser.add_argument("--stagger-s", type=float, default=4.0)
    parser.add_argument("--out-dir", type=Path, default=Path("results/client_loopback"))
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--upload-port", type=int, default=0, help="base TCP upload port; 0 lets each client bind an ephemeral port")
    parser.add_argument("--disable-p2p", action="store_true")
    parser.add_argument("--w-incentive", type=float, default=6.0)
    parser.add_argument("--base-deadline-s", type=float, default=2.0)
    parser.add_argument("--micro-chunks", type=int, default=SwarmAbrConfig.micro_chunks)
    parser.add_argument("--ttl-s", type=float, default=SwarmAbrConfig.ttl_s, help="tracker chunk TTL advertised to clients")
    parser.add_argument("--swarm-size", type=int, default=SwarmAbrConfig.swarm_size)
    parser.add_argument("--pool-size", type=int, default=SwarmAbrConfig.pool_size)
    parser.add_argument("--pool-refresh-interval-chunks", type=int, default=SwarmAbrConfig.pool_refresh_interval_chunks)
    parser.add_argument("--mab-initial-rate-mbps", type=float, default=5.0)
    parser.add_argument("--bitrates-kbps", help="Comma-separated bitrate ladder for client labels and origin sizes.")
    parser.add_argument("--origin-manifest", type=Path, help="JSON/YAML/DASH/HLS manifest for synthetic origin sizes.")
    parser.add_argument("--origin-m4s-root", type=Path, help="Directory containing Manifest.mpd/manifest.json and video*/N.m4s.")
    parser.add_argument("--origin-base-size", type=int, help="Use old linear synthetic origin sizes instead of bitrate sizing.")
    parser.add_argument("--realtime", action="store_true", help="Apply real sleeps for start delay and SLEEP decisions.")
    parser.add_argument("--log-level", choices=["debug", "info", "warning", "error"], default="info")
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    config = SwarmAbrConfig(
        w_incentive=args.w_incentive,
        base_deadline_s=args.base_deadline_s,
        micro_chunks=args.micro_chunks,
        ttl_s=args.ttl_s,
        swarm_size=args.swarm_size,
        pool_size=args.pool_size,
        pool_refresh_interval_chunks=args.pool_refresh_interval_chunks,
        mab_initial_rate_mbps=args.mab_initial_rate_mbps,
        p2p_enabled=not args.disable_p2p,
    )
    bitrates = parse_bitrates_kbps(args.bitrates_kbps) if args.bitrates_kbps else None
    result = run_loopback_clients(
        clients=args.clients,
        chunks=args.chunks,
        stagger_s=args.stagger_s,
        out_dir=args.out_dir,
        p2p_enabled=not args.disable_p2p,
        host=args.host,
        upload_port=args.upload_port,
        abr_config=config,
        realtime=args.realtime,
        bitrates_kbps=bitrates,
        origin_manifest=args.origin_manifest,
        origin_m4s_root=args.origin_m4s_root,
        origin_base_size=args.origin_base_size,
        log_level=args.log_level,
    )
    effective_chunks = int(result.events["chunk_id"].max() + 1) if not result.events.empty else 0
    print(
        pd.DataFrame(
            [
                {
                    "clients": args.clients,
                    "chunks": effective_chunks,
                    "p2p_enabled": not args.disable_p2p,
                    "offload_ratio": result.summary.get("offload_ratio"),
                    "qoe": result.summary.get("qoe"),
                    "total_rebuffer_s": result.summary.get("total_rebuffer_s"),
                }
            ]
        ).to_string(index=False)
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
