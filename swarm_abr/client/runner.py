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
    origin: OriginServer
    bitrates_kbps: list[int]
    chunk_duration_s: float

    @property
    def tracker_url(self) -> str:
        host, port = self.tracker.server_address[:2]
        return f"http://{host}:{port}"

    @property
    def origin_url(self) -> str:
        return self.origin.url

    def stop(self) -> None:
        self.tracker.shutdown()
        self.tracker.server_close()
        self.tracker_thread.join(timeout=2.0)
        self.origin.stop()


def start_local_runtime(
    host: str,
    chunks: int,
    qualities: int | None,
    ttl_s: float,
    base_size: int | None = None,
    bitrates_kbps: list[int] | tuple[int, ...] | None = None,
    chunk_duration_s: float = SwarmAbrConfig.p_chunk_s,
    origin_manifest: Path | None = None,
) -> LocalRuntime:
    store, manifest_model = build_origin_store(
        num_chunks=chunks,
        qualities=qualities,
        base_size=base_size,
        bitrates_kbps=bitrates_kbps,
        chunk_duration_s=chunk_duration_s,
        manifest=origin_manifest,
    )
    origin = OriginServer(store, host=host, port=0)
    origin.start()
    tracker = ThreadingHTTPServer((host, 0), create_tracker_app(TrackerState(ttl_s=ttl_s)))
    tracker_thread = threading.Thread(target=tracker.serve_forever, daemon=True)
    tracker_thread.start()
    return LocalRuntime(
        tracker=tracker,
        tracker_thread=tracker_thread,
        origin=origin,
        bitrates_kbps=manifest_model.bitrates_kbps,
        chunk_duration_s=manifest_model.chunk_duration_s,
    )


def run_client_smoke(
    clients: int = 4,
    chunks: int = 8,
    stagger_s: float = 4.0,
    out_dir: Path = Path("results/client_smoke"),
    p2p_enabled: bool = True,
    host: str = "127.0.0.1",
    abr_config: SwarmAbrConfig | None = None,
    realtime: bool = False,
    bitrates_kbps: list[int] | tuple[int, ...] | None = None,
    origin_manifest: Path | None = None,
    origin_base_size: int | None = None,
) -> ClientRunResult:
    if clients <= 0:
        raise ValueError("clients must be positive")
    if chunks <= 0:
        raise ValueError("chunks must be positive")
    config = abr_config or SwarmAbrConfig(w_incentive=6.0, mab_initial_rate_mbps=5.0, base_deadline_s=2.0)
    requested_bitrates = list(bitrates_kbps or VIDEO_BITRATES_KBPS)
    runtime = start_local_runtime(
        host,
        chunks,
        qualities=len(requested_bitrates) if bitrates_kbps is not None else None,
        ttl_s=config.ttl_s,
        base_size=origin_base_size,
        bitrates_kbps=requested_bitrates if origin_base_size is None else None,
        chunk_duration_s=config.p_chunk_s,
        origin_manifest=origin_manifest,
    )
    bitrates = runtime.bitrates_kbps
    client_config_model = SwarmAbrConfig.from_mapping({**config.to_dict(), "p_chunk_s": runtime.chunk_duration_s})
    event_frames: list[pd.DataFrame] = []
    live_clients: list[SwarmClient] = []
    errors: list[BaseException] = []
    lock = threading.Lock()

    def run_one(idx: int) -> None:
        try:
            client = SwarmClient(
                ClientConfig(
                    session_id="client-smoke",
                    client_id=f"client-{idx}",
                    token=f"token-{idx}",
                    tracker_url=runtime.tracker_url,
                    origin_url=runtime.origin_url,
                    chunks=chunks,
                    start_delay_s=idx * stagger_s,
                    p2p_enabled=p2p_enabled,
                    upload_host=host,
                    chunk_duration_s=runtime.chunk_duration_s,
                    bitrates_kbps=tuple(bitrates),
                    realtime=realtime,
                    stop_upload_on_finish=False,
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
        raise RuntimeError(f"client smoke failed: {errors[0]}") from errors[0]
    events = pd.concat(event_frames, ignore_index=True).sort_values(["timestamp_s", "client_id", "chunk_id"])
    metrics, summary = write_outputs(events, out_dir)
    plot_timeseries(events, out_dir / "plots")
    return ClientRunResult(events=events, metrics=metrics, summary=summary, out_dir=out_dir)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Run local end-to-end Swarm-ABR Python clients.")
    parser.add_argument("--clients", type=int, default=4)
    parser.add_argument("--chunks", type=int, default=8)
    parser.add_argument("--stagger-s", type=float, default=4.0)
    parser.add_argument("--out-dir", type=Path, default=Path("results/client_smoke"))
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--disable-p2p", action="store_true")
    parser.add_argument("--w-incentive", type=float, default=6.0)
    parser.add_argument("--base-deadline-s", type=float, default=2.0)
    parser.add_argument("--micro-chunks", type=int, default=SwarmAbrConfig.micro_chunks)
    parser.add_argument("--ttl-s", type=float, default=SwarmAbrConfig.ttl_s)
    parser.add_argument("--swarm-size", type=int, default=SwarmAbrConfig.swarm_size)
    parser.add_argument("--mab-initial-rate-mbps", type=float, default=5.0)
    parser.add_argument("--bitrates-kbps", help="Comma-separated bitrate ladder for client labels and origin sizes.")
    parser.add_argument("--origin-manifest", type=Path, help="JSON/YAML/DASH/HLS manifest for synthetic origin sizes.")
    parser.add_argument("--origin-base-size", type=int, help="Use old linear synthetic origin sizes instead of bitrate sizing.")
    parser.add_argument("--realtime", action="store_true", help="Apply real sleeps for start delay and SLEEP decisions.")
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    config = SwarmAbrConfig(
        w_incentive=args.w_incentive,
        base_deadline_s=args.base_deadline_s,
        micro_chunks=args.micro_chunks,
        ttl_s=args.ttl_s,
        swarm_size=args.swarm_size,
        mab_initial_rate_mbps=args.mab_initial_rate_mbps,
        p2p_enabled=not args.disable_p2p,
    )
    bitrates = parse_bitrates_kbps(args.bitrates_kbps) if args.bitrates_kbps else None
    result = run_client_smoke(
        clients=args.clients,
        chunks=args.chunks,
        stagger_s=args.stagger_s,
        out_dir=args.out_dir,
        p2p_enabled=not args.disable_p2p,
        host=args.host,
        abr_config=config,
        realtime=args.realtime,
        bitrates_kbps=bitrates,
        origin_manifest=args.origin_manifest,
        origin_base_size=args.origin_base_size,
    )
    print(
        pd.DataFrame(
            [
                {
                    "clients": args.clients,
                    "chunks": args.chunks,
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
