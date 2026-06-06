from __future__ import annotations

import argparse
import logging
import signal
import threading
from collections.abc import Sequence
from dataclasses import dataclass
from http.server import ThreadingHTTPServer
from pathlib import Path
from types import FrameType

from swarm_abr.constants import CHUNK_DURATION_S
from swarm_abr.net.origin import OriginServer, build_origin_store, parse_bitrates_kbps
from swarm_abr.net.runtime_logging import configure_event_logger, log_event
from swarm_abr.net.tracker import TrackerState, create_tracker_app


@dataclass
class ServiceRuntime:
    tracker: ThreadingHTTPServer
    tracker_thread: threading.Thread
    tracker_state: TrackerState
    origin: OriginServer
    tracker_logger: logging.Logger

    @property
    def tracker_url(self) -> str:
        host, port = self.tracker.server_address[:2]
        return f"http://{host}:{port}"

    @property
    def origin_url(self) -> str:
        return self.origin.url

    def stop(self) -> None:
        log_event(self.tracker_logger, "tracker_stop")
        self.tracker.shutdown()
        self.tracker_state.stop_expirer()
        self.tracker.server_close()
        self.tracker_thread.join(timeout=2.0)
        self.origin.stop()


def start_services(
    host: str = "127.0.0.1",
    tracker_port: int = 9000,
    origin_port: int = 9100,
    ttl_s: float = 30.0,
    client_timeout_s: float = 60.0,
    expire_interval_s: float = 1.0,
    chunks: int | None = None,
    qualities: int | None = None,
    base_size: int | None = None,
    bitrates_kbps: Sequence[int] | None = None,
    chunk_duration_s: float = CHUNK_DURATION_S,
    manifest: str | Path | None = None,
    m4s_root: str | Path | None = None,
    log_level: str = "info",
) -> ServiceRuntime:
    if manifest is not None and m4s_root is not None:
        raise ValueError("manifest and m4s_root are mutually exclusive")
    tracker_logger = configure_event_logger("swarm_abr.services.tracker", level=log_level)
    origin_logger = configure_event_logger("swarm_abr.services.origin", level=log_level)

    store, _ = build_origin_store(
        num_chunks=chunks,
        qualities=qualities,
        base_size=base_size,
        bitrates_kbps=bitrates_kbps,
        chunk_duration_s=chunk_duration_s,
        manifest=manifest,
        m4s_root=m4s_root,
    )
    tracker_state = TrackerState(ttl_s=ttl_s, client_timeout_s=client_timeout_s, logger=tracker_logger)
    tracker_handler = create_tracker_app(tracker_state, logger=tracker_logger)
    tracker = ThreadingHTTPServer((host, tracker_port), tracker_handler)
    tracker_thread = threading.Thread(target=tracker.serve_forever, daemon=True)
    tracker_state.start_expirer(expire_interval_s)
    tracker_thread.start()
    log_event(
        tracker_logger,
        "tracker_start",
        host=host,
        port=tracker.server_address[1],
        ttl_s=ttl_s,
        client_timeout_s=client_timeout_s,
        expire_interval_s=expire_interval_s,
    )

    origin = OriginServer(store, host=host, port=origin_port, logger=origin_logger)
    try:
        origin.start()
    except Exception:
        tracker.shutdown()
        tracker_state.stop_expirer()
        tracker.server_close()
        tracker_thread.join(timeout=2.0)
        raise
    return ServiceRuntime(
        tracker=tracker,
        tracker_thread=tracker_thread,
        tracker_state=tracker_state,
        origin=origin,
        tracker_logger=tracker_logger,
    )


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Run Swarm-ABR tracker and origin as one managed service pair.")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--tracker-port", type=int, default=9000)
    parser.add_argument("--origin-port", type=int, default=9100)
    parser.add_argument("--ttl-s", type=float, default=30.0)
    parser.add_argument("--client-timeout-s", type=float, default=60.0)
    parser.add_argument("--expire-interval-s", type=float, default=1.0)
    parser.add_argument(
        "--chunks",
        type=int,
        help="Number of chunks to expose. Defaults to all m4s chunks for --m4s-root, otherwise 8.",
    )
    parser.add_argument("--qualities", type=int)
    parser.add_argument("--base-size", type=int, help="Use a linear synthetic ladder: base_size * (quality_idx + 1).")
    parser.add_argument("--bitrates-kbps", help="Comma-separated bitrate ladder used to synthesize chunk sizes.")
    parser.add_argument("--chunk-duration-s", type=float, default=CHUNK_DURATION_S)
    parser.add_argument("--manifest", type=Path, help="JSON/YAML/DASH/HLS manifest with bitrates or chunk sizes.")
    parser.add_argument("--m4s-root", type=Path, help="Directory containing Manifest.mpd/manifest.json and video*/N.m4s.")
    parser.add_argument("--log-level", choices=["debug", "info", "warning", "error"], default="info")
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    bitrates = parse_bitrates_kbps(args.bitrates_kbps) if args.bitrates_kbps else None
    runtime = start_services(
        host=args.host,
        tracker_port=args.tracker_port,
        origin_port=args.origin_port,
        ttl_s=args.ttl_s,
        client_timeout_s=args.client_timeout_s,
        expire_interval_s=args.expire_interval_s,
        chunks=args.chunks,
        qualities=args.qualities,
        base_size=args.base_size,
        bitrates_kbps=bitrates,
        chunk_duration_s=args.chunk_duration_s,
        manifest=args.manifest,
        m4s_root=args.m4s_root,
        log_level=args.log_level,
    )
    stop_event = threading.Event()

    def _handle_signal(_signum: int, _frame: FrameType | None) -> None:
        stop_event.set()

    previous_handlers = {
        signal.SIGINT: signal.getsignal(signal.SIGINT),
        signal.SIGTERM: signal.getsignal(signal.SIGTERM),
    }
    signal.signal(signal.SIGINT, _handle_signal)
    signal.signal(signal.SIGTERM, _handle_signal)
    try:
        print(f"tracker_url={runtime.tracker_url}")
        print(f"origin_url={runtime.origin_url}")
        while not stop_event.wait(0.5):
            pass
    finally:
        runtime.stop()
        for signum, handler in previous_handlers.items():
            signal.signal(signum, handler)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
