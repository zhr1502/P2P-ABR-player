from __future__ import annotations

import argparse
from pathlib import Path

import pandas as pd

from swarm_abr.client.client import ClientConfig, SwarmClient
from swarm_abr.config import SwarmAbrConfig
from swarm_abr.net.origin import parse_bitrates_kbps
from swarm_abr.metrics import write_outputs


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Run one Swarm-ABR client against existing Tracker and Origin URLs.")
    parser.add_argument("--session-id", required=True)
    parser.add_argument("--client-id", required=True)
    parser.add_argument("--token", required=True)
    parser.add_argument("--tracker-url", required=True)
    parser.add_argument("--origin-url", required=True)
    parser.add_argument("--chunks", type=int, default=8)
    parser.add_argument("--start-delay-s", type=float, default=0.0)
    parser.add_argument("--upload-host", default="127.0.0.1")
    parser.add_argument("--upload-port", type=int, default=0)
    parser.add_argument("--out-dir", type=Path, required=True)
    parser.add_argument("--disable-p2p", action="store_true")
    parser.add_argument("--w-incentive", type=float, default=6.0)
    parser.add_argument("--base-deadline-s", type=float, default=2.0)
    parser.add_argument("--micro-chunks", type=int, default=SwarmAbrConfig.micro_chunks)
    parser.add_argument("--ttl-s", type=float, default=SwarmAbrConfig.ttl_s)
    parser.add_argument("--swarm-size", type=int, default=SwarmAbrConfig.swarm_size)
    parser.add_argument("--mab-initial-rate-mbps", type=float, default=5.0)
    parser.add_argument("--bitrates-kbps", help="Comma-separated bitrate ladder matching the origin ladder.")
    parser.add_argument("--chunk-duration-s", type=float, default=SwarmAbrConfig.p_chunk_s)
    parser.add_argument("--realtime", action="store_true")
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    config = SwarmAbrConfig(
        p2p_enabled=not args.disable_p2p,
        w_incentive=args.w_incentive,
        base_deadline_s=args.base_deadline_s,
        micro_chunks=args.micro_chunks,
        ttl_s=args.ttl_s,
        swarm_size=args.swarm_size,
        mab_initial_rate_mbps=args.mab_initial_rate_mbps,
        p_chunk_s=args.chunk_duration_s,
    )
    bitrates = parse_bitrates_kbps(args.bitrates_kbps) if args.bitrates_kbps else None
    client = SwarmClient(
        ClientConfig(
            session_id=args.session_id,
            client_id=args.client_id,
            token=args.token,
            tracker_url=args.tracker_url,
            origin_url=args.origin_url,
            chunks=args.chunks,
            start_delay_s=args.start_delay_s,
            p2p_enabled=not args.disable_p2p,
            upload_host=args.upload_host,
            upload_port=args.upload_port,
            chunk_duration_s=args.chunk_duration_s,
            bitrates_kbps=tuple(bitrates) if bitrates is not None else ClientConfig.bitrates_kbps,
            realtime=args.realtime,
        ),
        abr_config=config,
    )
    events = client.run()
    metrics, summary = write_outputs(events, args.out_dir)
    print(
        pd.DataFrame(
            [
                {
                    "client_id": args.client_id,
                    "chunks": len(events),
                    "offload_ratio": summary.get("offload_ratio", 0.0),
                    "qoe": summary.get("qoe", 0.0),
                    "total_rebuffer_s": summary.get("total_rebuffer_s", 0.0),
                    "metrics_rows": len(metrics),
                }
            ]
        ).to_string(index=False)
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
