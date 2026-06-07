from __future__ import annotations

import argparse
from pathlib import Path

import pandas as pd

from swarm_abr.client.client import ClientConfig, SwarmClient
from swarm_abr.config import SwarmAbrConfig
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
    parser.add_argument("--beta", type=float, default=SwarmAbrConfig.beta)
    parser.add_argument("--eta-penalty", type=float, default=SwarmAbrConfig.eta_penalty)
    parser.add_argument("--base-deadline-s", type=float, default=2.0)
    parser.add_argument("--micro-chunks", type=int, default=SwarmAbrConfig.micro_chunks)
    parser.add_argument("--swarm-size", type=int, default=SwarmAbrConfig.swarm_size)
    parser.add_argument("--pool-size", type=int, default=SwarmAbrConfig.pool_size)
    parser.add_argument("--pool-refresh-interval-chunks", type=int, default=SwarmAbrConfig.pool_refresh_interval_chunks)
    parser.add_argument("--mab-initial-rate-mbps", type=float, default=5.0)
    parser.add_argument("--realtime", action="store_true")
    parser.add_argument("--log-level", choices=["debug", "info", "warning", "error"], default="info")
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    config = SwarmAbrConfig(
        p2p_enabled=not args.disable_p2p,
        w_incentive=args.w_incentive,
        beta=args.beta,
        eta_penalty=args.eta_penalty,
        base_deadline_s=args.base_deadline_s,
        micro_chunks=args.micro_chunks,
        swarm_size=args.swarm_size,
        pool_size=args.pool_size,
        pool_refresh_interval_chunks=args.pool_refresh_interval_chunks,
        mab_initial_rate_mbps=args.mab_initial_rate_mbps,
    )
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
            realtime=args.realtime,
            log_level=args.log_level,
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
