from __future__ import annotations

import argparse
from pathlib import Path

import pandas as pd

from swarm_abr.client.runner import run_loopback_clients
from swarm_abr.config import SwarmAbrConfig
from swarm_abr.net.origin import parse_bitrates_kbps
from swarm_abr.plotting import plot_summary


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Compare CDN-only and Swarm-P2P Python client runs.")
    parser.add_argument("--clients", type=int, default=4)
    parser.add_argument("--chunks", type=int, help="number of chunks to run; defaults to origin manifest length or 8 synthetic chunks")
    parser.add_argument("--stagger-s", type=float, default=4.0)
    parser.add_argument("--out-dir", type=Path, default=Path("results/client_compare"))
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--upload-port", type=int, default=0, help="base TCP upload port; 0 lets each client bind an ephemeral port")
    parser.add_argument("--w-incentive", type=float, default=6.0)
    parser.add_argument("--base-deadline-s", type=float, default=2.0)
    parser.add_argument("--micro-chunks", type=int, default=SwarmAbrConfig.micro_chunks)
    parser.add_argument("--ttl-s", type=float, default=SwarmAbrConfig.ttl_s)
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
    args = parser.parse_args(argv)
    args.out_dir.mkdir(parents=True, exist_ok=True)
    bitrates = parse_bitrates_kbps(args.bitrates_kbps) if args.bitrates_kbps else None

    cdn = run_loopback_clients(
        clients=args.clients,
        chunks=args.chunks,
        stagger_s=args.stagger_s,
        out_dir=args.out_dir / "cdn_only",
        p2p_enabled=False,
        host=args.host,
        upload_port=args.upload_port,
        abr_config=SwarmAbrConfig(
            p2p_enabled=False,
            w_incentive=0.0,
            base_deadline_s=args.base_deadline_s,
            micro_chunks=args.micro_chunks,
            ttl_s=args.ttl_s,
            swarm_size=args.swarm_size,
            pool_size=args.pool_size,
            pool_refresh_interval_chunks=args.pool_refresh_interval_chunks,
            mab_initial_rate_mbps=args.mab_initial_rate_mbps,
        ),
        realtime=args.realtime,
        bitrates_kbps=bitrates,
        origin_manifest=args.origin_manifest,
        origin_m4s_root=args.origin_m4s_root,
        origin_base_size=args.origin_base_size,
        log_level=args.log_level,
    )
    swarm = run_loopback_clients(
        clients=args.clients,
        chunks=args.chunks,
        stagger_s=args.stagger_s,
        out_dir=args.out_dir / "swarm_p2p",
        p2p_enabled=True,
        host=args.host,
        upload_port=args.upload_port,
        abr_config=SwarmAbrConfig(
            w_incentive=args.w_incentive,
            base_deadline_s=args.base_deadline_s,
            micro_chunks=args.micro_chunks,
            ttl_s=args.ttl_s,
            swarm_size=args.swarm_size,
            pool_size=args.pool_size,
            pool_refresh_interval_chunks=args.pool_refresh_interval_chunks,
            mab_initial_rate_mbps=args.mab_initial_rate_mbps,
        ),
        realtime=args.realtime,
        bitrates_kbps=bitrates,
        origin_manifest=args.origin_manifest,
        origin_m4s_root=args.origin_m4s_root,
        origin_base_size=args.origin_base_size,
        log_level=args.log_level,
    )
    summary = pd.DataFrame(
        [
            {"label": "cdn_only", **cdn.summary},
            {"label": "swarm_p2p", **swarm.summary},
        ]
    )
    summary.to_csv(args.out_dir / "comparison_summary.csv", index=False)
    plot_summary(summary, args.out_dir / "plots")
    print(summary[["label", "offload_ratio", "qoe", "total_rebuffer_s"]].to_string(index=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
