from __future__ import annotations

import argparse
from dataclasses import replace
from pathlib import Path

import pandas as pd

from swarm_abr.config import SwarmAbrConfig, add_config_args, config_from_args
from swarm_abr.metrics import write_outputs
from swarm_abr.plotting import plot_summary, plot_timeseries
from swarm_abr.sim.swarm_sim import SwarmSimulator
from swarm_abr.sim.workloads import make_staggered_workload


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Run a Swarm-BOLA offload simulation study.")
    add_config_args(parser)
    parser.add_argument("--out-dir", type=Path, default=Path("results/swarm_offload_study"))
    parser.add_argument("--clients", type=int, default=6)
    parser.add_argument("--chunks", type=int, default=24)
    parser.add_argument("--stagger-s", type=float, default=2.0)
    parser.add_argument("--cdn-mbps", type=float, default=8.0)
    parser.add_argument("--peer-upload-mbps", type=float, default=2.5)
    parser.add_argument("--seed", type=int, default=1)
    parser.add_argument("--w-values", default="0,1,2,3,4,5")
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    base_config = config_from_args(args)
    workload = make_staggered_workload(
        num_clients=args.clients,
        num_chunks=args.chunks,
        stagger_s=args.stagger_s,
        cdn_capacity_mbps=args.cdn_mbps,
        peer_upload_mbps=args.peer_upload_mbps,
        seed=args.seed,
    )
    args.out_dir.mkdir(parents=True, exist_ok=True)

    summary_rows = []
    baseline_config = replace(base_config, p2p_enabled=False, w_incentive=0.0)
    baseline = SwarmSimulator(workload, baseline_config).run()
    baseline_dir = args.out_dir / "cdn_only"
    write_outputs(baseline.events, baseline_dir)
    plot_timeseries(baseline.events, baseline_dir / "plots")
    summary_rows.append({"label": "cdn_only", "w_incentive": 0.0, **baseline.summary})

    for raw_w in args.w_values.split(","):
        w = float(raw_w.strip())
        config = replace(base_config, p2p_enabled=True, w_incentive=w)
        result = SwarmSimulator(workload, config).run()
        run_dir = args.out_dir / f"swarm_w_{w:g}"
        write_outputs(result.events, run_dir)
        plot_timeseries(result.events, run_dir / "plots")
        summary_rows.append({"label": f"swarm_w_{w:g}", "w_incentive": w, **result.summary})

    summary = pd.DataFrame(summary_rows)
    summary.to_csv(args.out_dir / "study_summary.csv", index=False)
    plot_summary(summary, args.out_dir / "plots")
    print(summary[["label", "w_incentive", "offload_ratio", "qoe", "total_rebuffer_s"]].to_string(index=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
