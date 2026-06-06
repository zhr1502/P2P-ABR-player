from __future__ import annotations

from pathlib import Path

import matplotlib.pyplot as plt
import pandas as pd


def plot_timeseries(events: pd.DataFrame, out_dir: Path) -> None:
    out_dir.mkdir(parents=True, exist_ok=True)
    if events.empty:
        return
    _plot_line(events, out_dir / "bitrate_over_time.png", "bitrate_kbps", "Bitrate (kbps)")
    _plot_line(events, out_dir / "buffer_over_time.png", "buffer_after_s", "Buffer (s)")
    _plot_line(events, out_dir / "qoe_cumsum_over_time.png", "qoe", "Cumulative QoE", cumulative=True)
    _plot_jain(events, out_dir / "jain_bitrate_over_time.png")
    if {"cdn_bytes", "p2p_bytes"}.issubset(events.columns):
        fig, ax = plt.subplots(figsize=(8, 4))
        for client_id, group in events.groupby("client_id"):
            total = (group["cdn_bytes"] + group["p2p_bytes"]).replace(0, pd.NA)
            offload = (group["p2p_bytes"] / total).fillna(0.0).expanding().mean()
            ax.plot(group["timestamp_s"], offload, label=f"client {client_id}")
        ax.set_xlabel("Time (s)")
        ax.set_ylabel("Running offload ratio")
        ax.set_ylim(0, 1)
        ax.grid(True, alpha=0.25)
        ax.legend()
        fig.tight_layout()
        fig.savefig(out_dir / "offload_over_time.png", dpi=150)
        plt.close(fig)


def plot_summary(summary: pd.DataFrame, out_dir: Path) -> None:
    out_dir.mkdir(parents=True, exist_ok=True)
    if summary.empty or not {"offload_ratio", "qoe"}.issubset(summary.columns):
        return
    fig, ax = plt.subplots(figsize=(6, 4))
    color = summary["w_incentive"] if "w_incentive" in summary else None
    if color is None:
        points = ax.scatter(summary["offload_ratio"], summary["qoe"], s=48)
    else:
        points = ax.scatter(summary["offload_ratio"], summary["qoe"], c=color, cmap="viridis", s=48)
    if color is not None:
        fig.colorbar(points, ax=ax, label="W incentive")
    ax.set_xlabel("Offload ratio")
    ax.set_ylabel("QoE")
    ax.grid(True, alpha=0.25)
    fig.tight_layout()
    fig.savefig(out_dir / "offload_vs_qoe.png", dpi=150)
    plt.close(fig)


def _plot_line(events: pd.DataFrame, path: Path, column: str, ylabel: str, cumulative: bool = False) -> None:
    if column not in events:
        return
    fig, ax = plt.subplots(figsize=(8, 4))
    for client_id, group in events.groupby("client_id"):
        values = group[column].cumsum() if cumulative else group[column]
        ax.plot(group["timestamp_s"], values, label=f"client {client_id}")
    ax.set_xlabel("Time (s)")
    ax.set_ylabel(ylabel)
    ax.grid(True, alpha=0.25)
    ax.legend()
    fig.tight_layout()
    fig.savefig(path, dpi=150)
    plt.close(fig)


def _plot_jain(events: pd.DataFrame, path: Path, window_s: float = 20.0) -> None:
    if "bitrate_kbps" not in events or "timestamp_s" not in events:
        return
    client_ids = sorted(events["client_id"].unique())
    if not client_ids:
        return
    start = float(events["timestamp_s"].min())
    end = float(events["timestamp_s"].max())
    rows = []
    t = start
    while t <= end:
        window = events[(events["timestamp_s"] >= t) & (events["timestamp_s"] < t + window_s)]
        if not window.empty:
            values = []
            for client_id in client_ids:
                group = window[window["client_id"] == client_id]
                values.append(float(group["bitrate_kbps"].mean()) if not group.empty else 0.0)
            total = sum(values)
            denom = len(values) * sum(value * value for value in values)
            jain = (total * total / denom) if denom else 1.0
            rows.append((t + window_s, jain))
        t += window_s
    if not rows:
        return
    fig, ax = plt.subplots(figsize=(8, 4))
    ax.plot([row[0] for row in rows], [row[1] for row in rows])
    ax.set_xlabel("Time (s)")
    ax.set_ylabel("Jain bitrate index")
    ax.set_ylim(0, 1.02)
    ax.grid(True, alpha=0.25)
    fig.tight_layout()
    fig.savefig(path, dpi=150)
    plt.close(fig)
