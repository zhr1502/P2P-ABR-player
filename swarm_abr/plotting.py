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


def plot_source_matrix(matrix: pd.DataFrame, path: Path) -> None:
    if matrix.empty:
        return
    path.parent.mkdir(parents=True, exist_ok=True)
    rows, columns = matrix.shape
    fig_width = max(8.0, min(0.42 * columns + 2.5, 18.0))
    fig_height = max(5.0, min(0.34 * rows + 2.0, 14.0))
    fig, ax = plt.subplots(figsize=(fig_width, fig_height))
    image = ax.imshow(matrix.to_numpy(dtype=float), cmap="YlGnBu", vmin=0.0, vmax=1.0, aspect="auto")
    ax.set_xlabel("Source")
    ax.set_ylabel("Client")
    ax.set_xticks(range(columns))
    ax.set_xticklabels(matrix.columns, rotation=90)
    ax.set_yticks(range(rows))
    ax.set_yticklabels(matrix.index)
    ax.set_title("Download Source Share")
    colorbar = fig.colorbar(image, ax=ax, fraction=0.03, pad=0.02)
    colorbar.set_label("Share")
    if rows * columns <= 400:
        for row_idx in range(rows):
            for col_idx in range(columns):
                value = float(matrix.iat[row_idx, col_idx])
                if value <= 0:
                    continue
                text_color = "white" if value >= 0.55 else "black"
                ax.text(col_idx, row_idx, f"{value:.2f}", ha="center", va="center", color=text_color, fontsize=7)
    fig.tight_layout()
    fig.savefig(path, dpi=150)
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
