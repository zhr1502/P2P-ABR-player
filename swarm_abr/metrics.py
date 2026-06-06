from __future__ import annotations

import json
from pathlib import Path
from typing import Iterable

import numpy as np
import pandas as pd

from swarm_abr.constants import CHUNK_DURATION_S, REBUF_PENALTY, SMOOTH_PENALTY


def quality_reward(
    bitrate_kbps: float,
    previous_bitrate_kbps: float,
    rebuffer_s: float,
    gamma: float = REBUF_PENALTY,
    smooth_penalty: float = SMOOTH_PENALTY,
) -> float:
    return float(
        bitrate_kbps / 1000.0
        - gamma * rebuffer_s
        - smooth_penalty * abs(bitrate_kbps - previous_bitrate_kbps) / 1000.0
    )


def offload_ratio(cdn_bytes: int | float, p2p_bytes: int | float) -> float:
    total = float(cdn_bytes) + float(p2p_bytes)
    if total <= 0:
        return 0.0
    return float(p2p_bytes) / total


def summarize_events(events: pd.DataFrame | Iterable[dict]) -> tuple[pd.DataFrame, dict]:
    frame = _as_frame(events)
    if frame.empty:
        return pd.DataFrame(), {}

    rows = []
    for client_id, group in frame.groupby("client_id"):
        bitrates = group["bitrate_kbps"].astype(float).to_numpy()
        switches = np.abs(np.diff(bitrates)) if len(bitrates) > 1 else np.asarray([])
        cdn = int(group.get("cdn_bytes", pd.Series(dtype=float)).sum())
        p2p = int(group.get("p2p_bytes", pd.Series(dtype=float)).sum())
        qoe = float(group["qoe"].sum()) if "qoe" in group else 0.0
        downloaded_media_seconds = float(len(group) * CHUNK_DURATION_S)
        total_rebuffer_s = float(group["rebuffer_s"].sum()) if "rebuffer_s" in group else 0.0
        rows.append(
            {
                "client_id": int(client_id),
                "chunks": int(len(group)),
                "avg_bitrate_kbps": float(group["bitrate_kbps"].mean()),
                "avg_buffer_s": _mean_optional(group, "buffer_after_s"),
                "total_rebuffer_s": total_rebuffer_s,
                "quality_switches": int((switches > 0).sum()),
                "avg_switch_magnitude_kbps": float(switches.mean()) if len(switches) else 0.0,
                "cdn_bytes": cdn,
                "p2p_bytes": p2p,
                "offload_ratio": offload_ratio(cdn, p2p),
                "ddl_fallback_rate": _mean_bool(group, "ddl_fallback"),
                "p2p_success_rate": _mean_bool(group[group["source"] == "P2P"], "p2p_success")
                if "source" in group
                else 0.0,
                "qoe": qoe,
                "qoe_per_chunk": qoe / len(group) if len(group) else 0.0,
                "downloaded_media_seconds": downloaded_media_seconds,
            }
        )

    metrics = pd.DataFrame(rows).sort_values("client_id")
    cdn_total = int(metrics["cdn_bytes"].sum())
    p2p_total = int(metrics["p2p_bytes"].sum())
    summary = {
        "num_clients": int(metrics["client_id"].nunique()),
        "chunks": int(metrics["chunks"].sum()),
        "cdn_bytes": cdn_total,
        "p2p_bytes": p2p_total,
        "offload_ratio": offload_ratio(cdn_total, p2p_total),
        "ddl_fallback_rate": _mean_bool(frame, "ddl_fallback"),
        "p2p_success_rate": _mean_bool(frame[frame["source"] == "P2P"], "p2p_success") if "source" in frame else 0.0,
        "qoe": float(metrics["qoe"].sum()),
        "avg_qoe_per_client": float(metrics["qoe"].mean()),
        "avg_qoe_per_chunk": float(frame["qoe"].mean()) if "qoe" in frame else 0.0,
        "total_rebuffer_s": float(metrics["total_rebuffer_s"].sum()),
    }
    return metrics, summary


def write_outputs(events: pd.DataFrame, out_dir: Path) -> tuple[pd.DataFrame, dict]:
    out_dir.mkdir(parents=True, exist_ok=True)
    events.to_csv(out_dir / "events.csv", index=False)
    metrics, summary = summarize_events(events)
    metrics.to_csv(out_dir / "metrics.csv", index=False)
    with (out_dir / "summary.json").open("w") as f:
        json.dump(_json_safe(summary), f, indent=2)
    return metrics, summary


def _as_frame(events: pd.DataFrame | Iterable[dict]) -> pd.DataFrame:
    if isinstance(events, pd.DataFrame):
        return events.copy()
    return pd.DataFrame(list(events))


def _mean_optional(frame: pd.DataFrame, column: str) -> float:
    if column not in frame:
        return 0.0
    values = frame[column].dropna()
    if values.empty:
        return 0.0
    return float(values.mean())


def _mean_bool(frame: pd.DataFrame, column: str) -> float:
    if frame.empty or column not in frame:
        return 0.0
    return float(frame[column].astype(bool).mean())


def _json_safe(value):
    if isinstance(value, dict):
        return {key: _json_safe(val) for key, val in value.items()}
    if isinstance(value, list):
        return [_json_safe(val) for val in value]
    if isinstance(value, np.generic):
        return value.item()
    if isinstance(value, float) and np.isnan(value):
        return None
    return value
