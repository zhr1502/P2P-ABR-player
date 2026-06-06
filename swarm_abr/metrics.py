from __future__ import annotations

import json
from pathlib import Path
from typing import Iterable, Sequence

import numpy as np
import pandas as pd

from swarm_abr.constants import CHUNK_DURATION_S, REBUF_PENALTY, SMOOTH_PENALTY
from swarm_abr.model import ChunkResult


def jain_index(values: Sequence[float] | np.ndarray) -> float:
    arr = np.asarray(values, dtype=float)
    if len(arr) == 0:
        return float("nan")
    denom = len(arr) * float(np.sum(arr**2))
    if denom == 0:
        return 1.0
    return float((float(np.sum(arr)) ** 2) / denom)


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


def ddl_fallback_rate(results: Sequence[ChunkResult]) -> float:
    if not results:
        return 0.0
    return sum(1 for result in results if result.ddl_fallback) / len(results)


def p2p_success_rate(results: Sequence[ChunkResult]) -> float:
    p2p_attempts = [result for result in results if result.source.value == "P2P"]
    if not p2p_attempts:
        return 0.0
    return sum(1 for result in p2p_attempts if result.p2p_success) / len(p2p_attempts)


def chunk_results_to_frame(results: Sequence[ChunkResult]) -> pd.DataFrame:
    rows = []
    for result in results:
        rows.append(
            {
                "client_id": result.client_id,
                "chunk_id": result.chunk_id,
                "timestamp_s": result.timestamp_s,
                "source": result.source.value,
                "quality_idx": result.quality_idx,
                "bitrate_kbps": result.bitrate_kbps,
                "chunk_size_bytes": result.bytes,
                "cdn_bytes": result.cdn_bytes,
                "p2p_bytes": result.p2p_bytes,
                "download_duration_s": result.download_s,
                "measured_throughput_mbps": result.bytes * 8.0 / 1_000_000.0 / max(result.download_s, 1e-9),
                "buffer_before_s": result.buffer_before_s,
                "buffer_after_s": result.buffer_after_s,
                "sleep_s": result.sleep_s,
                "rebuffer_s": result.rebuffer_s,
                "ddl_fallback": result.ddl_fallback,
                "p2p_success": result.p2p_success,
                "qoe": result.qoe,
            }
        )
    return pd.DataFrame(rows)


def summarize_results(results: Sequence[ChunkResult]) -> dict[str, float | int]:
    cdn = int(sum(result.cdn_bytes for result in results))
    p2p = int(sum(result.p2p_bytes for result in results))
    qoes = [float(result.qoe) for result in results if result.qoe is not None]
    return {
        "chunks": len(results),
        "cdn_bytes": cdn,
        "p2p_bytes": p2p,
        "offload_ratio": offload_ratio(cdn, p2p),
        "ddl_fallback_rate": ddl_fallback_rate(results),
        "p2p_success_rate": p2p_success_rate(results),
        "qoe": float(sum(qoes)) if qoes else 0.0,
        "avg_qoe_per_chunk": float(np.mean(qoes)) if qoes else 0.0,
        "total_rebuffer_s": float(sum(result.rebuffer_s for result in results)),
    }


def summarize_events(events: pd.DataFrame | Iterable[dict], fairness_window_s: float = 20.0) -> tuple[pd.DataFrame, dict]:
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
        "jain_bitrate": jain_index(metrics["avg_bitrate_kbps"].to_numpy()),
        "jain_qoe": jain_index(metrics["qoe"].to_numpy()),
        "sliding_jain_mean": _sliding_jain_mean(frame, fairness_window_s),
    }
    return metrics, summary


def write_outputs(events: pd.DataFrame, out_dir: Path, fairness_window_s: float = 20.0) -> tuple[pd.DataFrame, dict]:
    out_dir.mkdir(parents=True, exist_ok=True)
    events.to_csv(out_dir / "events.csv", index=False)
    metrics, summary = summarize_events(events, fairness_window_s=fairness_window_s)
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


def _sliding_jain_mean(events: pd.DataFrame, window_s: float) -> float:
    if events.empty or "timestamp_s" not in events:
        return float("nan")
    start = float(events["timestamp_s"].min())
    end = float(events["timestamp_s"].max())
    if end <= start:
        return float("nan")
    client_ids = sorted(events["client_id"].unique())
    values = []
    t = start
    while t < end:
        window = events[(events["timestamp_s"] >= t) & (events["timestamp_s"] < t + window_s)]
        if not window.empty:
            means = []
            for client_id in client_ids:
                group = window[window["client_id"] == client_id]
                means.append(float(group["bitrate_kbps"].mean()) if not group.empty else 0.0)
            values.append(jain_index(means))
        t += window_s
    return float(np.mean(values)) if values else float("nan")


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
