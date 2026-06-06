from __future__ import annotations

import json
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any, Mapping

import pandas as pd


@dataclass(frozen=True)
class EvaluationScenario:
    name: str
    clients: int
    chunks: int
    network: str = "loopback"
    notes: str = ""


@dataclass(frozen=True)
class EvaluationComparison:
    scenario: EvaluationScenario
    cdn_summary: dict[str, Any]
    swarm_summary: dict[str, Any]

    @property
    def offload_gain(self) -> float:
        return float(self.swarm_summary.get("offload_ratio", 0.0)) - float(self.cdn_summary.get("offload_ratio", 0.0))

    @property
    def qoe_ratio(self) -> float:
        baseline = float(self.cdn_summary.get("qoe", 0.0))
        if baseline == 0:
            return 1.0 if float(self.swarm_summary.get("qoe", 0.0)) == 0 else float("inf")
        return float(self.swarm_summary.get("qoe", 0.0)) / baseline

    @property
    def server_byte_reduction(self) -> float:
        cdn_bytes = float(self.cdn_summary.get("cdn_bytes", 0.0))
        swarm_cdn_bytes = float(self.swarm_summary.get("cdn_bytes", 0.0))
        if cdn_bytes <= 0:
            return 0.0
        return max(0.0, (cdn_bytes - swarm_cdn_bytes) / cdn_bytes)

    def to_summary_row(self) -> dict[str, Any]:
        return {
            "scenario": self.scenario.name,
            "network": self.scenario.network,
            "clients": self.scenario.clients,
            "chunks": self.scenario.chunks,
            "cdn_offload_ratio": self.cdn_summary.get("offload_ratio", 0.0),
            "swarm_offload_ratio": self.swarm_summary.get("offload_ratio", 0.0),
            "offload_gain": self.offload_gain,
            "cdn_qoe": self.cdn_summary.get("qoe", 0.0),
            "swarm_qoe": self.swarm_summary.get("qoe", 0.0),
            "qoe_ratio": self.qoe_ratio,
            "server_byte_reduction": self.server_byte_reduction,
            "cdn_bytes": self.cdn_summary.get("cdn_bytes", 0),
            "swarm_cdn_bytes": self.swarm_summary.get("cdn_bytes", 0),
            "swarm_p2p_bytes": self.swarm_summary.get("p2p_bytes", 0),
            "swarm_ddl_fallback_rate": self.swarm_summary.get("ddl_fallback_rate", 0.0),
            "swarm_p2p_success_rate": self.swarm_summary.get("p2p_success_rate", 0.0),
        }


def load_comparison(compare_dir: Path, scenario: EvaluationScenario) -> EvaluationComparison:
    return EvaluationComparison(
        scenario=scenario,
        cdn_summary=_read_summary(compare_dir / "cdn_only" / "summary.json"),
        swarm_summary=_read_summary(compare_dir / "swarm_p2p" / "summary.json"),
    )


def build_markdown_report(comparison: EvaluationComparison) -> str:
    row = comparison.to_summary_row()
    lines = [
        "# Swarm-ABR Evaluation Report",
        "",
        "## Scenario",
        "",
        f"- name: {comparison.scenario.name}",
        f"- network: {comparison.scenario.network}",
        f"- clients: {comparison.scenario.clients}",
        f"- chunks: {comparison.scenario.chunks}",
    ]
    if comparison.scenario.notes:
        lines.append(f"- notes: {comparison.scenario.notes}")
    lines.extend(
        [
            "",
            "## Summary",
            "",
            "| metric | CDN-only | Swarm-P2P | delta |",
            "| --- | ---: | ---: | ---: |",
            _metric_row("offload_ratio", row["cdn_offload_ratio"], row["swarm_offload_ratio"], row["offload_gain"]),
            _metric_row("qoe", row["cdn_qoe"], row["swarm_qoe"], row["swarm_qoe"] - row["cdn_qoe"]),
            _metric_row("cdn_bytes", row["cdn_bytes"], row["swarm_cdn_bytes"], row["swarm_cdn_bytes"] - row["cdn_bytes"]),
            "",
            "## Interpretation",
            "",
            f"- server_byte_reduction: {row['server_byte_reduction']:.6f}",
            f"- qoe_ratio: {row['qoe_ratio']:.6f}",
            f"- swarm_ddl_fallback_rate: {row['swarm_ddl_fallback_rate']:.6f}",
            f"- swarm_p2p_success_rate: {row['swarm_p2p_success_rate']:.6f}",
        ]
    )
    return "\n".join(lines) + "\n"


def write_evaluation_report(comparison: EvaluationComparison, out_dir: Path) -> tuple[Path, Path]:
    out_dir.mkdir(parents=True, exist_ok=True)
    summary_path = out_dir / "evaluation_summary.csv"
    report_path = out_dir / "swarm_abr_eval.md"
    pd.DataFrame([comparison.to_summary_row()]).to_csv(summary_path, index=False)
    report_path.write_text(build_markdown_report(comparison), encoding="utf-8")
    (out_dir / "evaluation_inputs.json").write_text(
        json.dumps({"scenario": asdict(comparison.scenario)}, indent=2),
        encoding="utf-8",
    )
    return summary_path, report_path


def _read_summary(path: Path) -> dict[str, Any]:
    with path.open() as f:
        payload = json.load(f)
    if not isinstance(payload, Mapping):
        raise ValueError(f"summary must be a JSON object: {path}")
    return dict(payload)


def _metric_row(name: str, cdn_value: Any, swarm_value: Any, delta: Any) -> str:
    return f"| {name} | {_format_value(cdn_value)} | {_format_value(swarm_value)} | {_format_value(delta)} |"


def _format_value(value: Any) -> str:
    if isinstance(value, float):
        return f"{value:.6f}"
    return str(value)
