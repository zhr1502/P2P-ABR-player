import json

import pandas as pd

from swarm_abr.eval.report import EvaluationScenario, build_markdown_report, load_comparison, write_evaluation_report


def test_eval_report_loads_compare_outputs_and_computes_deltas(tmp_path) -> None:
    compare_dir = tmp_path / "compare"
    (compare_dir / "cdn_only").mkdir(parents=True)
    (compare_dir / "swarm_p2p").mkdir(parents=True)
    (compare_dir / "cdn_only" / "summary.json").write_text(
        json.dumps({"offload_ratio": 0.0, "qoe": 100.0, "cdn_bytes": 1000, "p2p_bytes": 0}),
        encoding="utf-8",
    )
    (compare_dir / "swarm_p2p" / "summary.json").write_text(
        json.dumps(
            {
                "offload_ratio": 0.6,
                "qoe": 98.0,
                "cdn_bytes": 400,
                "p2p_bytes": 600,
                "ddl_fallback_rate": 0.1,
                "p2p_success_rate": 0.9,
            }
        ),
        encoding="utf-8",
    )
    comparison = load_comparison(compare_dir, EvaluationScenario("lan", clients=4, chunks=8, network="lan"))
    assert comparison.offload_gain == 0.6
    assert comparison.qoe_ratio == 0.98
    assert comparison.server_byte_reduction == 0.6
    assert "server_byte_reduction" in build_markdown_report(comparison)

    summary_path, report_path = write_evaluation_report(comparison, tmp_path / "out")
    summary = pd.read_csv(summary_path)
    assert summary.loc[0, "swarm_offload_ratio"] == 0.6
    assert report_path.read_text(encoding="utf-8").startswith("# Swarm-ABR Evaluation Report")
