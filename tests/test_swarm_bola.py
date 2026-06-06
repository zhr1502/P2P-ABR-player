from dataclasses import replace

from swarm_abr.config import SwarmAbrConfig
from swarm_abr.model import Source, SwarmAbrState
from swarm_abr.policy import CdnOnlyBolaPolicy, SwarmBolaPolicy


def make_state(**overrides) -> SwarmAbrState:
    values = {
        "client_id": 0,
        "chunk_id": 0,
        "timestamp_s": 0.0,
        "q_buffer_s": 4.0,
        "chunk_sizes_bytes": [150_000, 375_000, 600_000, 925_000],
        "eta_global": 0.0,
        "w_incentive": 0.0,
        "gamma": 4.3,
        "p_chunk_s": 4.0,
        "q_max_s": 30.0,
        "last_quality_idx": 0,
        "available_bitrates_kbps": [300, 750, 1200, 1850],
    }
    values.update(overrides)
    return SwarmAbrState(**values)


def test_cdn_only_policy_matches_cdn_score_argmax() -> None:
    policy = CdnOnlyBolaPolicy(SwarmAbrConfig(w_incentive=0.0))
    state = make_state(q_buffer_s=8.0)
    decision = policy.select(state)
    scores = policy.compute_scores(state)
    expected = max(scores, key=lambda score: score.rho_cdn or -1.0).quality_idx
    assert decision.source == Source.CDN
    assert decision.quality_idx == expected


def test_w_incentive_pushes_p2p_when_eta_is_low() -> None:
    config = SwarmAbrConfig(w_incentive=5.0)
    policy = SwarmBolaPolicy(config)
    decision = policy.select(make_state(w_incentive=5.0, eta_global=0.0))
    assert decision.source == Source.P2P


def test_high_eta_pushes_back_to_cdn() -> None:
    config = SwarmAbrConfig(w_incentive=5.0)
    policy = SwarmBolaPolicy(config)
    decision = policy.select(make_state(w_incentive=5.0, eta_global=100.0))
    assert decision.source == Source.CDN


def test_policy_still_selects_argmax_when_scores_are_negative() -> None:
    config = replace(SwarmAbrConfig(), p2p_enabled=False)
    policy = SwarmBolaPolicy(config)
    decision = policy.select(make_state(q_buffer_s=100.0))
    expected = max(decision.scores, key=lambda score: score.rho_cdn or -float("inf")).quality_idx
    assert decision.source == Source.CDN
    assert decision.quality_idx == expected
    assert decision.score is not None and decision.score < 0


def test_p2p_score_monotonic_in_w_and_eta() -> None:
    policy = SwarmBolaPolicy(SwarmAbrConfig(w_incentive=0.0))
    base = make_state(w_incentive=0.0, eta_global=0.0)
    high_w = make_state(w_incentive=3.0, eta_global=0.0)
    high_eta = make_state(w_incentive=3.0, eta_global=3.0)
    base_score = policy.compute_scores(base)[1].rho_p2p
    high_w_score = policy.compute_scores(high_w)[1].rho_p2p
    high_eta_score = policy.compute_scores(high_eta)[1].rho_p2p
    assert high_w_score is not None and base_score is not None and high_eta_score is not None
    assert high_w_score > base_score
    assert high_eta_score < high_w_score
