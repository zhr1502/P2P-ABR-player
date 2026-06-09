import pytest

from swarm_abr.peers import CdnBandwidthEstimator, UcbPeerSelector


def test_ucb_selects_fast_observed_peer() -> None:
    mab = UcbPeerSelector(peer_ids=[1, 2, 3], exploration=0.0)
    mab.observe(1, 0.5)
    mab.observe(2, 3.0)
    mab.observe(3, 1.0)
    assert mab.select_top_n(2) == [2, 3]


def test_eta_global_uses_cdn_bandwidth_and_slowest_parallel_peer_capacity() -> None:
    mab = UcbPeerSelector(peer_ids=[1, 2, 3], exploration=0.0)
    mab.observe(1, 10.0)
    mab.observe(2, 4.0)
    mab.observe(3, 1.0)

    assert mab.eta_global(cdn_bandwidth_mbps=8.0, top_n=2, beta=1.0, penalty=0.0) == 0.0
    assert mab.eta_global(cdn_bandwidth_mbps=16.0, top_n=2, beta=1.0, penalty=0.0) == 1.0


def test_eta_global_applies_beta_and_fixed_penalty() -> None:
    mab = UcbPeerSelector(peer_ids=[1, 2], exploration=0.0)
    mab.observe(1, 4.0)
    mab.observe(2, 4.0)

    assert mab.eta_global(cdn_bandwidth_mbps=16.0, top_n=2, beta=0.5, penalty=3.0) == 3.5


def test_cdn_bandwidth_estimator_uses_harmonic_mean_and_window() -> None:
    estimator = CdnBandwidthEstimator(window=2, initial_mbps=7.0)

    assert estimator.estimate_mbps() == 7.0
    estimator.observe(10.0)
    estimator.observe(20.0)
    assert estimator.estimate_mbps() == pytest.approx(40.0 / 3.0)
    estimator.observe(40.0)
    assert estimator.samples == (20.0, 40.0)
    assert estimator.estimate_mbps() == pytest.approx(80.0 / 3.0)


def test_failed_observation_penalizes_peer() -> None:
    mab = UcbPeerSelector(peer_ids=[1, 2], exploration=0.0, failure_penalty=1.0)
    mab.observe(1, 2.0, success=False)
    mab.observe(2, 1.5, success=True)
    assert mab.select_top_n(1) == [2]
