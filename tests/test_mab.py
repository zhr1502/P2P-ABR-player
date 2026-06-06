from swarm_abr.peers import UcbPeerSelector


def test_ucb_selects_fast_observed_peer() -> None:
    mab = UcbPeerSelector(peer_ids=[1, 2, 3], exploration=0.0)
    mab.observe(1, 0.5)
    mab.observe(2, 3.0)
    mab.observe(3, 1.0)
    assert mab.select_top_n(2) == [2, 3]


def test_eta_global_uses_top_n_capacity() -> None:
    mab = UcbPeerSelector(peer_ids=[1, 2], exploration=0.0)
    mab.observe(1, 2.0)
    mab.observe(2, 2.0)
    assert mab.eta_global(target_bitrate_mbps=2.0, top_n=2, beta=1.0, penalty=0.0) == 0.0
    assert mab.eta_global(target_bitrate_mbps=8.0, top_n=2, beta=1.0, penalty=0.0) == 1.0


def test_failed_observation_penalizes_peer() -> None:
    mab = UcbPeerSelector(peer_ids=[1, 2], exploration=0.0, failure_penalty=1.0)
    mab.observe(1, 2.0, success=False)
    mab.observe(2, 1.5, success=True)
    assert mab.select_top_n(1) == [2]
