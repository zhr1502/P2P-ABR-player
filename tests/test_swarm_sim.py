from dataclasses import replace

from swarm_abr.config import SwarmAbrConfig
from swarm_abr.sim import SwarmSimulator, make_staggered_workload


def test_cdn_only_simulation_has_zero_offload() -> None:
    workload = make_staggered_workload(num_clients=3, num_chunks=6, stagger_s=2.0, cdn_capacity_mbps=8.0)
    result = SwarmSimulator(workload, SwarmAbrConfig(p2p_enabled=False)).run()
    assert result.summary["offload_ratio"] == 0.0
    assert len(result.events) == 18


def test_swarm_simulation_offloads_in_staggered_workload() -> None:
    workload = make_staggered_workload(
        num_clients=4,
        num_chunks=8,
        stagger_s=4.0,
        cdn_capacity_mbps=8.0,
        peer_upload_mbps=5.0,
        seed=3,
    )
    config = SwarmAbrConfig(w_incentive=6.0, base_deadline_s=2.0, mab_initial_rate_mbps=5.0)
    result = SwarmSimulator(workload, config).run()
    assert result.summary["offload_ratio"] > 0.0
    assert result.summary["p2p_bytes"] > 0


def test_slow_peer_triggers_ddl_fallback() -> None:
    workload = make_staggered_workload(
        num_clients=2,
        num_chunks=4,
        stagger_s=4.0,
        cdn_capacity_mbps=20.0,
        peer_upload_mbps=0.05,
        seed=4,
    )
    config = SwarmAbrConfig(
        w_incentive=8.0,
        eta_penalty=0.0,
        base_deadline_s=0.05,
        micro_chunks=1,
        mab_initial_rate_mbps=1.0,
    )
    result = SwarmSimulator(workload, config).run()
    assert result.summary["ddl_fallback_rate"] > 0.0


def test_simulation_marks_stale_cdn_and_probes_next_p2p_chunk() -> None:
    workload = make_staggered_workload(
        num_clients=2,
        num_chunks=4,
        stagger_s=4.0,
        cdn_capacity_mbps=20.0,
        peer_upload_mbps=20.0,
        seed=6,
    )
    config = SwarmAbrConfig(
        w_incentive=20.0,
        eta_penalty=0.0,
        base_deadline_s=2.0,
        micro_chunks=2,
        mab_initial_rate_mbps=20.0,
        cdn_probe_interval_chunks=1,
    )

    result = SwarmSimulator(workload, config).run()
    p2p_with_cdn = result.events[(result.events["source"] == "P2P") & (result.events["cdn_bytes"] > 0)]
    assert not p2p_with_cdn.empty
    assert not bool(p2p_with_cdn["ddl_fallback"].any())


def test_higher_w_does_not_reduce_policy_level_offload_in_same_workload() -> None:
    workload = make_staggered_workload(
        num_clients=4,
        num_chunks=8,
        stagger_s=4.0,
        cdn_capacity_mbps=8.0,
        peer_upload_mbps=5.0,
        seed=5,
    )
    low = SwarmSimulator(workload, replace(SwarmAbrConfig(), w_incentive=0.0, mab_initial_rate_mbps=5.0)).run()
    high = SwarmSimulator(workload, replace(SwarmAbrConfig(), w_incentive=6.0, mab_initial_rate_mbps=5.0)).run()
    assert high.summary["offload_ratio"] >= low.summary["offload_ratio"]
