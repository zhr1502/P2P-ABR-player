import pytest

from swarm_abr.net.models import Candidate
from swarm_abr.net.tracker import TrackerState


def candidate(port: int) -> Candidate:
    return Candidate(ip="127.0.0.1", port=port, family="ipv4")


def test_tracker_registers_swarm_and_chunk_peers() -> None:
    tracker = TrackerState(ttl_s=30.0)
    tracker.register("s", "A", "ta", 10.0, (candidate(10001),), now_s=100.0)
    tracker.register("s", "B", "tb", 12.0, (candidate(10002),), now_s=100.0)
    tracker.register("s", "C", "tc", 40.0, (candidate(10003),), now_s=100.0)
    peers = tracker.swarm("s", "A", "ta", limit=2, now_s=101.0)
    assert [peer.client_id for peer in peers] == ["B", "C"]

    tracker.register_chunk("s", "B", "tb", chunk_id=3, quality_idx=1, download_ts_s=101.0)
    owners = tracker.chunk_peers("s", "A", "ta", chunk_id=3, quality_idx=1, now_s=101.0)
    assert [peer.client_id for peer in owners] == ["B"]
    assert owners[0].candidates[0].port == 10002


def test_tracker_expires_chunk_records_by_ttl() -> None:
    tracker = TrackerState(ttl_s=5.0)
    tracker.register("s", "A", "ta", 0.0, (candidate(10001),), now_s=100.0)
    tracker.register("s", "B", "tb", 0.0, (candidate(10002),), now_s=100.0)
    tracker.register_chunk("s", "B", "tb", chunk_id=1, quality_idx=0, download_ts_s=100.0)
    tracker.expire(now_s=106.0)
    assert tracker.chunk_peers("s", "A", "ta", chunk_id=1, quality_idx=0, now_s=106.0) == []


def test_tracker_rejects_invalid_token() -> None:
    tracker = TrackerState()
    tracker.register("s", "A", "ta", 0.0, (candidate(10001),), now_s=100.0)
    with pytest.raises(PermissionError):
        tracker.heartbeat("s", "A", "wrong", 1.0, now_s=101.0)
