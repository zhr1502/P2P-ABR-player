import concurrent.futures
import socket
import time

from swarm_abr.net.models import ChunkKey, PeerInfo
from swarm_abr.net.pool import PeerConnectionPool
from swarm_abr.net.serve import ChunkStore, UploadService, micro_range


def make_peer(service: UploadService, token: str = "secret") -> PeerInfo:
    return PeerInfo.from_mapping(
        {
            "client_id": service.client_id,
            "token": token,
            "playhead_s": 0.0,
            "candidates": [service.candidate()],
        }
    )


def make_service(client_id: str = "peer-a", token: str = "secret", data: bytes = b"abcdefghijklmnopqrstuvwxyz") -> UploadService:
    store = ChunkStore(ttl_s=30.0)
    store.put(0, 0, data)
    store.put(0, 2, data.upper())
    return UploadService(store, client_id=client_id, token=token, host="127.0.0.1", port=0)


def test_have_end_to_end_and_qualities_for() -> None:
    service = make_service()
    assert service.store.qualities_for(0) == [0, 2]
    assert service.store.qualities_for(1) == []
    service.start()
    try:
        pool = PeerConnectionPool()
        peer = make_peer(service)
        pool.set_members([peer])
        assert pool.have(0, deadline_s=2.0) == {"peer-a": [0, 2]}
    finally:
        pool.close_all()
        service.stop()


def test_pool_reuses_socket_between_have_and_request() -> None:
    service = make_service()
    service.start()
    try:
        pool = PeerConnectionPool()
        peer = make_peer(service)
        pool.set_members([peer])
        assert pool.have(0, deadline_s=2.0)["peer-a"] == [0, 2]
        first_sock = pool.sockets["peer-a"]
        payload = pool.request(peer, ChunkKey(0, 0, 0), micro_chunks=1, deadline_s=2.0)
        assert payload == b"abcdefghijklmnopqrstuvwxyz"
        assert pool.sockets["peer-a"] is first_sock
    finally:
        pool.close_all()
        service.stop()


def test_pool_serializes_same_peer_concurrent_have_and_request() -> None:
    data = b"0123456789abcdef"
    service = make_service(data=data)
    service.start()
    try:
        pool = PeerConnectionPool()
        peer = make_peer(service)
        pool.set_members([peer])

        def call(idx: int) -> bytes | list[int]:
            if idx % 2 == 0:
                return pool.have(0, deadline_s=2.0)["peer-a"]
            return pool.request(peer, ChunkKey(0, 0, idx % 4), micro_chunks=4, deadline_s=2.0)

        with concurrent.futures.ThreadPoolExecutor(max_workers=8) as executor:
            results = list(executor.map(call, range(20)))
        assert [0, 2] in results
        for idx in (1, 3):
            start, end = micro_range(len(data), idx, 4)
            assert data[start:end] in results
    finally:
        pool.close_all()
        service.stop()


def test_pool_retries_stale_reused_socket_once() -> None:
    service = make_service()
    service.start()
    try:
        pool = PeerConnectionPool()
        peer = make_peer(service)
        pool.set_members([peer])
        assert pool.have(0, deadline_s=2.0)["peer-a"] == [0, 2]
        stale = pool.sockets["peer-a"]
        stale.shutdown(socket.SHUT_RDWR)
        stale.close()
        payload = pool.request(peer, ChunkKey(0, 0, 0), micro_chunks=1, deadline_s=2.0)
        assert payload == b"abcdefghijklmnopqrstuvwxyz"
        assert pool.sockets["peer-a"] is not stale
    finally:
        pool.close_all()
        service.stop()


def test_pool_set_members_evicts_unused_but_keeps_used_since_refresh_once() -> None:
    first = make_service(client_id="peer-a")
    second = make_service(client_id="peer-b")
    first.start()
    second.start()
    try:
        pool = PeerConnectionPool()
        peer_a = make_peer(first)
        peer_b = make_peer(second)
        pool.set_members([peer_a, peer_b])
        pool.request(peer_b, ChunkKey(0, 0, 0), micro_chunks=1, deadline_s=2.0)
        pool.set_members([peer_a])
        assert "peer-a" in pool.peers
        assert "peer-b" in pool.peers
        pool.set_members([peer_a])
        assert "peer-b" not in pool.peers
        assert "peer-b" not in pool.locks
    finally:
        pool.close_all()
        first.stop()
        second.stop()


def test_pool_have_skips_failed_member_but_keeps_membership() -> None:
    service = make_service(client_id="peer-a")
    service.start()
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.bind(("127.0.0.1", 0))
    bad_port = sock.getsockname()[1]
    sock.close()
    try:
        pool = PeerConnectionPool()
        good = make_peer(service)
        bad = PeerInfo.from_mapping(
            {
                "client_id": "bad",
                "token": "secret",
                "playhead_s": 0.0,
                "candidates": [{"type": "host", "ip": "127.0.0.1", "port": bad_port, "family": "ipv4"}],
            }
        )
        pool.set_members([good, bad])
        assert pool.have(0, deadline_s=0.2) == {"peer-a": [0, 2]}
        assert pool.members == {"peer-a", "bad"}
        assert "bad" not in pool.sockets
    finally:
        pool.close_all()
        service.stop()
