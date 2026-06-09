from swarm_abr.net.micro_fetch import fetch_chunk_via_peers
from swarm_abr.net.models import PeerInfo
from swarm_abr.net.origin import OriginServer, synthetic_origin_store
from swarm_abr.net.pool import PeerConnectionPool
from swarm_abr.net.serve import ChunkStore, UploadService


def test_fetch_chunk_via_peers_assembles_p2p_and_cdn_fallback() -> None:
    origin_store = synthetic_origin_store(num_chunks=1, qualities=1, base_size=4096)
    origin = OriginServer(origin_store, host="127.0.0.1", port=0)
    origin.start()
    upload_store = ChunkStore(ttl_s=30.0)
    upload_store.put(0, 0, origin_store.get(0, 0) or b"")
    service = UploadService(upload_store, client_id="peer-a", token="secret", host="127.0.0.1", port=0)
    service.start()
    try:
        peer = PeerInfo.from_mapping(
            {
                "client_id": "peer-a",
                "token": "secret",
                "playhead_s": 0.0,
                "candidates": [service.candidate()],
            }
        )
        result = fetch_chunk_via_peers([peer], origin.url, 0, 0, micro_chunks=4, deadline_s=2.0)
        assert result.data == origin_store.get(0, 0)
        assert result.p2p_bytes > 0
        assert result.cdn_bytes > 0
        assert [part.source for part in result.parts] == ["P2P", "CDN", "CDN", "CDN"]
    finally:
        service.stop()
        origin.stop()


def test_fetch_chunk_via_multiple_peers_can_be_fully_p2p() -> None:
    origin_store = synthetic_origin_store(num_chunks=1, qualities=1, base_size=4096)
    origin = OriginServer(origin_store, host="127.0.0.1", port=0)
    origin.start()
    services = []
    peers = []
    try:
        for idx in range(4):
            upload_store = ChunkStore(ttl_s=30.0)
            upload_store.put(0, 0, origin_store.get(0, 0) or b"")
            service = UploadService(
                upload_store,
                client_id=f"peer-{idx}",
                token=f"secret-{idx}",
                host="127.0.0.1",
                port=0,
            )
            service.start()
            services.append(service)
            peers.append(
                PeerInfo.from_mapping(
                    {
                        "client_id": f"peer-{idx}",
                        "token": f"secret-{idx}",
                        "playhead_s": 0.0,
                        "candidates": [service.candidate()],
                    }
                )
            )
        result = fetch_chunk_via_peers(peers, origin.url, 0, 0, micro_chunks=4, deadline_s=2.0)
        assert result.data == origin_store.get(0, 0)
        assert result.p2p_bytes == len(result.data)
        assert result.cdn_bytes == 0
        assert [part.source for part in result.parts] == ["P2P", "P2P", "P2P", "P2P"]
    finally:
        for service in services:
            service.stop()
        origin.stop()


def test_fetch_chunk_via_peers_falls_back_when_peer_request_fails() -> None:
    origin_store = synthetic_origin_store(num_chunks=1, qualities=1, base_size=2048)
    origin = OriginServer(origin_store, host="127.0.0.1", port=0)
    origin.start()
    upload_store = ChunkStore(ttl_s=30.0)
    upload_store.put(0, 0, origin_store.get(0, 0) or b"")
    service = UploadService(upload_store, client_id="peer-a", token="correct-token", host="127.0.0.1", port=0)
    service.start()
    try:
        peer = PeerInfo.from_mapping(
            {
                "client_id": "peer-a",
                "token": "wrong-token",
                "playhead_s": 0.0,
                "candidates": [service.candidate()],
            }
        )
        result = fetch_chunk_via_peers([peer], origin.url, 0, 0, micro_chunks=2, deadline_s=2.0)
        assert result.data == origin_store.get(0, 0)
        assert result.p2p_bytes == 0
        assert result.cdn_bytes == len(result.data)
        assert result.ddl_fallbacks == 1
        assert [part.source for part in result.parts] == ["CDN", "CDN"]
    finally:
        service.stop()
        origin.stop()


def test_fetch_chunk_via_peers_reuses_explicit_pool_between_fetches() -> None:
    origin_store = synthetic_origin_store(num_chunks=1, qualities=1, base_size=4096)
    origin = OriginServer(origin_store, host="127.0.0.1", port=0)
    origin.start()
    upload_store = ChunkStore(ttl_s=30.0)
    upload_store.put(0, 0, origin_store.get(0, 0) or b"")
    service = UploadService(upload_store, client_id="peer-a", token="secret", host="127.0.0.1", port=0)
    service.start()
    pool = PeerConnectionPool()
    try:
        peer = PeerInfo.from_mapping(
            {
                "client_id": "peer-a",
                "token": "secret",
                "playhead_s": 0.0,
                "candidates": [service.candidate()],
            }
        )
        first = fetch_chunk_via_peers([peer], origin.url, 0, 0, micro_chunks=1, deadline_s=2.0, pool=pool)
        sock = pool.sockets["peer-a"]
        second = fetch_chunk_via_peers([peer], origin.url, 0, 0, micro_chunks=1, deadline_s=2.0, pool=pool)
        assert first.data == second.data == origin_store.get(0, 0)
        assert pool.sockets["peer-a"] is sock
    finally:
        pool.close_all()
        service.stop()
        origin.stop()


def test_fetch_chunk_via_peers_can_force_cdn_probe_micro_without_ddl_fallback() -> None:
    origin_store = synthetic_origin_store(num_chunks=1, qualities=1, base_size=4096)
    origin = OriginServer(origin_store, host="127.0.0.1", port=0)
    origin.start()
    services = []
    peers = []
    try:
        for idx in range(4):
            upload_store = ChunkStore(ttl_s=30.0)
            upload_store.put(0, 0, origin_store.get(0, 0) or b"")
            service = UploadService(
                upload_store,
                client_id=f"peer-{idx}",
                token=f"secret-{idx}",
                host="127.0.0.1",
                port=0,
            )
            service.start()
            services.append(service)
            peers.append(
                PeerInfo.from_mapping(
                    {
                        "client_id": f"peer-{idx}",
                        "token": f"secret-{idx}",
                        "playhead_s": 0.0,
                        "candidates": [service.candidate()],
                    }
                )
            )
        result = fetch_chunk_via_peers(
            peers,
            origin.url,
            0,
            0,
            micro_chunks=4,
            deadline_s=2.0,
            cdn_probe_micro_idx=3,
        )
        assert result.data == origin_store.get(0, 0)
        assert result.ddl_fallbacks == 0
        assert result.parts[3].source == "CDN"
        assert result.parts[3].probe
        assert result.parts[3].download_s > 0.0
        assert result.p2p_bytes + result.cdn_bytes == len(result.data)
    finally:
        for service in services:
            service.stop()
        origin.stop()
