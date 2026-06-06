import socket
import time

import pytest

from swarm_abr.net.models import ChunkKey, PeerInfo
from swarm_abr.net.serve import ChunkStore, UploadService, micro_range
from swarm_abr.net.transport import DdlTimeout, TcpDirectTransport


def test_tcp_direct_transport_fetches_micro_chunk() -> None:
    data = b"abcdefghijklmnopqrstuvwxyz"
    store = ChunkStore(ttl_s=30.0)
    store.put(7, 2, data)
    service = UploadService(store, client_id="peer-a", token="secret", host="127.0.0.1", port=0)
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
        payload = TcpDirectTransport().request(peer, ChunkKey(7, 2, 1), micro_chunks=4, deadline_s=2.0)
        start, end = micro_range(len(data), 1, 4)
        assert payload == data[start:end]
    finally:
        service.stop()


def test_tcp_direct_transport_fetches_micro_chunk_over_ipv6_loopback() -> None:
    data = b"ipv6-loopback-data"
    store = ChunkStore(ttl_s=30.0)
    store.put(1, 0, data)
    service = UploadService(store, client_id="peer-v6", token="secret", host="::1", port=0)
    try:
        service.start()
    except OSError as exc:
        pytest.skip(f"IPv6 loopback is unavailable: {exc}")
    try:
        peer = PeerInfo.from_mapping(
            {
                "client_id": "peer-v6",
                "token": "secret",
                "playhead_s": 0.0,
                "candidates": [service.candidate()],
            }
        )
        payload = TcpDirectTransport().request(peer, ChunkKey(1, 0, 0), micro_chunks=1, deadline_s=2.0)
        assert payload == data
    finally:
        service.stop()


def test_tcp_direct_transport_reports_deadline_timeout() -> None:
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.bind(("127.0.0.1", 0))
    sock.listen()
    sock.settimeout(0.2)
    port = sock.getsockname()[1]
    stop = False

    def accept_and_sleep() -> None:
        nonlocal stop
        while not stop:
            try:
                conn, _ = sock.accept()
            except socket.timeout:
                continue
            with conn:
                time.sleep(0.2)

    import threading

    thread = threading.Thread(target=accept_and_sleep, daemon=True)
    thread.start()
    peer = PeerInfo.from_mapping(
        {
            "client_id": "slow",
            "token": "secret",
            "playhead_s": 0.0,
            "candidates": [{"type": "host", "ip": "127.0.0.1", "port": port, "family": "ipv4"}],
        }
    )
    try:
        with pytest.raises(DdlTimeout):
            TcpDirectTransport(connect_timeout_s=0.1).request(peer, ChunkKey(0, 0, 0), 1, deadline_s=0.05)
    finally:
        stop = True
        sock.close()
        thread.join(timeout=1.0)
