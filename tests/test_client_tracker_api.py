from http.server import ThreadingHTTPServer
import threading

from swarm_abr.client.tracker_api import get_chunk_peers, get_swarm, heartbeat, register_chunk, register_client
from swarm_abr.net.tracker import TrackerState, create_tracker_app


def test_tracker_http_helpers_round_trip() -> None:
    state = TrackerState(ttl_s=30.0)
    server = ThreadingHTTPServer(("127.0.0.1", 0), create_tracker_app(state))
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    url = f"http://{server.server_address[0]}:{server.server_address[1]}"
    try:
        register_client(
            url,
            "s",
            "A",
            "ta",
            0.0,
            [{"type": "host", "ip": "127.0.0.1", "port": 10001, "family": "ipv4"}],
        )
        register_client(
            url,
            "s",
            "B",
            "tb",
            1.0,
            [{"type": "host", "ip": "127.0.0.1", "port": 10002, "family": "ipv4"}],
        )
        heartbeat(url, "s", "A", "ta", 2.0)
        assert [peer.client_id for peer in get_swarm(url, "s", "A", "ta")] == ["B"]
        register_chunk(url, "s", "B", "tb", 0, 0)
        assert [peer.client_id for peer in get_chunk_peers(url, "s", "A", "ta", 0, 0)] == ["B"]
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=2.0)
