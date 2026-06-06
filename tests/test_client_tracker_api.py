from http.server import ThreadingHTTPServer
import threading

from swarm_abr.client.tracker_api import (
    get_chunk_peers,
    get_swarm,
    get_tracker_config,
    heartbeat,
    join_session,
    register_chunk,
    register_client,
)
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


def test_tracker_config_exposes_ttl_for_clients() -> None:
    state = TrackerState(ttl_s=12.5, client_timeout_s=33.0)
    server = ThreadingHTTPServer(("127.0.0.1", 0), create_tracker_app(state))
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    url = f"http://{server.server_address[0]}:{server.server_address[1]}"
    try:
        assert get_tracker_config(url) == {"ttl_s": 12.5, "client_timeout_s": 33.0}
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=2.0)


def test_tracker_join_issues_unique_identity() -> None:
    state = TrackerState()
    server = ThreadingHTTPServer(("127.0.0.1", 0), create_tracker_app(state))
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    url = f"http://{server.server_address[0]}:{server.server_address[1]}"
    try:
        first = join_session(url, session_id="movie-a", client_id_prefix="viewer")
        second = join_session(url, session_id="movie-a", client_id_prefix="viewer")
        assert first["session_id"] == "movie-a"
        assert second["session_id"] == "movie-a"
        assert first["client_id"] == "viewer-0"
        assert second["client_id"] == "viewer-1"
        assert first["token"] != second["token"]
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=2.0)
