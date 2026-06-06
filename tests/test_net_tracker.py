from http.server import ThreadingHTTPServer
import logging
import threading
import time

import pytest

from swarm_abr.client.tracker_api import get_tracker_config, register_client
from swarm_abr.net.models import Candidate
from swarm_abr.net.runtime_logging import configure_event_logger, log_event
from swarm_abr.net.tracker import TrackerState, create_tracker_app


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


def test_tracker_background_expirer_removes_stale_clients_and_owned_chunks() -> None:
    tracker = TrackerState(ttl_s=100.0, client_timeout_s=0.05)
    now = time.time()
    tracker.register("s", "A", "ta", 0.0, (candidate(10001),), now_s=now)
    tracker.register("s", "B", "tb", 0.0, (candidate(10002),), now_s=now)
    tracker.register_chunk("s", "B", "tb", chunk_id=1, quality_idx=0, download_ts_s=now)

    tracker.start_expirer(interval_s=0.01)
    try:
        time.sleep(0.2)
        with tracker._lock:
            assert tracker._clients == {}
            assert tracker._chunks == []
    finally:
        tracker.stop_expirer()


def test_tracker_rejects_late_heartbeat_after_timeout() -> None:
    tracker = TrackerState(client_timeout_s=5.0)
    tracker.register("s", "A", "ta", 0.0, (candidate(10001),), now_s=100.0)
    with pytest.raises(KeyError):
        tracker.heartbeat("s", "A", "ta", 0.0, now_s=106.0)


def test_tracker_rejects_invalid_token() -> None:
    tracker = TrackerState()
    tracker.register("s", "A", "ta", 0.0, (candidate(10001),), now_s=100.0)
    with pytest.raises(PermissionError):
        tracker.heartbeat("s", "A", "wrong", 1.0, now_s=101.0)


def test_tracker_prints_plain_text_events_to_stdout(capsys) -> None:
    logger = configure_event_logger("test.tracker.events", level="debug", color=False)
    state = TrackerState(ttl_s=11.0, logger=logger)
    server = ThreadingHTTPServer(("127.0.0.1", 0), create_tracker_app(state, logger=logger))
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    url = f"http://{server.server_address[0]}:{server.server_address[1]}"
    try:
        assert get_tracker_config(url)["ttl_s"] == 11.0
        register_client(
            url,
            "s",
            "A",
            "ta",
            0.0,
            [{"type": "host", "ip": "127.0.0.1", "port": 10001, "family": "ipv4"}],
        )
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=2.0)

    text = capsys.readouterr().out
    assert "tracker_http" in text
    assert "tracker_register" in text
    assert "[DEBUG]" in text
    assert "[INFO]" in text
    assert "{" not in text


def test_log_event_plain_text_format_and_level_filter(capsys) -> None:
    logger = configure_event_logger("test.plain.log", level="info", color=False)
    log_event(logger, "hidden_debug", level="debug")
    log_event(logger, "tracker_test", client_id="A", rate=1.25)
    logging.shutdown()

    text = capsys.readouterr().out
    assert "hidden_debug" not in text
    assert "[INFO]" in text
    assert "tracker_test" in text
    assert "client_id=A" in text
    assert "rate=1.25" in text


def test_log_event_can_highlight(capsys) -> None:
    logger = configure_event_logger("test.highlight.log", level="debug", color=True)
    log_event(logger, "highlight_test", level="warning")

    text = capsys.readouterr().out
    assert "\033[" in text
    assert "[WARN]" in text
    assert "highlight_test" in text
    assert "\033[1;33m[WARN]\033[0m" in text
