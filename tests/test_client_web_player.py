import json
import threading
import time
from urllib.error import HTTPError
from urllib.request import urlopen

from swarm_abr.client.client import ClientConfig, SwarmClient
from swarm_abr.client.runner import start_local_runtime
from swarm_abr.client.web_player import (
    InitSegmentStore,
    SegmentTimeline,
    WebPlayerServer,
    _open_player_url,
    build_parser,
)
from swarm_abr.config import SwarmAbrConfig
from swarm_abr.net.origin import OriginServer, fetch_chunk, m4s_origin_store


def test_segment_timeline_waits_for_append_and_exposes_entries() -> None:
    timeline = SegmentTimeline()
    observed: list[int] = []

    thread = threading.Thread(target=lambda: observed.append(timeline.wait_for(0, timeout=1.0)))
    thread.start()
    time.sleep(0.02)
    timeline.append(3, 1, b"segment")
    thread.join(timeout=1.0)

    assert observed == [1]
    assert timeline.count == 1
    assert timeline.entry(0) == (3, 1, b"segment")


def test_init_segment_store_fetches_headers_from_origin_by_mpd_bitrate_order(tmp_path) -> None:
    root = tmp_path / "video_server"
    for dirname, header in (("video1", b"high-init"), ("video2", b"low-init")):
        (root / dirname).mkdir(parents=True)
        (root / dirname / "Header.m4s").write_bytes(header)
        (root / dirname / "1.m4s").write_bytes(f"{dirname}-segment".encode("ascii"))
    (root / "Manifest.mpd").write_text(
        """<?xml version="1.0"?>
<MPD xmlns="urn:mpeg:dash:schema:mpd:2011">
  <Period>
    <AdaptationSet>
      <SegmentTemplate timescale="1000" duration="4000" startNumber="1" media="$RepresentationID$/$Number$.m4s"/>
      <Representation id="video1" bandwidth="2000000"/>
      <Representation id="video2" bandwidth="500000"/>
    </AdaptationSet>
  </Period>
</MPD>
""",
        encoding="utf-8",
    )

    origin_store, _manifest = m4s_origin_store(root, num_chunks=1)
    origin = OriginServer(origin_store, host="127.0.0.1", port=0)
    origin.start()
    try:
        store = InitSegmentStore(origin.url)
    finally:
        origin.stop()

    assert store.dirs_by_quality == ["video2", "video1"]
    assert store.layout.bitrates_kbps == [500, 2000]
    assert store.layout.chunk_duration_s == 4.0
    assert store.init_for(0) == b"low-init"
    assert store.init_for(1) == b"high-init"


def test_web_player_server_serves_timeline_init_segment_and_html(tmp_path) -> None:
    root = tmp_path / "video_server"
    (root / "video0").mkdir(parents=True)
    (root / "manifest.json").write_text(
        json.dumps({"video_dirs_by_bitrate_index": ["video0"], "bitrates_kbps": [500], "chunk_duration_s": 4.0}),
        encoding="utf-8",
    )
    (root / "video0" / "Header.m4s").write_bytes(b"init")
    (root / "video0" / "1.m4s").write_bytes(b"media")

    origin_store, _manifest = m4s_origin_store(root, num_chunks=1, qualities=1, bitrates_kbps=[500])
    origin = OriginServer(origin_store, host="127.0.0.1", port=0)
    timeline = SegmentTimeline()
    timeline.append(0, 0, b"media")
    origin.start()
    server = WebPlayerServer(origin.url, timeline, host="127.0.0.1", port=0)
    server.start()
    try:
        html = urlopen(server.url, timeout=5.0).read().decode("utf-8")
        payload = json.loads(urlopen(f"{server.url}/timeline?since=0", timeout=5.0).read().decode("utf-8"))
        init = urlopen(f"{server.url}/init?quality_idx=0", timeout=5.0).read()
        segment = urlopen(f"{server.url}/segment?idx=0", timeout=5.0).read()
    finally:
        server.stop()
        origin.stop()

    assert "MediaSource" in html
    assert "Buffer Queue" in html
    assert '"mime_type": "video/mp4; codecs=\\"avc1.4D401E\\""' in html
    assert payload == {
        "count": 1,
        "segments": [
            {
                "idx": 0,
                "chunk_id": 0,
                "quality_idx": 0,
                "bitrate_kbps": 500,
                "duration_s": 4.0,
                "start_s": 0.0,
                "end_s": 4.0,
            }
        ],
    }
    assert init == b"init"
    assert segment == b"media"


def test_web_player_server_rejects_missing_segment_idx(tmp_path) -> None:
    root = tmp_path / "video_server"
    (root / "video0").mkdir(parents=True)
    (root / "manifest.json").write_text(
        json.dumps({"video_dirs_by_bitrate_index": ["video0"], "bitrates_kbps": [500]}),
        encoding="utf-8",
    )
    (root / "video0" / "Header.m4s").write_bytes(b"init")
    (root / "video0" / "1.m4s").write_bytes(b"media")

    origin_store, _manifest = m4s_origin_store(root, num_chunks=1, qualities=1, bitrates_kbps=[500])
    origin = OriginServer(origin_store, host="127.0.0.1", port=0)
    origin.start()
    server = WebPlayerServer(origin.url, SegmentTimeline(), host="127.0.0.1", port=0)
    server.start()
    try:
        try:
            urlopen(f"{server.url}/segment?idx=4", timeout=5.0).read()
        except HTTPError as exc:
            assert exc.code == 404
        else:
            raise AssertionError("missing segment should return 404")
    finally:
        server.stop()
        origin.stop()


def test_swarm_client_pushes_committed_chunks_to_sink() -> None:
    runtime = start_local_runtime("127.0.0.1", chunks=2, qualities=1, ttl_s=30.0)
    timeline = SegmentTimeline()
    expected: list[bytes] = []
    try:
        client = SwarmClient(
            ClientConfig(
                session_id="s",
                client_id="client-0",
                token="token-0",
                tracker_url=runtime.tracker_url,
                origin_url=runtime.origin_url,
                chunks=2,
                p2p_enabled=False,
                log_level="error",
            ),
            SwarmAbrConfig(p2p_enabled=False, w_incentive=0.0),
            chunk_sink=timeline.append,
        )
        events = client.run()
        expected = [fetch_chunk(runtime.origin_url, 0, 0), fetch_chunk(runtime.origin_url, 1, 0)]
    finally:
        runtime.stop()

    assert len(events) == 2
    assert timeline.count == 2
    assert timeline.entry(0) == (0, 0, expected[0])
    assert timeline.entry(1) == (1, 0, expected[1])


def test_web_player_cli_defaults_to_dynamic_port_and_browser_open() -> None:
    parser = build_parser()

    args = parser.parse_args(["--origin-url", "http://origin", "--tracker-url", "http://tracker"])
    assert args.player_port == 0
    assert args.open_browser is True

    args = parser.parse_args(
        [
            "--origin-url",
            "http://origin",
            "--tracker-url",
            "http://tracker",
            "--player-port",
            "9876",
            "--no-open-browser",
        ]
    )
    assert args.player_port == 9876
    assert args.open_browser is False


def test_open_player_url_uses_loopback_for_wildcard_host(monkeypatch) -> None:
    opened: list[tuple[str, int, bool]] = []

    def fake_open(url: str, new: int = 0, autoraise: bool = True) -> bool:
        opened.append((url, new, autoraise))
        return True

    monkeypatch.setattr("swarm_abr.client.web_player.webbrowser.open", fake_open)

    assert _open_player_url("http://0.0.0.0:23456", enabled=True) is True
    assert opened == [("http://127.0.0.1:23456", 2, True)]

    assert _open_player_url("http://127.0.0.1:23456", enabled=False) is False
    assert opened == [("http://127.0.0.1:23456", 2, True)]
