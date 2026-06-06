import json
from urllib.request import urlopen

from swarm_abr.constants import VIDEO_BITRATES_KBPS
from swarm_abr.net.origin import (
    OriginServer,
    build_origin_store,
    fetch_chunk,
    fetch_chunk_range,
    fetch_chunk_sizes,
    fetch_origin_manifest,
    load_origin_manifest,
    m4s_origin_store,
    sizes_from_bitrates_kbps,
    synthetic_origin_store,
)


def test_origin_server_serves_chunk_bytes() -> None:
    store = synthetic_origin_store(num_chunks=2, qualities=2, base_size=512)
    server = OriginServer(store, host="127.0.0.1", port=0)
    server.start()
    try:
        assert fetch_chunk(server.url, 1, 1) == store.get(1, 1)
        assert fetch_chunk_range(server.url, 1, 1, 10, 20) == (store.get(1, 1) or b"")[10:20]
        assert fetch_chunk_sizes(server.url, 1, 2) == [len(store.get(1, 0) or b""), len(store.get(1, 1) or b"")]
        manifest = fetch_origin_manifest(server.url)
        assert manifest.chunk_sizes_bytes == [[512, 1024], [512, 1024]]
    finally:
        server.stop()


def test_origin_default_ladder_uses_video_bitrates() -> None:
    store, manifest = build_origin_store(num_chunks=2)
    expected = sizes_from_bitrates_kbps(VIDEO_BITRATES_KBPS, 4.0)
    assert manifest.bitrates_kbps == VIDEO_BITRATES_KBPS
    assert manifest.chunk_sizes_bytes[0] == expected
    assert [len(store.get(0, quality_idx) or b"") for quality_idx in range(len(expected))] == expected


def test_origin_manifest_can_provide_exact_chunk_sizes(tmp_path) -> None:
    path = tmp_path / "manifest.json"
    path.write_text(
        json.dumps(
            {
                "chunk_duration_s": 2.0,
                "bitrates_kbps": [400, 900],
                "chunk_sizes_bytes": [[100_000, 225_000], [110_000, 240_000]],
            }
        ),
        encoding="utf-8",
    )

    manifest = load_origin_manifest(path, num_chunks=2, qualities=2)
    store, loaded = build_origin_store(num_chunks=2, qualities=2, manifest=path)

    assert manifest.chunk_duration_s == 2.0
    assert loaded.bitrates_kbps == [400, 900]
    assert loaded.chunk_sizes_bytes == [[100_000, 225_000], [110_000, 240_000]]
    assert len(store.get(1, 1) or b"") == 240_000


def test_origin_can_serve_m4s_video_directory(tmp_path) -> None:
    root = tmp_path / "video_server"
    for dirname in ("video1", "video2"):
        (root / dirname).mkdir(parents=True)
        (root / dirname / "Header.m4s").write_bytes(f"{dirname}-header".encode("ascii"))
    (root / "video1" / "1.m4s").write_bytes(b"low-one")
    (root / "video1" / "2.m4s").write_bytes(b"low-two")
    (root / "video2" / "1.m4s").write_bytes(b"high-one")
    (root / "video2" / "2.m4s").write_bytes(b"high-two")
    (root / "Manifest.mpd").write_text(
        """<?xml version="1.0"?>
<MPD xmlns="urn:mpeg:dash:schema:mpd:2011">
  <Period>
    <AdaptationSet>
      <SegmentTemplate timescale="1000" duration="4000" startNumber="1" media="$RepresentationID$/$Number$.m4s"/>
      <Representation id="video2" bandwidth="2000000"/>
      <Representation id="video1" bandwidth="500000"/>
    </AdaptationSet>
  </Period>
</MPD>
""",
        encoding="utf-8",
    )

    store, manifest = m4s_origin_store(root, num_chunks=2)
    server = OriginServer(store, host="127.0.0.1", port=0)
    server.start()
    try:
        assert manifest.bitrates_kbps == [500, 2000]
        assert manifest.chunk_duration_s == 4.0
        assert manifest.chunk_sizes_bytes == [[7, 8], [7, 8]]
        assert fetch_chunk(server.url, 0, 0) == b"low-one"
        assert fetch_chunk(server.url, 0, 1) == b"high-one"
        assert fetch_chunk_range(server.url, 1, 1, 2, 6) == b"gh-t"
        assert fetch_chunk_sizes(server.url, 0, 2) == [7, 8]
        served_manifest = fetch_origin_manifest(server.url)
        assert served_manifest.bitrates_kbps == [500, 2000]
        assert served_manifest.chunk_sizes_bytes == [[7, 8], [7, 8]]
    finally:
        server.stop()


def test_build_origin_store_accepts_m4s_root(tmp_path) -> None:
    root = tmp_path / "video_sizes"
    manifest_payload = {
        "bitrates_kbps": [500, 750],
        "chunk_duration_s": 4.0,
        "video_dirs_by_bitrate_index": ["video0", "video1"],
    }
    (root / "video0").mkdir(parents=True)
    (root / "video1").mkdir(parents=True)
    (root / "manifest.json").write_text(json.dumps(manifest_payload), encoding="utf-8")
    (root / "video0" / "1.m4s").write_bytes(b"a" * 3)
    (root / "video1" / "1.m4s").write_bytes(b"b" * 5)

    store, manifest = build_origin_store(num_chunks=1, m4s_root=root)

    assert manifest.bitrates_kbps == [500, 750]
    assert manifest.chunk_sizes_bytes == [[3, 5]]
    assert store.size(0, 0) == 3
    assert store.get(0, 1) == b"b" * 5


def test_m4s_origin_uses_all_available_chunks_when_unspecified(tmp_path) -> None:
    root = tmp_path / "video_sizes"
    (root / "video0").mkdir(parents=True)
    (root / "video1").mkdir(parents=True)
    for number in range(1, 4):
        (root / "video0" / f"{number}.m4s").write_bytes(bytes([number]) * number)
        (root / "video1" / f"{number}.m4s").write_bytes(bytes([number + 10]) * (number + 10))

    store, manifest = build_origin_store(num_chunks=None, m4s_root=root)

    assert len(manifest.chunk_sizes_bytes) == 3
    assert manifest.chunk_sizes_bytes == [[1, 11], [2, 12], [3, 13]]
    assert store.get(2, 1) == bytes([13]) * 13


def test_m4s_origin_respects_explicit_chunk_limit(tmp_path) -> None:
    root = tmp_path / "video_sizes"
    (root / "video0").mkdir(parents=True)
    for number in range(1, 4):
        (root / "video0" / f"{number}.m4s").write_bytes(b"x" * number)

    _, manifest = build_origin_store(num_chunks=2, m4s_root=root)

    assert len(manifest.chunk_sizes_bytes) == 2


def test_m4s_origin_caches_file_sizes_at_startup(tmp_path) -> None:
    root = tmp_path / "video_sizes"
    (root / "video0").mkdir(parents=True)
    segment = root / "video0" / "1.m4s"
    segment.write_bytes(b"abc")

    store, manifest = m4s_origin_store(root, num_chunks=1, qualities=1, bitrates_kbps=[500])
    segment.write_bytes(b"abcdef")

    assert manifest.chunk_sizes_bytes == [[3]]
    assert store.size(0, 0) == 3
    assert store.get(0, 0) == b"abcdef"


def test_origin_server_prints_plain_text_events_to_stdout(capsys) -> None:
    from swarm_abr.net.runtime_logging import configure_event_logger

    logger = configure_event_logger("test.origin.events", level="debug", color=False)
    store = synthetic_origin_store(num_chunks=1, qualities=1, base_size=10)
    server = OriginServer(store, host="127.0.0.1", port=0, logger=logger)
    server.start()
    try:
        fetch_origin_manifest(server.url)
        urlopen(f"{server.url}/chunk?chunk_id=0&quality_idx=0", timeout=5.0).read()
    finally:
        server.stop()

    text = capsys.readouterr().out
    assert "origin_start" in text
    assert "origin_manifest" in text
    assert "origin_chunk" in text
    assert "[DEBUG]" in text
    assert "{" not in text
