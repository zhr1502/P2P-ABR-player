import json

from swarm_abr.constants import VIDEO_BITRATES_KBPS
from swarm_abr.net.origin import (
    OriginServer,
    build_origin_store,
    fetch_chunk,
    fetch_chunk_range,
    fetch_chunk_sizes,
    load_origin_manifest,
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
