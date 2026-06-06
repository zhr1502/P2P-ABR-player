from __future__ import annotations

import argparse
import json
import threading
from http.server import ThreadingHTTPServer
from urllib.parse import urlencode
from urllib.request import Request, urlopen

from swarm_abr.net.micro_fetch import fetch_chunk_via_peers
from swarm_abr.net.models import ChunkKey, PeerInfo
from swarm_abr.net.origin import OriginServer, fetch_chunk, synthetic_origin_store
from swarm_abr.net.serve import ChunkStore, UploadService, micro_range
from swarm_abr.net.tracker import TrackerState, create_tracker_app
from swarm_abr.net.transport import TcpDirectTransport


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Run a local P2 TCP/Tracker smoke test.")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--micro-chunks", type=int, default=4)
    args = parser.parse_args(argv)

    origin_store = synthetic_origin_store(num_chunks=1, qualities=1, base_size=8192)
    origin = OriginServer(origin_store, host=args.host, port=0)
    origin.start()

    tracker_state = TrackerState(ttl_s=30.0)
    tracker = ThreadingHTTPServer((args.host, 0), create_tracker_app(tracker_state))
    tracker_thread = threading.Thread(target=tracker.serve_forever, daemon=True)
    tracker_thread.start()
    tracker_url = f"http://{tracker.server_address[0]}:{tracker.server_address[1]}"

    store_a = ChunkStore(ttl_s=30.0)
    data = fetch_chunk(origin.url, 0, 0)
    store_a.put(0, 0, data)
    upload_a = UploadService(store_a, client_id="A", token="token-a", host=args.host, port=0)
    upload_a.start()

    store_b = ChunkStore(ttl_s=30.0)
    upload_b = UploadService(store_b, client_id="B", token="token-b", host=args.host, port=0)
    upload_b.start()

    try:
        _post(
            f"{tracker_url}/register",
            {
                "session_id": "smoke",
                "client_id": "A",
                "token": "token-a",
                "playhead_s": 0.0,
                "candidates": [upload_a.candidate()],
            },
        )
        _post(
            f"{tracker_url}/register",
            {
                "session_id": "smoke",
                "client_id": "B",
                "token": "token-b",
                "playhead_s": 0.5,
                "candidates": [upload_b.candidate()],
            },
        )
        _post(
            f"{tracker_url}/chunks",
            {
                "session_id": "smoke",
                "client_id": "A",
                "token": "token-a",
                "chunk_id": 0,
                "quality_idx": 0,
            },
        )

        peers = _get(
            f"{tracker_url}/chunk_peers?"
            + urlencode(
                {
                    "session_id": "smoke",
                    "client_id": "B",
                    "token": "token-b",
                    "chunk_id": 0,
                    "quality_idx": 0,
                }
            )
        )["peers"]
        if not peers:
            raise RuntimeError("tracker returned no chunk peers")
        peer = PeerInfo.from_mapping(peers[0])
        transport = TcpDirectTransport(connect_timeout_s=1.0)
        payload = transport.request(peer, ChunkKey(0, 0, 0), micro_chunks=args.micro_chunks, deadline_s=2.0)
        start, end = micro_range(len(data), 0, args.micro_chunks)
        if payload != data[start:end]:
            raise RuntimeError("P2P micro-chunk does not match origin bytes")
        assembled = fetch_chunk_via_peers([peer], origin.url, 0, 0, args.micro_chunks, deadline_s=2.0)
        if assembled.data != data:
            raise RuntimeError("assembled P2P+CDN chunk does not match origin bytes")
        cdn_payload = fetch_chunk(origin.url, 0, 0)
        if cdn_payload != data:
            raise RuntimeError("origin fallback bytes changed")

        print(
            json.dumps(
                {
                    "ok": True,
                    "tracker": tracker_url,
                    "origin": origin.url,
                    "p2p_peer": peer.client_id,
                    "micro_bytes": len(payload),
                    "assembled_p2p_bytes": assembled.p2p_bytes,
                    "assembled_cdn_bytes": assembled.cdn_bytes,
                    "origin_bytes": len(cdn_payload),
                },
                indent=2,
            )
        )
        return 0
    finally:
        upload_a.stop()
        upload_b.stop()
        tracker.shutdown()
        tracker.server_close()
        tracker_thread.join(timeout=2.0)
        origin.stop()


def _post(url: str, payload: dict) -> dict:
    body = json.dumps(payload).encode("utf-8")
    request = Request(url, data=body, headers={"content-type": "application/json"}, method="POST")
    with urlopen(request, timeout=5.0) as response:
        return json.loads(response.read().decode("utf-8"))


def _get(url: str) -> dict:
    with urlopen(url, timeout=5.0) as response:
        return json.loads(response.read().decode("utf-8"))


if __name__ == "__main__":
    raise SystemExit(main())
