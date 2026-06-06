from __future__ import annotations

import argparse
import json
import math
import threading
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlencode, urlparse
from urllib.request import urlopen
from xml.etree import ElementTree

from swarm_abr.constants import CHUNK_DURATION_S, VIDEO_BITRATES_KBPS


@dataclass
class OriginStore:
    chunks: dict[tuple[int, int], bytes]

    def put(self, chunk_id: int, quality_idx: int, data: bytes) -> None:
        self.chunks[(chunk_id, quality_idx)] = bytes(data)

    def get(self, chunk_id: int, quality_idx: int) -> bytes | None:
        return self.chunks.get((chunk_id, quality_idx))


@dataclass(frozen=True)
class OriginManifest:
    chunk_sizes_bytes: list[list[int]]
    bitrates_kbps: list[int]
    chunk_duration_s: float


def create_origin_app(store: OriginStore) -> type[BaseHTTPRequestHandler]:
    class OriginHandler(BaseHTTPRequestHandler):
        server_version = "SwarmAbrOrigin/0.1"

        def do_GET(self) -> None:
            parsed = urlparse(self.path)
            if parsed.path == "/sizes":
                self._send_sizes(parsed)
                return
            if parsed.path != "/chunk":
                self.send_error(404)
                return
            query = {key: values[-1] for key, values in parse_qs(parsed.query).items()}
            try:
                chunk_id = int(query["chunk_id"])
                quality_idx = int(query["quality_idx"])
            except (KeyError, ValueError):
                self.send_error(400)
                return
            data = store.get(chunk_id, quality_idx)
            if data is None:
                self.send_error(404)
                return
            try:
                start = int(query.get("start", "0"))
                end = int(query.get("end", str(len(data))))
            except ValueError:
                self.send_error(400)
                return
            if start < 0 or end < start or end > len(data):
                self.send_error(416)
                return
            data = data[start:end]
            self.send_response(200)
            self.send_header("content-type", "application/octet-stream")
            self.send_header("content-length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def _send_sizes(self, parsed) -> None:
            query = {key: values[-1] for key, values in parse_qs(parsed.query).items()}
            try:
                chunk_id = int(query["chunk_id"])
                qualities = int(query["qualities"])
            except (KeyError, ValueError):
                self.send_error(400)
                return
            sizes = []
            for quality_idx in range(qualities):
                data = store.get(chunk_id, quality_idx)
                if data is None:
                    self.send_error(404)
                    return
                sizes.append(len(data))
            body = json.dumps({"chunk_id": chunk_id, "sizes": sizes}, separators=(",", ":")).encode("utf-8")
            self.send_response(200)
            self.send_header("content-type", "application/json")
            self.send_header("content-length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, format: str, *args: object) -> None:
            return

    return OriginHandler


class OriginServer:
    def __init__(self, store: OriginStore, host: str = "127.0.0.1", port: int = 0) -> None:
        self.store = store
        self.server = ThreadingHTTPServer((host, port), create_origin_app(store))
        self.thread: threading.Thread | None = None

    @property
    def url(self) -> str:
        host, port = self.server.server_address[:2]
        return f"http://{host}:{port}"

    def start(self) -> None:
        if self.thread is None:
            self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
            self.thread.start()

    def stop(self) -> None:
        self.server.shutdown()
        self.server.server_close()
        if self.thread is not None:
            self.thread.join(timeout=2.0)
            self.thread = None


def fetch_chunk(base_url: str, chunk_id: int, quality_idx: int, timeout_s: float = 5.0) -> bytes:
    url = f"{base_url}/chunk?chunk_id={chunk_id}&quality_idx={quality_idx}"
    with urlopen(url, timeout=timeout_s) as response:
        return response.read()


def fetch_chunk_range(
    base_url: str,
    chunk_id: int,
    quality_idx: int,
    start: int,
    end: int,
    timeout_s: float = 5.0,
) -> bytes:
    query = urlencode(
        {
            "chunk_id": chunk_id,
            "quality_idx": quality_idx,
            "start": start,
            "end": end,
        }
    )
    with urlopen(f"{base_url}/chunk?{query}", timeout=timeout_s) as response:
        return response.read()


def fetch_chunk_sizes(base_url: str, chunk_id: int, qualities: int, timeout_s: float = 5.0) -> list[int]:
    query = urlencode({"chunk_id": chunk_id, "qualities": qualities})
    with urlopen(f"{base_url}/sizes?{query}", timeout=timeout_s) as response:
        payload = json.loads(response.read().decode("utf-8"))
    return [int(size) for size in payload["sizes"]]


def parse_bitrates_kbps(value: str | Sequence[int]) -> list[int]:
    if isinstance(value, str):
        parts = [part.strip() for part in value.split(",") if part.strip()]
        if not parts:
            raise ValueError("bitrate ladder must not be empty")
        bitrates = [int(part) for part in parts]
    else:
        bitrates = [int(item) for item in value]
    if not bitrates or any(bitrate <= 0 for bitrate in bitrates):
        raise ValueError("bitrate ladder must contain positive integers")
    return bitrates


def sizes_from_bitrates_kbps(bitrates_kbps: Sequence[int], chunk_duration_s: float) -> list[int]:
    if chunk_duration_s <= 0:
        raise ValueError("chunk_duration_s must be positive")
    return [max(1, int(math.ceil(float(bitrate) * 1000.0 * chunk_duration_s / 8.0))) for bitrate in bitrates_kbps]


def synthetic_origin_store(
    num_chunks: int,
    qualities: int | None = None,
    base_size: int | None = 1024,
    bitrates_kbps: Sequence[int] | None = None,
    chunk_duration_s: float = CHUNK_DURATION_S,
    chunk_sizes_bytes: Sequence[Sequence[int]] | None = None,
) -> OriginStore:
    if num_chunks <= 0:
        raise ValueError("num_chunks must be positive")
    if qualities is not None and qualities <= 0:
        raise ValueError("qualities must be positive")

    sizes_by_chunk = _resolve_chunk_sizes(
        num_chunks=num_chunks,
        qualities=qualities,
        base_size=base_size,
        bitrates_kbps=bitrates_kbps,
        chunk_duration_s=chunk_duration_s,
        chunk_sizes_bytes=chunk_sizes_bytes,
    )
    store = OriginStore(chunks={})
    for chunk_id, sizes in enumerate(sizes_by_chunk):
        for quality_idx, size in enumerate(sizes):
            pattern = f"chunk={chunk_id};quality={quality_idx};".encode("ascii")
            data = (pattern * ((size // len(pattern)) + 1))[:size]
            store.put(chunk_id, quality_idx, data)
    return store


def _resolve_chunk_sizes(
    num_chunks: int,
    qualities: int | None,
    base_size: int | None,
    bitrates_kbps: Sequence[int] | None,
    chunk_duration_s: float,
    chunk_sizes_bytes: Sequence[Sequence[int]] | None,
) -> list[list[int]]:
    if chunk_sizes_bytes is not None:
        rows = [[int(size) for size in row] for row in chunk_sizes_bytes]
        if len(rows) < num_chunks:
            raise ValueError("manifest has fewer chunk size rows than requested chunks")
        if not rows:
            raise ValueError("chunk_sizes_bytes must not be empty")
        resolved_qualities = qualities or len(rows[0])
        if resolved_qualities <= 0:
            raise ValueError("qualities must be positive")
        selected_rows = []
        for row in rows[:num_chunks]:
            if len(row) < resolved_qualities:
                raise ValueError("manifest chunk size row has fewer qualities than requested")
            selected = row[:resolved_qualities]
            if any(size <= 0 for size in selected):
                raise ValueError("chunk sizes must be positive")
            selected_rows.append(selected)
        return selected_rows

    if bitrates_kbps is not None:
        bitrates = parse_bitrates_kbps(bitrates_kbps)
        resolved_qualities = qualities or len(bitrates)
        if len(bitrates) < resolved_qualities:
            raise ValueError("bitrate ladder has fewer entries than requested qualities")
        ladder = sizes_from_bitrates_kbps(bitrates[:resolved_qualities], chunk_duration_s)
        return [list(ladder) for _ in range(num_chunks)]

    if qualities is None:
        raise ValueError("qualities must be provided when no bitrate ladder or manifest sizes are provided")
    if base_size is None or base_size <= 0:
        raise ValueError("base_size must be positive")
    ladder = [base_size * (quality_idx + 1) for quality_idx in range(qualities)]
    return [list(ladder) for _ in range(num_chunks)]


def load_origin_manifest(
    path: str | Path,
    num_chunks: int | None = None,
    qualities: int | None = None,
    default_chunk_duration_s: float = CHUNK_DURATION_S,
) -> OriginManifest:
    manifest_path = Path(path)
    text = manifest_path.read_text(encoding="utf-8")
    stripped = text.lstrip()
    if stripped.startswith("<"):
        return _load_dash_manifest(text, num_chunks, qualities, default_chunk_duration_s)
    if stripped.startswith("#EXTM3U"):
        return _load_hls_manifest(text, num_chunks, qualities, default_chunk_duration_s)
    return _load_structured_manifest(text, manifest_path, num_chunks, qualities, default_chunk_duration_s)


def _load_structured_manifest(
    text: str,
    path: Path,
    num_chunks: int | None,
    qualities: int | None,
    default_chunk_duration_s: float,
) -> OriginManifest:
    if path.suffix.lower() == ".json":
        payload = json.loads(text)
    else:
        import yaml

        payload = yaml.safe_load(text)
    if not isinstance(payload, Mapping):
        raise ValueError("origin manifest must contain a mapping")
    chunk_duration_s = float(
        payload.get("chunk_duration_s", payload.get("segment_duration_s", default_chunk_duration_s))
    )
    bitrates = _extract_manifest_bitrates(payload)
    chunk_sizes = _extract_manifest_chunk_sizes(payload)
    requested_chunks = num_chunks or int(payload.get("num_chunks", len(chunk_sizes) if chunk_sizes else 1))
    if chunk_sizes is None:
        if not bitrates:
            raise ValueError("manifest must contain bitrates or chunk_sizes_bytes")
        chunk_sizes = [sizes_from_bitrates_kbps(bitrates, chunk_duration_s) for _ in range(requested_chunks)]
    resolved = _slice_manifest_sizes(chunk_sizes, requested_chunks, qualities)
    if not bitrates:
        bitrates = _derive_bitrates_from_sizes(resolved[0], chunk_duration_s)
    if qualities is not None:
        bitrates = bitrates[:qualities]
    return OriginManifest(chunk_sizes_bytes=resolved, bitrates_kbps=bitrates, chunk_duration_s=chunk_duration_s)


def _extract_manifest_bitrates(payload: Mapping[str, Any]) -> list[int]:
    for key in ("bitrates_kbps", "bitrate_kbps", "bandwidths_kbps"):
        if key in payload:
            return parse_bitrates_kbps(payload[key])
    for key in ("bitrates_bps", "bandwidths_bps"):
        if key in payload:
            return [max(1, int(math.ceil(int(value) / 1000.0))) for value in payload[key]]
    representations = payload.get("representations")
    if isinstance(representations, Sequence) and not isinstance(representations, (str, bytes)):
        bitrates = []
        for item in representations:
            if not isinstance(item, Mapping):
                continue
            if "bitrate_kbps" in item:
                bitrates.append(int(item["bitrate_kbps"]))
            elif "bandwidth_kbps" in item:
                bitrates.append(int(item["bandwidth_kbps"]))
            elif "bandwidth" in item:
                bitrates.append(max(1, int(math.ceil(int(item["bandwidth"]) / 1000.0))))
            elif "bandwidth_bps" in item:
                bitrates.append(max(1, int(math.ceil(int(item["bandwidth_bps"]) / 1000.0))))
        if bitrates:
            return parse_bitrates_kbps(bitrates)
    return []


def _extract_manifest_chunk_sizes(payload: Mapping[str, Any]) -> list[list[int]] | None:
    for key in ("chunk_sizes_bytes", "sizes_bytes_by_chunk"):
        if key in payload:
            return [[int(size) for size in row] for row in payload[key]]
    for key in ("chunks", "segments"):
        value = payload.get(key)
        if isinstance(value, Sequence) and not isinstance(value, (str, bytes)):
            rows = []
            for item in value:
                if isinstance(item, Mapping):
                    sizes = item.get("sizes_bytes", item.get("sizes"))
                else:
                    sizes = item
                if sizes is None:
                    continue
                rows.append([int(size) for size in sizes])
            if rows:
                return rows
    return None


def _slice_manifest_sizes(
    chunk_sizes: Sequence[Sequence[int]],
    num_chunks: int,
    qualities: int | None,
) -> list[list[int]]:
    return _resolve_chunk_sizes(
        num_chunks=num_chunks,
        qualities=qualities,
        base_size=None,
        bitrates_kbps=None,
        chunk_duration_s=CHUNK_DURATION_S,
        chunk_sizes_bytes=chunk_sizes,
    )


def _derive_bitrates_from_sizes(sizes: Sequence[int], chunk_duration_s: float) -> list[int]:
    return [max(1, int(round(float(size) * 8.0 / chunk_duration_s / 1000.0))) for size in sizes]


def _load_dash_manifest(
    text: str,
    num_chunks: int | None,
    qualities: int | None,
    default_chunk_duration_s: float,
) -> OriginManifest:
    root = ElementTree.fromstring(text)
    bitrates = [
        max(1, int(math.ceil(int(element.attrib["bandwidth"]) / 1000.0)))
        for element in root.iter()
        if element.tag.rsplit("}", 1)[-1] == "Representation" and "bandwidth" in element.attrib
    ]
    if not bitrates:
        raise ValueError("DASH manifest has no Representation bandwidth values")
    duration_s = default_chunk_duration_s
    for element in root.iter():
        if element.tag.rsplit("}", 1)[-1] == "SegmentTemplate" and "duration" in element.attrib:
            timescale = float(element.attrib.get("timescale", "1"))
            duration_s = float(element.attrib["duration"]) / timescale
            break
    return _manifest_from_bitrates(bitrates, duration_s, num_chunks, qualities)


def _load_hls_manifest(
    text: str,
    num_chunks: int | None,
    qualities: int | None,
    default_chunk_duration_s: float,
) -> OriginManifest:
    bitrates = []
    durations = []
    for line in text.splitlines():
        line = line.strip()
        if line.startswith("#EXT-X-STREAM-INF:"):
            attrs = _parse_hls_attrs(line.split(":", 1)[1])
            if "BANDWIDTH" in attrs:
                bitrates.append(max(1, int(math.ceil(int(attrs["BANDWIDTH"]) / 1000.0))))
        elif line.startswith("#EXTINF:"):
            durations.append(float(line.split(":", 1)[1].split(",", 1)[0]))
    if not bitrates:
        raise ValueError("HLS manifest has no EXT-X-STREAM-INF BANDWIDTH values")
    duration_s = durations[0] if durations else default_chunk_duration_s
    return _manifest_from_bitrates(bitrates, duration_s, num_chunks, qualities)


def _parse_hls_attrs(value: str) -> dict[str, str]:
    attrs = {}
    for part in value.split(","):
        if "=" not in part:
            continue
        key, item = part.split("=", 1)
        attrs[key.strip()] = item.strip().strip('"')
    return attrs


def _manifest_from_bitrates(
    bitrates_kbps: Sequence[int],
    chunk_duration_s: float,
    num_chunks: int | None,
    qualities: int | None,
) -> OriginManifest:
    bitrates = parse_bitrates_kbps(bitrates_kbps)
    if qualities is not None:
        bitrates = bitrates[:qualities]
    chunk_count = num_chunks or 1
    chunk_sizes = [sizes_from_bitrates_kbps(bitrates, chunk_duration_s) for _ in range(chunk_count)]
    return OriginManifest(chunk_sizes_bytes=chunk_sizes, bitrates_kbps=bitrates, chunk_duration_s=chunk_duration_s)


def resolve_origin_ladder(
    num_chunks: int,
    qualities: int | None = None,
    base_size: int | None = None,
    bitrates_kbps: Sequence[int] | None = None,
    chunk_duration_s: float = CHUNK_DURATION_S,
    manifest: str | Path | None = None,
) -> OriginManifest:
    if manifest is not None:
        return load_origin_manifest(
            manifest,
            num_chunks=num_chunks,
            qualities=qualities,
            default_chunk_duration_s=chunk_duration_s,
        )

    if base_size is not None:
        resolved_qualities = qualities or len(VIDEO_BITRATES_KBPS)
        ladder = [base_size * (quality_idx + 1) for quality_idx in range(resolved_qualities)]
        bitrates = _derive_bitrates_from_sizes(ladder, chunk_duration_s)
        manifest_model = OriginManifest(
            chunk_sizes_bytes=[list(ladder) for _ in range(num_chunks)],
            bitrates_kbps=bitrates,
            chunk_duration_s=chunk_duration_s,
        )
        return manifest_model

    bitrates = parse_bitrates_kbps(bitrates_kbps or VIDEO_BITRATES_KBPS)
    resolved_qualities = qualities or len(bitrates)
    if len(bitrates) < resolved_qualities:
        raise ValueError("bitrate ladder has fewer entries than requested qualities")
    selected_bitrates = bitrates[:resolved_qualities]
    ladder = sizes_from_bitrates_kbps(selected_bitrates, chunk_duration_s)
    manifest_model = OriginManifest(
        chunk_sizes_bytes=[list(ladder) for _ in range(num_chunks)],
        bitrates_kbps=selected_bitrates,
        chunk_duration_s=chunk_duration_s,
    )
    return manifest_model


def build_origin_store(
    num_chunks: int,
    qualities: int | None = None,
    base_size: int | None = None,
    bitrates_kbps: Sequence[int] | None = None,
    chunk_duration_s: float = CHUNK_DURATION_S,
    manifest: str | Path | None = None,
) -> tuple[OriginStore, OriginManifest]:
    manifest_model = resolve_origin_ladder(
        num_chunks=num_chunks,
        qualities=qualities,
        base_size=base_size,
        bitrates_kbps=bitrates_kbps,
        chunk_duration_s=chunk_duration_s,
        manifest=manifest,
    )
    store = synthetic_origin_store(
        num_chunks=num_chunks,
        qualities=len(manifest_model.chunk_sizes_bytes[0]),
        base_size=None,
        chunk_sizes_bytes=manifest_model.chunk_sizes_bytes,
    )
    return store, manifest_model


def run_origin(
    host: str = "127.0.0.1",
    port: int = 9100,
    num_chunks: int = 8,
    qualities: int | None = None,
    base_size: int | None = None,
    bitrates_kbps: Sequence[int] | None = None,
    chunk_duration_s: float = CHUNK_DURATION_S,
    manifest: str | Path | None = None,
) -> None:
    store, _ = build_origin_store(
        num_chunks=num_chunks,
        qualities=qualities,
        base_size=base_size,
        bitrates_kbps=bitrates_kbps,
        chunk_duration_s=chunk_duration_s,
        manifest=manifest,
    )
    server = ThreadingHTTPServer((host, port), create_origin_app(store))
    server.serve_forever()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Run a lightweight Swarm-ABR origin server.")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=9100)
    parser.add_argument("--chunks", type=int, default=8)
    parser.add_argument("--qualities", type=int)
    parser.add_argument("--base-size", type=int, help="Use a linear synthetic ladder: base_size * (quality_idx + 1).")
    parser.add_argument(
        "--bitrates-kbps",
        help="Comma-separated bitrate ladder used to synthesize real chunk sizes. Defaults to package video ladder.",
    )
    parser.add_argument("--chunk-duration-s", type=float, default=CHUNK_DURATION_S)
    parser.add_argument("--manifest", type=Path, help="JSON/YAML/DASH/HLS manifest with bitrates or chunk sizes.")
    args = parser.parse_args(argv)
    bitrates = parse_bitrates_kbps(args.bitrates_kbps) if args.bitrates_kbps else None
    run_origin(
        host=args.host,
        port=args.port,
        num_chunks=args.chunks,
        qualities=args.qualities,
        base_size=args.base_size,
        bitrates_kbps=bitrates,
        chunk_duration_s=args.chunk_duration_s,
        manifest=args.manifest,
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
