from __future__ import annotations

import argparse
import json
import logging
import math
import threading
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, unquote, urlencode, urlparse
from urllib.request import urlopen
from xml.etree import ElementTree

from swarm_abr.constants import CHUNK_DURATION_S, VIDEO_BITRATES_KBPS
from swarm_abr.net.runtime_logging import configure_event_logger, log_event, null_event_logger

DEFAULT_SYNTHETIC_CHUNKS = 8


@dataclass
class FileChunk:
    path: Path
    size_bytes: int


@dataclass(frozen=True)
class OriginManifest:
    chunk_sizes_bytes: list[list[int]]
    bitrates_kbps: list[int]
    chunk_duration_s: float


@dataclass
class OriginStore:
    chunks: dict[tuple[int, int], bytes]
    files: dict[tuple[int, int], FileChunk] = field(default_factory=dict)
    static_files: dict[str, FileChunk] = field(default_factory=dict)
    manifest: OriginManifest | None = None

    def put(self, chunk_id: int, quality_idx: int, data: bytes) -> None:
        self.chunks[(chunk_id, quality_idx)] = bytes(data)

    def put_file(self, chunk_id: int, quality_idx: int, path: str | Path, size_bytes: int | None = None) -> None:
        file_path = Path(path)
        size = file_path.stat().st_size if size_bytes is None else int(size_bytes)
        self.files[(chunk_id, quality_idx)] = FileChunk(file_path, size)

    def put_static_file(self, url_path: str, path: str | Path, size_bytes: int | None = None) -> None:
        file_path = Path(path)
        normalized = _normalize_static_url_path(url_path)
        if normalized is None:
            raise ValueError(f"invalid static url path: {url_path}")
        size = file_path.stat().st_size if size_bytes is None else int(size_bytes)
        self.static_files[normalized] = FileChunk(file_path, size)

    def get(self, chunk_id: int, quality_idx: int) -> bytes | None:
        key = (chunk_id, quality_idx)
        data = self.chunks.get(key)
        if data is not None:
            return data
        entry = self.files.get(key)
        if entry is None:
            return None
        return entry.path.read_bytes()

    def size(self, chunk_id: int, quality_idx: int) -> int | None:
        key = (chunk_id, quality_idx)
        data = self.chunks.get(key)
        if data is not None:
            return len(data)
        entry = self.files.get(key)
        if entry is None:
            return None
        return entry.size_bytes

    def get_range(self, chunk_id: int, quality_idx: int, start: int, end: int) -> bytes | None:
        key = (chunk_id, quality_idx)
        data = self.chunks.get(key)
        if data is not None:
            return data[start:end]
        entry = self.files.get(key)
        if entry is None:
            return None
        with entry.path.open("rb") as handle:
            handle.seek(start)
            return handle.read(end - start)

    def static_file(self, url_path: str) -> FileChunk | None:
        normalized = _normalize_static_url_path(url_path)
        if normalized is None:
            return None
        return self.static_files.get(normalized)


@dataclass(frozen=True)
class M4sVideoLayout:
    root: Path
    dirs_by_quality: list[str]
    bitrates_kbps: list[int]
    chunk_duration_s: float
    start_number: int = 1


def _normalize_static_url_path(url_path: str) -> str | None:
    rel = unquote(url_path).lstrip("/")
    if not rel or rel.startswith(".") or ".." in Path(rel).parts:
        return None
    return "/" + rel


def create_origin_app(
    store: OriginStore,
    logger: logging.Logger | None = None,
) -> type[BaseHTTPRequestHandler]:
    event_logger = logger or null_event_logger("swarm_abr.origin")

    class OriginHandler(BaseHTTPRequestHandler):
        server_version = "SwarmAbrOrigin/0.1"

        def do_GET(self) -> None:
            parsed = urlparse(self.path)
            if parsed.path == "/manifest":
                self._send_manifest()
                return
            if parsed.path == "/sizes":
                self._send_sizes(parsed)
                return
            if parsed.path != "/chunk":
                static_entry = store.static_file(parsed.path)
                if static_entry is not None:
                    self._send_static_file(static_entry)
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
            total_size = store.size(chunk_id, quality_idx)
            if total_size is None:
                self.send_error(404)
                return
            try:
                start = int(query.get("start", "0"))
                end = int(query.get("end", str(total_size)))
            except ValueError:
                self.send_error(400)
                return
            if start < 0 or end < start or end > total_size:
                self.send_error(416)
                return
            data = store.get_range(chunk_id, quality_idx, start, end)
            if data is None:
                self.send_error(404)
                return
            self.send_response(200)
            self.send_header("content-type", "video/iso.segment")
            self.send_header("content-length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)
            log_event(
                event_logger,
                "origin_chunk",
                level="debug",
                chunk_id=chunk_id,
                quality_idx=quality_idx,
                start=start,
                end=end,
                bytes=len(data),
                remote=self.client_address[0],
            )

        def _send_sizes(self, parsed) -> None:
            query = {key: values[-1] for key, values in parse_qs(parsed.query).items()}
            try:
                chunk_id = int(query["chunk_id"])
            except (KeyError, ValueError):
                self.send_error(400)
                return
            try:
                qualities = int(query["qualities"]) if "qualities" in query else self._qualities_for_chunk(chunk_id)
            except ValueError:
                self.send_error(400)
                return
            if qualities is None:
                self.send_error(400)
                return
            sizes = []
            for quality_idx in range(qualities):
                size = store.size(chunk_id, quality_idx)
                if size is None:
                    self.send_error(404)
                    return
                sizes.append(size)
            body = json.dumps({"chunk_id": chunk_id, "sizes": sizes}, separators=(",", ":")).encode("utf-8")
            self.send_response(200)
            self.send_header("content-type", "application/json")
            self.send_header("content-length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
            log_event(
                event_logger,
                "origin_sizes",
                level="debug",
                chunk_id=chunk_id,
                qualities=len(sizes),
                remote=self.client_address[0],
            )

        def _send_manifest(self) -> None:
            if store.manifest is None:
                self.send_error(404)
                return
            manifest = store.manifest
            body = json.dumps(
                {
                    "format_version": 1,
                    "bitrates_kbps": manifest.bitrates_kbps,
                    "chunk_duration_s": manifest.chunk_duration_s,
                    "num_chunks": len(manifest.chunk_sizes_bytes),
                    "qualities": len(manifest.bitrates_kbps),
                    "chunk_sizes_bytes": manifest.chunk_sizes_bytes,
                },
                separators=(",", ":"),
            ).encode("utf-8")
            self.send_response(200)
            self.send_header("content-type", "application/json")
            self.send_header("content-length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
            log_event(
                event_logger,
                "origin_manifest",
                chunks=len(manifest.chunk_sizes_bytes),
                qualities=len(manifest.bitrates_kbps),
                chunk_duration_s=manifest.chunk_duration_s,
                remote=self.client_address[0],
            )

        def _qualities_for_chunk(self, chunk_id: int) -> int | None:
            if store.manifest is None:
                return None
            if chunk_id < 0 or chunk_id >= len(store.manifest.chunk_sizes_bytes):
                return None
            return len(store.manifest.chunk_sizes_bytes[chunk_id])

        def _send_static_file(self, entry: FileChunk) -> None:
            data = entry.path.read_bytes()
            content_type = "video/iso.segment" if entry.path.suffix == ".m4s" else "application/octet-stream"
            if entry.path.suffix == ".mpd":
                content_type = "application/dash+xml"
            self.send_response(200)
            self.send_header("content-type", content_type)
            self.send_header("content-length", str(entry.size_bytes))
            self.end_headers()
            self.wfile.write(data)
            log_event(
                event_logger,
                "origin_static",
                level="debug",
                path=self.path,
                bytes=entry.size_bytes,
                remote=self.client_address[0],
            )

        def log_message(self, format: str, *args: object) -> None:
            return

        def send_error(self, code: int, message: str | None = None, explain: str | None = None) -> None:
            log_event(
                event_logger,
                "origin_error",
                level="error",
                method=self.command,
                path=urlparse(self.path).path,
                status=code,
                message=message or self.responses.get(code, ("", ""))[0],
                remote=self.client_address[0],
            )
            super().send_error(code, message=message, explain=explain)

    return OriginHandler


class OriginServer:
    def __init__(
        self,
        store: OriginStore,
        host: str = "127.0.0.1",
        port: int = 0,
        logger: logging.Logger | None = None,
    ) -> None:
        self.store = store
        self.logger = logger or null_event_logger("swarm_abr.origin")
        self.server = ThreadingHTTPServer((host, port), create_origin_app(store, logger=self.logger))
        self.thread: threading.Thread | None = None

    @property
    def url(self) -> str:
        host, port = self.server.server_address[:2]
        return f"http://{host}:{port}"

    def start(self) -> None:
        if self.thread is None:
            self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
            self.thread.start()
            log_event(
                self.logger,
                "origin_start",
                host=self.server.server_address[0],
                port=self.server.server_address[1],
                chunks=len(self.store.manifest.chunk_sizes_bytes) if self.store.manifest else None,
                qualities=len(self.store.manifest.bitrates_kbps) if self.store.manifest else None,
            )

    def stop(self) -> None:
        self.server.shutdown()
        self.server.server_close()
        if self.thread is not None:
            self.thread.join(timeout=2.0)
            self.thread = None
        log_event(self.logger, "origin_stop")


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


def fetch_origin_manifest(base_url: str, timeout_s: float = 5.0) -> OriginManifest:
    with urlopen(f"{base_url}/manifest", timeout=timeout_s) as response:
        payload = json.loads(response.read().decode("utf-8"))
    chunk_sizes = [[int(size) for size in row] for row in payload["chunk_sizes_bytes"]]
    return OriginManifest(
        chunk_sizes_bytes=chunk_sizes,
        bitrates_kbps=parse_bitrates_kbps(payload["bitrates_kbps"]),
        chunk_duration_s=float(payload["chunk_duration_s"]),
    )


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
    store.manifest = OriginManifest(
        chunk_sizes_bytes=sizes_by_chunk,
        bitrates_kbps=_derive_bitrates_from_sizes(sizes_by_chunk[0], chunk_duration_s),
        chunk_duration_s=chunk_duration_s,
    )
    return store


def m4s_origin_store(
    root: str | Path,
    num_chunks: int | None = None,
    qualities: int | None = None,
    bitrates_kbps: Sequence[int] | None = None,
    chunk_duration_s: float = CHUNK_DURATION_S,
) -> tuple[OriginStore, OriginManifest]:
    layout = load_m4s_video_layout(
        root,
        qualities=qualities,
        bitrates_kbps=bitrates_kbps,
        default_chunk_duration_s=chunk_duration_s,
    )
    dirs = layout.dirs_by_quality
    chunk_files_by_quality = [_numeric_m4s_files(layout.root / dirname) for dirname in dirs]
    if not chunk_files_by_quality:
        raise ValueError("m4s root has no video quality directories")
    available_chunks = min(len(files) for files in chunk_files_by_quality)
    if available_chunks <= 0:
        raise ValueError("m4s video quality directories contain no numeric .m4s chunks")
    if num_chunks is not None and num_chunks <= 0:
        raise ValueError("num_chunks must be positive")
    chunk_count = available_chunks if num_chunks is None else num_chunks
    if chunk_count > available_chunks:
        raise ValueError(f"m4s video has only {available_chunks} chunks, requested {chunk_count}")

    store = OriginStore(chunks={})
    chunk_sizes: list[list[int]] = []
    for chunk_id in range(chunk_count):
        row: list[int] = []
        for quality_idx, files in enumerate(chunk_files_by_quality):
            source_chunk_number = layout.start_number + chunk_id
            path = files.get(source_chunk_number)
            if path is None:
                raise ValueError(
                    f"missing m4s chunk {source_chunk_number}.m4s in {layout.root / dirs[quality_idx]}"
                )
            size = path.stat().st_size
            row.append(size)
            store.put_file(chunk_id, quality_idx, path, size)
            store.put_static_file(f"/{dirs[quality_idx]}/{source_chunk_number}.m4s", path, size)
        chunk_sizes.append(row)

    _add_static_tree(store, layout.root)
    manifest = OriginManifest(
        chunk_sizes_bytes=chunk_sizes,
        bitrates_kbps=list(layout.bitrates_kbps),
        chunk_duration_s=layout.chunk_duration_s,
    )
    store.manifest = manifest
    return store, manifest


def load_m4s_video_layout(
    root: str | Path,
    qualities: int | None = None,
    bitrates_kbps: Sequence[int] | None = None,
    default_chunk_duration_s: float = CHUNK_DURATION_S,
) -> M4sVideoLayout:
    root_path = Path(root)
    if not root_path.is_dir():
        raise ValueError(f"m4s root is not a directory: {root_path}")

    json_manifest = root_path / "manifest.json"
    if json_manifest.is_file():
        return _load_m4s_json_layout(
            json_manifest,
            root_path,
            qualities=qualities,
            bitrates_kbps=bitrates_kbps,
            default_chunk_duration_s=default_chunk_duration_s,
        )

    mpd = root_path / "Manifest.mpd"
    if mpd.is_file():
        return _load_m4s_mpd_layout(
            mpd,
            root_path,
            qualities=qualities,
            bitrates_kbps=bitrates_kbps,
            default_chunk_duration_s=default_chunk_duration_s,
        )

    dirs = _discover_video_dirs(root_path)
    selected_dirs = dirs[: qualities or len(dirs)]
    if not selected_dirs:
        raise ValueError(f"m4s root has no video quality directories: {root_path}")
    selected_bitrates = parse_bitrates_kbps(bitrates_kbps) if bitrates_kbps is not None else _derive_bitrates_from_dirs(selected_dirs)
    if len(selected_bitrates) < len(selected_dirs):
        raise ValueError("bitrate ladder has fewer entries than selected m4s quality dirs")
    return M4sVideoLayout(
        root=root_path,
        dirs_by_quality=selected_dirs,
        bitrates_kbps=selected_bitrates[: len(selected_dirs)],
        chunk_duration_s=default_chunk_duration_s,
        start_number=1,
    )


def _load_m4s_json_layout(
    manifest: Path,
    root: Path,
    qualities: int | None,
    bitrates_kbps: Sequence[int] | None,
    default_chunk_duration_s: float,
) -> M4sVideoLayout:
    payload = json.loads(manifest.read_text(encoding="utf-8"))
    if not isinstance(payload, Mapping):
        raise ValueError("m4s manifest.json must contain a mapping")
    dirs_value = payload.get("video_dirs_by_bitrate_index")
    if not isinstance(dirs_value, Sequence) or isinstance(dirs_value, (str, bytes)):
        raise ValueError("m4s manifest.json must contain video_dirs_by_bitrate_index")
    dirs = [str(item).strip("/") for item in dirs_value]
    selected_dirs = dirs[: qualities or len(dirs)]
    selected_bitrates = (
        parse_bitrates_kbps(bitrates_kbps)
        if bitrates_kbps is not None
        else parse_bitrates_kbps(payload.get("bitrates_kbps", _derive_bitrates_from_dirs(selected_dirs)))
    )
    if len(selected_bitrates) < len(selected_dirs):
        raise ValueError("bitrate ladder has fewer entries than selected m4s quality dirs")
    return M4sVideoLayout(
        root=root,
        dirs_by_quality=selected_dirs,
        bitrates_kbps=selected_bitrates[: len(selected_dirs)],
        chunk_duration_s=float(payload.get("chunk_duration_s", payload.get("segment_duration_s", default_chunk_duration_s))),
        start_number=int(payload.get("start_number", 1)),
    )


def _load_m4s_mpd_layout(
    manifest: Path,
    root: Path,
    qualities: int | None,
    bitrates_kbps: Sequence[int] | None,
    default_chunk_duration_s: float,
) -> M4sVideoLayout:
    root_xml = ElementTree.fromstring(manifest.read_text(encoding="utf-8"))
    representations: list[tuple[str, int]] = []
    for element in root_xml.iter():
        if element.tag.rsplit("}", 1)[-1] != "Representation":
            continue
        rep_id = element.attrib.get("id")
        bandwidth = element.attrib.get("bandwidth")
        if rep_id is None or bandwidth is None:
            continue
        rep_dir = rep_id.strip("/")
        if (root / rep_dir).is_dir():
            representations.append((rep_dir, max(1, int(math.ceil(int(bandwidth) / 1000.0)))))
    if not representations:
        raise ValueError("m4s DASH manifest has no usable Representation directories")
    representations = sorted(representations, key=lambda item: item[1])
    selected = representations[: qualities or len(representations)]
    selected_dirs = [item[0] for item in selected]
    selected_bitrates = parse_bitrates_kbps(bitrates_kbps) if bitrates_kbps is not None else [item[1] for item in selected]
    if len(selected_bitrates) < len(selected_dirs):
        raise ValueError("bitrate ladder has fewer entries than selected m4s Representation dirs")
    duration_s = default_chunk_duration_s
    start_number = 1
    for element in root_xml.iter():
        if element.tag.rsplit("}", 1)[-1] != "SegmentTemplate":
            continue
        if "duration" in element.attrib:
            timescale = float(element.attrib.get("timescale", "1"))
            duration_s = float(element.attrib["duration"]) / timescale
        if "startNumber" in element.attrib:
            start_number = int(element.attrib["startNumber"])
        break
    return M4sVideoLayout(
        root=root,
        dirs_by_quality=selected_dirs,
        bitrates_kbps=selected_bitrates[: len(selected_dirs)],
        chunk_duration_s=duration_s,
        start_number=start_number,
    )


def _discover_video_dirs(root: Path) -> list[str]:
    dirs = [path.name for path in root.iterdir() if path.is_dir() and path.name.startswith("video")]
    return sorted(dirs, key=_video_dir_sort_key)


def _video_dir_sort_key(name: str) -> tuple[int, str]:
    suffix = name.removeprefix("video")
    return (int(suffix), name) if suffix.isdigit() else (10**9, name)


def _derive_bitrates_from_dirs(dirs: Sequence[str]) -> list[int]:
    default = list(VIDEO_BITRATES_KBPS)
    if len(dirs) <= len(default):
        return default[: len(dirs)]
    return [idx + 1 for idx in range(len(dirs))]


def _numeric_m4s_files(directory: Path) -> dict[int, Path]:
    files: dict[int, Path] = {}
    for path in directory.glob("*.m4s"):
        if path.stem.isdigit():
            files[int(path.stem)] = path
    return files


def _add_static_tree(store: OriginStore, root: Path) -> None:
    for path in root.rglob("*"):
        if not path.is_file():
            continue
        rel = path.relative_to(root).as_posix()
        store.put_static_file(f"/{rel}", path, path.stat().st_size)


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
    if manifest_path.is_dir():
        return m4s_origin_store(
            manifest_path,
            num_chunks=num_chunks,
            qualities=qualities,
            chunk_duration_s=default_chunk_duration_s,
        )[1]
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
    num_chunks: int | None = None,
    qualities: int | None = None,
    base_size: int | None = None,
    bitrates_kbps: Sequence[int] | None = None,
    chunk_duration_s: float = CHUNK_DURATION_S,
    manifest: str | Path | None = None,
    m4s_root: str | Path | None = None,
) -> OriginManifest:
    if m4s_root is not None:
        return m4s_origin_store(
            m4s_root,
            num_chunks=num_chunks,
            qualities=qualities,
            bitrates_kbps=bitrates_kbps,
            chunk_duration_s=chunk_duration_s,
        )[1]

    if manifest is not None:
        return load_origin_manifest(
            manifest,
            num_chunks=num_chunks,
            qualities=qualities,
            default_chunk_duration_s=chunk_duration_s,
        )

    if base_size is not None:
        chunk_count = num_chunks or DEFAULT_SYNTHETIC_CHUNKS
        resolved_qualities = qualities or len(VIDEO_BITRATES_KBPS)
        ladder = [base_size * (quality_idx + 1) for quality_idx in range(resolved_qualities)]
        bitrates = _derive_bitrates_from_sizes(ladder, chunk_duration_s)
        manifest_model = OriginManifest(
            chunk_sizes_bytes=[list(ladder) for _ in range(chunk_count)],
            bitrates_kbps=bitrates,
            chunk_duration_s=chunk_duration_s,
        )
        return manifest_model

    chunk_count = num_chunks or DEFAULT_SYNTHETIC_CHUNKS
    bitrates = parse_bitrates_kbps(bitrates_kbps or VIDEO_BITRATES_KBPS)
    resolved_qualities = qualities or len(bitrates)
    if len(bitrates) < resolved_qualities:
        raise ValueError("bitrate ladder has fewer entries than requested qualities")
    selected_bitrates = bitrates[:resolved_qualities]
    ladder = sizes_from_bitrates_kbps(selected_bitrates, chunk_duration_s)
    manifest_model = OriginManifest(
        chunk_sizes_bytes=[list(ladder) for _ in range(chunk_count)],
        bitrates_kbps=selected_bitrates,
        chunk_duration_s=chunk_duration_s,
    )
    return manifest_model


def build_origin_store(
    num_chunks: int | None = None,
    qualities: int | None = None,
    base_size: int | None = None,
    bitrates_kbps: Sequence[int] | None = None,
    chunk_duration_s: float = CHUNK_DURATION_S,
    manifest: str | Path | None = None,
    m4s_root: str | Path | None = None,
) -> tuple[OriginStore, OriginManifest]:
    if m4s_root is not None:
        return m4s_origin_store(
            m4s_root,
            num_chunks=num_chunks,
            qualities=qualities,
            bitrates_kbps=bitrates_kbps,
            chunk_duration_s=chunk_duration_s,
        )
    if manifest is not None and Path(manifest).is_dir():
        return m4s_origin_store(
            manifest,
            num_chunks=num_chunks,
            qualities=qualities,
            bitrates_kbps=bitrates_kbps,
            chunk_duration_s=chunk_duration_s,
        )

    manifest_model = resolve_origin_ladder(
        num_chunks=num_chunks,
        qualities=qualities,
        base_size=base_size,
        bitrates_kbps=bitrates_kbps,
        chunk_duration_s=chunk_duration_s,
        manifest=manifest,
        m4s_root=m4s_root,
    )
    store = synthetic_origin_store(
        num_chunks=len(manifest_model.chunk_sizes_bytes),
        qualities=len(manifest_model.chunk_sizes_bytes[0]),
        base_size=None,
        chunk_sizes_bytes=manifest_model.chunk_sizes_bytes,
        chunk_duration_s=manifest_model.chunk_duration_s,
    )
    store.manifest = manifest_model
    return store, manifest_model


def run_origin(
    host: str = "127.0.0.1",
    port: int = 9100,
    num_chunks: int | None = None,
    qualities: int | None = None,
    base_size: int | None = None,
    bitrates_kbps: Sequence[int] | None = None,
    chunk_duration_s: float = CHUNK_DURATION_S,
    manifest: str | Path | None = None,
    m4s_root: str | Path | None = None,
    log_level: str = "info",
) -> None:
    logger = configure_event_logger("swarm_abr.origin", level=log_level)
    store, _ = build_origin_store(
        num_chunks=num_chunks,
        qualities=qualities,
        base_size=base_size,
        bitrates_kbps=bitrates_kbps,
        chunk_duration_s=chunk_duration_s,
        manifest=manifest,
        m4s_root=m4s_root,
    )
    server = ThreadingHTTPServer((host, port), create_origin_app(store, logger=logger))
    log_event(
        logger,
        "origin_start",
        host=host,
        port=server.server_address[1],
        chunks=len(store.manifest.chunk_sizes_bytes) if store.manifest else None,
        qualities=len(store.manifest.bitrates_kbps) if store.manifest else None,
    )
    server.serve_forever()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Run a lightweight Swarm-ABR origin server.")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=9100)
    parser.add_argument(
        "--chunks",
        type=int,
        help="Number of chunks to expose. Defaults to all m4s chunks for --m4s-root, otherwise 8.",
    )
    parser.add_argument("--qualities", type=int)
    parser.add_argument("--base-size", type=int, help="Use a linear synthetic ladder: base_size * (quality_idx + 1).")
    parser.add_argument(
        "--bitrates-kbps",
        help="Comma-separated bitrate ladder used to synthesize real chunk sizes. Defaults to package video ladder.",
    )
    parser.add_argument("--chunk-duration-s", type=float, default=CHUNK_DURATION_S)
    parser.add_argument("--manifest", type=Path, help="JSON/YAML/DASH/HLS manifest with bitrates or chunk sizes.")
    parser.add_argument("--m4s-root", type=Path, help="Directory containing Manifest.mpd/manifest.json and video*/N.m4s.")
    parser.add_argument("--log-level", choices=["debug", "info", "warning", "error"], default="info")
    args = parser.parse_args(argv)
    if args.manifest is not None and args.m4s_root is not None:
        raise ValueError("--manifest and --m4s-root are mutually exclusive")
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
        m4s_root=args.m4s_root,
        log_level=args.log_level,
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
