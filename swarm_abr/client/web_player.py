from __future__ import annotations

import argparse
import json
import math
import signal
import threading
import webbrowser
from dataclasses import dataclass
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from types import FrameType
from urllib.error import HTTPError, URLError
from urllib.parse import parse_qs, quote, urlparse
from urllib.request import urlopen
from xml.etree import ElementTree

from swarm_abr.client.client import ClientConfig, SwarmClient
from swarm_abr.client.tracker_api import join_session
from swarm_abr.config import SwarmAbrConfig
from swarm_abr.constants import CHUNK_DURATION_S

DEFAULT_CODEC = "avc1.4D401E"
DEFAULT_MIME_TYPE = "video/mp4"
LONG_POLL_TIMEOUT_S = 25.0
ORIGIN_FETCH_TIMEOUT_S = 5.0


@dataclass(frozen=True)
class OriginMediaLayout:
    dirs_by_quality: list[str]
    initialization_template: str
    bitrates_kbps: list[int]
    chunk_duration_s: float
    mime_type: str = DEFAULT_MIME_TYPE
    codec: str = DEFAULT_CODEC

    @property
    def mse_mime_type(self) -> str:
        return f'{self.mime_type}; codecs="{self.codec}"'


class SegmentTimeline:
    def __init__(self) -> None:
        self._entries: list[tuple[int, int, bytes]] = []
        self._condition = threading.Condition()

    def append(self, chunk_id: int, quality_idx: int, data: bytes) -> None:
        with self._condition:
            self._entries.append((int(chunk_id), int(quality_idx), bytes(data)))
            self._condition.notify_all()

    def wait_for(self, since: int, timeout: float) -> int:
        if since < 0:
            raise ValueError("since must be non-negative")
        with self._condition:
            if len(self._entries) <= since:
                self._condition.wait_for(lambda: len(self._entries) > since, timeout=timeout)
            return len(self._entries)

    def entry(self, idx: int) -> tuple[int, int, bytes]:
        with self._condition:
            return self._entries[idx]

    @property
    def count(self) -> int:
        with self._condition:
            return len(self._entries)


class InitSegmentStore:
    def __init__(self, origin_url: str, timeout_s: float = ORIGIN_FETCH_TIMEOUT_S) -> None:
        self.origin_url = origin_url.rstrip("/")
        self.timeout_s = timeout_s
        self.layout = self._load_layout()
        self.dirs_by_quality = self.layout.dirs_by_quality
        self.initialization_template = self.layout.initialization_template
        self._cache: dict[int, bytes] = {}
        self._lock = threading.Lock()
        for quality_idx in range(len(self.dirs_by_quality)):
            self._cache[quality_idx] = self._fetch_init_segment(quality_idx)

    def init_for(self, quality_idx: int) -> bytes:
        if quality_idx < 0 or quality_idx >= len(self.dirs_by_quality):
            raise IndexError(f"quality_idx out of range: {quality_idx}")
        with self._lock:
            cached = self._cache.get(quality_idx)
            if cached is not None:
                return cached
            data = self._fetch_init_segment(quality_idx)
            self._cache[quality_idx] = data
            return data

    def media_config(self) -> dict:
        return {
            "mime_type": self.layout.mse_mime_type,
            "bitrates_kbps": self.layout.bitrates_kbps,
            "chunk_duration_s": self.layout.chunk_duration_s,
        }

    def bitrate_for(self, quality_idx: int) -> int | None:
        if quality_idx < 0 or quality_idx >= len(self.layout.bitrates_kbps):
            return None
        return self.layout.bitrates_kbps[quality_idx]

    def _load_layout(self) -> OriginMediaLayout:
        mpd = self._fetch_text("/Manifest.mpd", missing_ok=True)
        if mpd is not None:
            return _layout_from_mpd(mpd)
        manifest = self._fetch_json("/manifest.json", missing_ok=True)
        if manifest is not None:
            return _layout_from_json_manifest(manifest)
        raise FileNotFoundError("origin does not expose Manifest.mpd or manifest.json for init segment discovery")

    def _fetch_init_segment(self, quality_idx: int) -> bytes:
        dirname = self.dirs_by_quality[quality_idx].strip("/")
        relative_path = self.initialization_template.replace("$RepresentationID$", dirname).strip("/")
        path = "/".join(quote(part, safe="") for part in relative_path.split("/"))
        return self._fetch_bytes(f"/{path}")

    def _fetch_json(self, path: str, missing_ok: bool = False) -> dict | None:
        text = self._fetch_text(path, missing_ok=missing_ok)
        if text is None:
            return None
        payload = json.loads(text)
        if not isinstance(payload, dict):
            raise ValueError(f"{path} must contain a JSON object")
        return payload

    def _fetch_text(self, path: str, missing_ok: bool = False) -> str | None:
        try:
            return self._fetch_bytes(path).decode("utf-8")
        except HTTPError as exc:
            if missing_ok and exc.code == 404:
                return None
            raise
        except URLError:
            if missing_ok:
                return None
            raise

    def _fetch_bytes(self, path: str) -> bytes:
        with urlopen(f"{self.origin_url}{path}", timeout=self.timeout_s) as response:
            return response.read()


def create_web_player_app(
    timeline: SegmentTimeline,
    init_segments: InitSegmentStore,
) -> type[BaseHTTPRequestHandler]:
    class WebPlayerHandler(BaseHTTPRequestHandler):
        server_version = "SwarmAbrWebPlayer/0.1"

        def do_GET(self) -> None:
            try:
                parsed = urlparse(self.path)
                if parsed.path == "/":
                    self._send_html()
                    return
                if parsed.path == "/favicon.ico":
                    self.send_response(204)
                    self.send_header("content-length", "0")
                    self.end_headers()
                    return
                if parsed.path == "/timeline":
                    self._send_timeline(parsed.query)
                    return
                if parsed.path == "/init":
                    self._send_init(parsed.query)
                    return
                if parsed.path == "/segment":
                    self._send_segment(parsed.query)
                    return
                self.send_error(404)
            except (BrokenPipeError, ConnectionResetError):
                return

        def _send_html(self) -> None:
            body = PLAYER_HTML.replace("__PLAYER_CONFIG__", json.dumps(init_segments.media_config())).encode("utf-8")
            self.send_response(200)
            self.send_header("content-type", "text/html; charset=utf-8")
            self.send_header("content-length", str(len(body)))
            self.send_header("cache-control", "no-store")
            self.end_headers()
            self.wfile.write(body)

        def _send_timeline(self, query_string: str) -> None:
            try:
                since = _query_int(query_string, "since", default=0)
                count = timeline.wait_for(since, timeout=LONG_POLL_TIMEOUT_S)
            except ValueError:
                self.send_error(400)
                return
            segments = []
            duration_s = init_segments.layout.chunk_duration_s
            for idx in range(since, count):
                chunk_id, quality_idx, _data = timeline.entry(idx)
                start_s = float(chunk_id) * duration_s
                segments.append(
                    {
                        "idx": idx,
                        "chunk_id": chunk_id,
                        "quality_idx": quality_idx,
                        "bitrate_kbps": init_segments.bitrate_for(quality_idx),
                        "duration_s": duration_s,
                        "start_s": start_s,
                        "end_s": start_s + duration_s,
                    }
                )
            body = json.dumps({"count": count, "segments": segments}, separators=(",", ":")).encode("utf-8")
            self.send_response(200)
            self.send_header("content-type", "application/json")
            self.send_header("content-length", str(len(body)))
            self.send_header("cache-control", "no-store")
            self.end_headers()
            self.wfile.write(body)

        def _send_init(self, query_string: str) -> None:
            try:
                quality_idx = _query_int(query_string, "quality_idx")
                data = init_segments.init_for(quality_idx)
            except ValueError:
                self.send_error(400)
                return
            except (FileNotFoundError, IndexError):
                self.send_error(404)
                return
            self._send_media(data)

        def _send_segment(self, query_string: str) -> None:
            try:
                idx = _query_int(query_string, "idx")
                _chunk_id, _quality_idx, data = timeline.entry(idx)
            except ValueError:
                self.send_error(400)
                return
            except IndexError:
                self.send_error(404)
                return
            self._send_media(data)

        def _send_media(self, data: bytes) -> None:
            self.send_response(200)
            self.send_header("content-type", "video/mp4")
            self.send_header("content-length", str(len(data)))
            self.send_header("cache-control", "no-store")
            self.end_headers()
            self.wfile.write(data)

        def log_message(self, format: str, *args: object) -> None:
            return

    return WebPlayerHandler


class _WebPlayerHTTPServer(ThreadingHTTPServer):
    daemon_threads = True


@dataclass
class WebPlayerServer:
    origin_url: str
    timeline: SegmentTimeline
    host: str = "127.0.0.1"
    port: int = 0

    def __post_init__(self) -> None:
        self.init_segments = InitSegmentStore(self.origin_url)
        self.server = _WebPlayerHTTPServer(
            (self.host, self.port),
            create_web_player_app(self.timeline, self.init_segments),
        )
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


PLAYER_HTML = f"""<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>Swarm ABR Web Player</title>
  <style>
    :root {{ color-scheme: light; font-family: Inter, ui-sans-serif, system-ui, -apple-system, BlinkMacSystemFont, "Segoe UI", sans-serif; }}
    * {{ box-sizing: border-box; }}
    body {{ margin: 0; min-height: 100vh; background: #f5f7f4; color: #17211c; }}
    header {{ display: flex; align-items: center; justify-content: space-between; gap: 16px; padding: 18px 24px; border-bottom: 1px solid #d9ded7; background: #ffffff; }}
    h1 {{ margin: 0; font-size: 18px; line-height: 1.2; font-weight: 650; letter-spacing: 0; }}
    main {{ width: min(1120px, 100%); margin: 0 auto; padding: 24px; }}
    video {{ display: block; width: 100%; max-height: 72vh; aspect-ratio: 16 / 9; background: #050605; object-fit: contain; }}
    .stats {{ display: grid; grid-template-columns: repeat(5, minmax(96px, 1fr)); gap: 1px; margin-top: 16px; background: #d9ded7; border: 1px solid #d9ded7; }}
    .stat {{ min-width: 0; padding: 12px; background: #ffffff; }}
    .label {{ display: block; color: #66736a; font-size: 12px; line-height: 1.2; }}
    .value {{ display: block; margin-top: 6px; overflow-wrap: anywhere; font-variant-numeric: tabular-nums; font-size: 18px; line-height: 1.2; }}
    .queue {{ margin-top: 18px; border: 1px solid #d9ded7; background: #ffffff; }}
    .queue-head {{ display: flex; align-items: baseline; justify-content: space-between; gap: 12px; padding: 12px; border-bottom: 1px solid #d9ded7; }}
    .queue-title {{ font-size: 14px; line-height: 1.2; font-weight: 650; }}
    .queue-meta {{ color: #66736a; font-size: 12px; line-height: 1.2; font-variant-numeric: tabular-nums; }}
    .queue-list {{ display: grid; grid-template-columns: repeat(auto-fill, minmax(92px, 1fr)); gap: 1px; background: #d9ded7; max-height: 196px; overflow: auto; }}
    .queue-item {{ min-width: 0; padding: 9px 10px; background: #f8faf7; border: 0; text-align: left; font: inherit; color: inherit; }}
    .queue-item.buffered {{ background: #eef6f1; }}
    .queue-item.current {{ background: #163f2b; color: #ffffff; }}
    .queue-item.past {{ opacity: 0.45; }}
    .queue-item .chunk-id {{ display: block; font-size: 12px; line-height: 1.2; font-weight: 650; }}
    .queue-item .bitrate {{ display: block; margin-top: 4px; overflow-wrap: anywhere; font-size: 16px; line-height: 1.15; font-variant-numeric: tabular-nums; }}
    .queue-item .range {{ display: block; margin-top: 4px; color: inherit; opacity: 0.72; font-size: 11px; line-height: 1.2; font-variant-numeric: tabular-nums; }}
    #status {{ color: #2f6248; font-size: 14px; line-height: 1.35; text-align: right; }}
    @media (max-width: 720px) {{
      header {{ align-items: flex-start; flex-direction: column; padding: 16px; }}
      main {{ padding: 16px; }}
      .stats {{ grid-template-columns: repeat(2, minmax(0, 1fr)); }}
      .queue-list {{ grid-template-columns: repeat(auto-fill, minmax(78px, 1fr)); }}
      #status {{ text-align: left; }}
    }}
  </style>
</head>
<body>
  <header>
    <h1>Swarm ABR Web Player</h1>
    <div id="status">Opening media source</div>
  </header>
  <main>
    <video controls autoplay muted playsinline></video>
    <section class="stats" aria-label="Playback stats">
      <div class="stat"><span class="label">Segments</span><span class="value" id="count">0</span></div>
      <div class="stat"><span class="label">Chunk</span><span class="value" id="chunk">-</span></div>
      <div class="stat"><span class="label">Quality</span><span class="value" id="quality">-</span></div>
      <div class="stat"><span class="label">Buffered</span><span class="value" id="buffered">0.0s</span></div>
      <div class="stat"><span class="label">Time</span><span class="value" id="time">0.0s</span></div>
    </section>
    <section class="queue" aria-label="Buffered chunk queue">
      <div class="queue-head">
        <div class="queue-title">Buffer Queue</div>
        <div class="queue-meta" id="queueMeta">0 chunks</div>
      </div>
      <div class="queue-list" id="queueList"></div>
    </section>
  </main>
  <script>
    const PLAYER_CONFIG = __PLAYER_CONFIG__;
    const MIME = PLAYER_CONFIG.mime_type;
    const video = document.querySelector('video');
    const statusEl = document.getElementById('status');
    const countEl = document.getElementById('count');
    const chunkEl = document.getElementById('chunk');
    const qualityEl = document.getElementById('quality');
    const bufferedEl = document.getElementById('buffered');
    const timeEl = document.getElementById('time');
    const queueListEl = document.getElementById('queueList');
    const queueMetaEl = document.getElementById('queueMeta');
    const delay = ms => new Promise(resolve => setTimeout(resolve, ms));
    let sourceBuffer = null;
    let currentQuality = null;
    let nextIdx = 0;
    const queue = [];
    const segments = [];

    function setStatus(text) {{
      statusEl.textContent = text;
    }}

    function enqueue(op) {{
      queue.push(op);
      pump();
    }}

    function pump() {{
      if (!sourceBuffer || sourceBuffer.updating || queue.length === 0) return;
      const op = queue.shift();
      try {{
        if (op.kind === 'type') {{
          if (typeof sourceBuffer.changeType === 'function') sourceBuffer.changeType(MIME);
          pump();
          return;
        }}
        sourceBuffer.appendBuffer(op.buffer);
      }} catch (err) {{
        console.error(err);
        setStatus('appendBuffer error: ' + err.message);
      }}
    }}

    async function fetchBuffer(url) {{
      const response = await fetch(url, {{ cache: 'no-store' }});
      if (!response.ok) throw new Error(url + ' returned ' + response.status);
      return await response.arrayBuffer();
    }}

    async function feed(segment) {{
      segments[segment.idx] = segment;
      if (segment.quality_idx !== currentQuality) {{
        enqueue({{ kind: 'type' }});
        enqueue({{ kind: 'append', buffer: await fetchBuffer('/init?quality_idx=' + segment.quality_idx) }});
        currentQuality = segment.quality_idx;
        qualityEl.textContent = String(currentQuality);
      }}
      enqueue({{ kind: 'append', buffer: await fetchBuffer('/segment?idx=' + segment.idx) }});
      chunkEl.textContent = String(segment.chunk_id);
      renderQueue();
    }}

    async function poll() {{
      while (true) {{
        try {{
          const response = await fetch('/timeline?since=' + nextIdx, {{ cache: 'no-store' }});
          if (!response.ok) throw new Error('timeline returned ' + response.status);
          const payload = await response.json();
          countEl.textContent = String(payload.count);
          for (const segment of payload.segments) {{
            await feed(segment);
            nextIdx = segment.idx + 1;
          }}
          setStatus(payload.segments.length ? 'Buffering media' : 'Waiting for segments');
        }} catch (err) {{
          console.error(err);
          setStatus('Fetch error: ' + err.message);
          await delay(1000);
        }}
        await delay(0);
      }}
    }}

    function updateStats() {{
      let ahead = 0;
      const ranges = [];
      for (let i = 0; i < video.buffered.length; i += 1) {{
        const start = video.buffered.start(i);
        const end = video.buffered.end(i);
        ranges.push([start, end]);
        if (start <= video.currentTime && video.currentTime <= end) {{
          ahead = Math.max(0, end - video.currentTime);
          break;
        }}
      }}
      bufferedEl.textContent = ahead.toFixed(1) + 's';
      timeEl.textContent = video.currentTime.toFixed(1) + 's';
      renderQueue(ranges);
    }}

    function renderQueue(ranges = bufferedRanges()) {{
      const currentTime = video.currentTime || 0;
      const visible = segments
        .filter(Boolean)
        .filter(segment => segment.end_s > currentTime - 0.05)
        .filter(segment => isSegmentBuffered(segment, ranges))
        .slice(0, 48);
      const current = visible.find(segment => segment.start_s <= currentTime && currentTime < segment.end_s);
      queueMetaEl.textContent = visible.length + ' chunks';
      queueListEl.replaceChildren(...visible.map(segment => {{
        const item = document.createElement('div');
        const active = current && segment.idx === current.idx;
        item.className = 'queue-item buffered' + (active ? ' current' : '') + (segment.end_s <= currentTime ? ' past' : '');
        item.title = 'chunk ' + segment.chunk_id + ', quality ' + segment.quality_idx;
        const chunk = document.createElement('span');
        chunk.className = 'chunk-id';
        chunk.textContent = '#' + segment.chunk_id + ' / q' + segment.quality_idx;
        const bitrate = document.createElement('span');
        bitrate.className = 'bitrate';
        bitrate.textContent = formatBitrate(segment.bitrate_kbps);
        const range = document.createElement('span');
        range.className = 'range';
        range.textContent = segment.start_s.toFixed(0) + '-' + segment.end_s.toFixed(0) + ' s';
        item.append(chunk, bitrate, range);
        return item;
      }}));
    }}

    function bufferedRanges() {{
      const ranges = [];
      for (let i = 0; i < video.buffered.length; i += 1) {{
        ranges.push([video.buffered.start(i), video.buffered.end(i)]);
      }}
      return ranges;
    }}

    function isSegmentBuffered(segment, ranges) {{
      const mid = Math.max(segment.start_s, Math.min(segment.end_s - 0.05, video.currentTime + 0.05));
      return ranges.some(([start, end]) => end > segment.start_s + 0.05 && start < segment.end_s - 0.05 && start <= mid && mid <= end);
    }}

    function formatBitrate(value) {{
      if (value === null || value === undefined) return '-';
      return value >= 1000 ? (value / 1000).toFixed(value >= 10000 ? 1 : 2).replace(/0+$/, '').replace(/\\.$/, '') + 'M' : String(value) + 'k';
    }}

    if (!('MediaSource' in window) || !MediaSource.isTypeSupported(MIME)) {{
      setStatus('MediaSource codec unavailable');
    }} else {{
      const mediaSource = new MediaSource();
      video.src = URL.createObjectURL(mediaSource);
      mediaSource.addEventListener('sourceopen', () => {{
        sourceBuffer = mediaSource.addSourceBuffer(MIME);
        sourceBuffer.mode = 'segments';
        sourceBuffer.addEventListener('updateend', pump);
        sourceBuffer.addEventListener('error', () => setStatus('SourceBuffer error'));
        poll();
        video.play().catch(() => setStatus('Autoplay paused'));
      }}, {{ once: true }});
      setInterval(updateStats, 500);
    }}
  </script>
</body>
</html>
"""


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Run a minimal browser MSE player fed by a Swarm-ABR client.")
    parser.add_argument("--tracker-url", help="Tracker URL from swarm_abr.net.run_services.")
    parser.add_argument("--origin-url", help="Origin URL from swarm_abr.net.run_services.")
    parser.add_argument("--chunks", type=int, help="Number of chunks to download; defaults to the origin manifest length.")
    parser.add_argument("--session-id")
    parser.add_argument("--client-id-prefix", default="web-player")
    parser.add_argument("--upload-host", default="127.0.0.1")
    parser.add_argument("--upload-port", type=int, default=0)
    parser.add_argument("--player-host", default="127.0.0.1")
    parser.add_argument("--player-port", type=int, default=0, help="Player HTTP port; 0 asks the OS for a free port.")
    parser.add_argument("--no-open-browser", action="store_false", dest="open_browser", help="Do not open the player URL in a browser.")
    parser.set_defaults(open_browser=True)
    parser.add_argument("--player-only", action="store_true", help="Serve the web player without starting a SwarmClient producer.")
    parser.add_argument("--exit-on-finish", action="store_true", help="Stop the web server as soon as the SwarmClient finishes.")
    parser.add_argument("--disable-p2p", action="store_true")
    parser.add_argument("--no-realtime", action="store_false", dest="realtime", help="Download without real sleeps.")
    parser.set_defaults(realtime=True)
    parser.add_argument("--w-incentive", type=float, default=6.0)
    parser.add_argument("--beta", type=float, default=SwarmAbrConfig.beta)
    parser.add_argument("--eta-penalty", type=float, default=SwarmAbrConfig.eta_penalty)
    parser.add_argument("--base-deadline-s", type=float, default=2.0)
    parser.add_argument("--micro-chunks", type=int, default=SwarmAbrConfig.micro_chunks)
    parser.add_argument("--swarm-size", type=int, default=SwarmAbrConfig.swarm_size)
    parser.add_argument("--pool-size", type=int, default=SwarmAbrConfig.pool_size)
    parser.add_argument("--pool-refresh-interval-chunks", type=int, default=SwarmAbrConfig.pool_refresh_interval_chunks)
    parser.add_argument("--mab-initial-rate-mbps", type=float, default=5.0)
    parser.add_argument("--log-level", choices=["debug", "info", "warning", "error"], default="info")
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    if args.chunks is not None and args.chunks <= 0:
        raise ValueError("chunks must be positive")
    if not args.origin_url:
        raise ValueError("origin-url is required")
    if not args.player_only and not args.tracker_url:
        raise ValueError("tracker-url is required unless --player-only is set")

    timeline = SegmentTimeline()
    server = WebPlayerServer(args.origin_url, timeline, host=args.player_host, port=args.player_port)
    server.start()
    print(f"player_url={server.url}", flush=True)
    _open_player_url(server.url, enabled=args.open_browser)
    try:
        if args.player_only:
            _wait_for_stop_signal()
            return 0
        identity = join_session(args.tracker_url, session_id=args.session_id, client_id_prefix=args.client_id_prefix)
        abr_config = SwarmAbrConfig(
            p2p_enabled=not args.disable_p2p,
            w_incentive=args.w_incentive,
            beta=args.beta,
            eta_penalty=args.eta_penalty,
            base_deadline_s=args.base_deadline_s,
            micro_chunks=args.micro_chunks,
            swarm_size=args.swarm_size,
            pool_size=args.pool_size,
            pool_refresh_interval_chunks=args.pool_refresh_interval_chunks,
            mab_initial_rate_mbps=args.mab_initial_rate_mbps,
        )
        client = SwarmClient(
            ClientConfig(
                session_id=identity["session_id"],
                client_id=identity["client_id"],
                token=identity["token"],
                tracker_url=args.tracker_url,
                origin_url=args.origin_url,
                chunks=args.chunks,
                p2p_enabled=abr_config.p2p_enabled,
                upload_host=args.upload_host,
                upload_port=args.upload_port,
                realtime=args.realtime,
                log_level=args.log_level,
            ),
            abr_config,
            chunk_sink=timeline.append,
        )
        events = client.run()
        print(f"client_id={identity['client_id']} chunks={len(events)} segments={timeline.count}", flush=True)
        if not args.exit_on_finish:
            print("client_finished=true; press Ctrl-C to stop the player server", flush=True)
            _wait_for_stop_signal()
    finally:
        server.stop()
    return 0


def _open_player_url(url: str, enabled: bool) -> bool:
    if not enabled:
        return False
    browser_url = _browser_url(url)
    try:
        return bool(webbrowser.open(browser_url, new=2, autoraise=True))
    except webbrowser.Error:
        return False


def _browser_url(url: str) -> str:
    parsed = urlparse(url)
    if parsed.hostname not in {"0.0.0.0", "::"}:
        return url
    hostname = "127.0.0.1"
    netloc = f"{hostname}:{parsed.port}" if parsed.port is not None else hostname
    return parsed._replace(netloc=netloc).geturl()


def _query_int(query_string: str, key: str, default: int | None = None) -> int:
    query = {name: values[-1] for name, values in parse_qs(query_string).items()}
    if key not in query:
        if default is None:
            raise ValueError(f"missing query parameter: {key}")
        value = default
    else:
        value = int(query[key])
    if value < 0:
        raise ValueError(f"{key} must be non-negative")
    return value


def _layout_from_mpd(text: str) -> OriginMediaLayout:
    root = ElementTree.fromstring(text)
    representations: list[tuple[str, int, str | None, str | None]] = []
    initialization_template = "$RepresentationID$/Header.m4s"
    duration_s = CHUNK_DURATION_S
    adaptation_mime = DEFAULT_MIME_TYPE
    adaptation_codec: str | None = None
    for element in root.iter():
        tag = element.tag.rsplit("}", 1)[-1]
        if tag == "AdaptationSet":
            adaptation_mime = element.attrib.get("mimeType", adaptation_mime)
            adaptation_codec = element.attrib.get("codecs", adaptation_codec)
        if tag == "SegmentTemplate":
            initialization_template = element.attrib.get("initialization", initialization_template)
            if "duration" in element.attrib:
                timescale = float(element.attrib.get("timescale", "1"))
                duration_s = float(element.attrib["duration"]) / timescale
        if tag != "Representation":
            continue
        rep_id = element.attrib.get("id")
        bandwidth = element.attrib.get("bandwidth")
        if rep_id is None or bandwidth is None:
            continue
        representations.append(
            (
                rep_id.strip("/"),
                int(bandwidth),
                element.attrib.get("mimeType", adaptation_mime),
                element.attrib.get("codecs", adaptation_codec),
            )
        )
    if not representations:
        raise ValueError("DASH manifest has no Representation id/bandwidth entries")
    selected = sorted(representations, key=lambda item: item[1])
    first = selected[0]
    return OriginMediaLayout(
        dirs_by_quality=[rep_id for rep_id, _bandwidth, _mime, _codec in selected],
        initialization_template=initialization_template,
        bitrates_kbps=[max(1, int(math.ceil(bandwidth / 1000.0))) for _rep_id, bandwidth, _mime, _codec in selected],
        chunk_duration_s=duration_s,
        mime_type=first[2] or DEFAULT_MIME_TYPE,
        codec=first[3] or DEFAULT_CODEC,
    )


def _layout_from_json_manifest(payload: dict) -> OriginMediaLayout:
    value = payload.get("video_dirs_by_bitrate_index")
    if not isinstance(value, list) or not value:
        raise ValueError("manifest.json must contain video_dirs_by_bitrate_index")
    dirs = [str(item).strip("/") for item in value]
    if any(not dirname for dirname in dirs):
        raise ValueError("manifest.json contains an empty video directory")
    bitrates = payload.get("bitrates_kbps")
    if isinstance(bitrates, list) and len(bitrates) >= len(dirs):
        bitrates_kbps = [int(value) for value in bitrates[: len(dirs)]]
    else:
        bitrates_kbps = [idx + 1 for idx in range(len(dirs))]
    return OriginMediaLayout(
        dirs_by_quality=dirs,
        initialization_template=str(payload.get("initialization", "$RepresentationID$/Header.m4s")),
        bitrates_kbps=bitrates_kbps,
        chunk_duration_s=float(payload.get("chunk_duration_s", payload.get("segment_duration_s", CHUNK_DURATION_S))),
        mime_type=str(payload.get("mime_type", DEFAULT_MIME_TYPE)),
        codec=str(payload.get("codec", payload.get("codecs", DEFAULT_CODEC))),
    )


def _wait_for_stop_signal() -> None:
    stop_event = threading.Event()

    def _handle_signal(_signum: int, _frame: FrameType | None) -> None:
        stop_event.set()

    previous_handlers = {
        signal.SIGINT: signal.getsignal(signal.SIGINT),
        signal.SIGTERM: signal.getsignal(signal.SIGTERM),
    }
    signal.signal(signal.SIGINT, _handle_signal)
    signal.signal(signal.SIGTERM, _handle_signal)
    try:
        while not stop_event.wait(0.5):
            pass
    finally:
        for signum, handler in previous_handlers.items():
            signal.signal(signum, handler)


if __name__ == "__main__":
    raise SystemExit(main())
