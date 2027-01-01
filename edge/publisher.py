"""FFmpeg outbound SRT/RTSPS/RTSP publisher with reconnect backoff and stall detection."""

from __future__ import annotations

import asyncio
import logging
import random
import re
import time
from dataclasses import dataclass
from typing import Any, Callable, Optional
from urllib.parse import quote, urlparse

from edge.config import LocalCameraSource
from edge.logging_utils import redact_text
from edge.sources.usb import build_usb_input_args
from edge.state import ServerCameraConfig

logger = logging.getLogger(__name__)

_PROGRESS_FPS_RE = re.compile(r"\bfps=\s*([\d.]+)")
_PROGRESS_BITRATE_RE = re.compile(r"\bbitrate=\s*([\d.]+)\s*kbits/s")
_PROGRESS_FRAME_RE = re.compile(r"\bframe=\s*(\d+)")
_PROGRESS_TIME_RE = re.compile(r"\btime=\s*(\d+):(\d+):([\d.]+)")
_PROGRESS_SIZE_RE = re.compile(r"\bsize=\s*([\d.]+)\s*kB", re.IGNORECASE)

_BACKOFF_SCHEDULE = (2.0, 4.0, 6.0, 8.0, 10.0)
_STABLE_RESET_SEC = 30.0

RESOLUTION_PRESETS: dict[str, tuple[int, int]] = {
    "580p": (1024, 576),
    "720p": (1280, 720),
    "1080p": (1920, 1080),
}


def resolve_target_resolution(camera_cfg: ServerCameraConfig) -> Optional[tuple[int, int]]:
    """Return (width, height) for the configured stream_resolution preset, or None for native."""
    raw = camera_cfg.stream_resolution or (camera_cfg.zones_json or {}).get("stream_resolution")
    if not raw or str(raw).lower() == "native":
        return None
    return RESOLUTION_PRESETS.get(str(raw).lower())

_INGEST_ERROR_MARKERS = (
    "connection refused",
    "failed to connect",
    "broken pipe",
    "connection reset",
    "timed out",
    "network is unreachable",
    "name or service not known",
    "srt:",
    "error writing trailer",
    "server returned 4",
    "server returned 5",
    "i/o error",
)


def build_ingest_url(
    base_ingest_url: str,
    stream_path: str,
    device_token: str,
    *,
    srt_passphrase: str = "",
    srt_username: str = "",
    srt_latency_ms: int = 200,
    srt_pkt_size: int = 1316,
) -> tuple[str, str]:
    """Build exact MediaMTX publish URL and output FFmpeg muxer format ('mpegts' | 'rtsp').

    Formats matched to MediaMTX:
      - SRT:   srt://host:8890?streamid=publish:<path>:<user>:<token>&passphrase=<pass>&latency=<us>&pkt_size=<sz>
      - RTSPS: rtsps://host:8322/<path>?token=<token>
      - RTSP:  rtsp://host:8554/<path>?token=<token>
    """
    base = base_ingest_url.rstrip("/")
    parsed = urlparse(base)
    clean_path = stream_path.strip("/")
    segments = clean_path.split("/")
    if len(segments) != 3 or not all(segments):
        raise ValueError(
            f"Invalid stream_path {stream_path!r}: RekhaAIServer/MediaMTX requires "
            "strictly 3 segments '<tenant_id>/<device_id>/<cam_id>'."
        )

    if parsed.scheme == "srt":
        host = parsed.hostname or ""
        if ":" in host:
            host = f"[{host}]"
        port = f":{parsed.port}" if parsed.port else ""
        # Empty srt_username produces publish:<stream_path>::<device_token>
        streamid = f"publish:{clean_path}:{srt_username}:{device_token}"
        params = [f"streamid={streamid}"]
        if srt_passphrase:
            params.append(f"passphrase={quote(srt_passphrase, safe='')}")
        params.append(f"latency={srt_latency_ms * 1000}")
        params.append(f"pkt_size={srt_pkt_size}")
        return f"srt://{host}{port}?{'&'.join(params)}", "mpegts"

    if parsed.scheme in {"rtsp", "rtsps"}:
        token_q = quote(device_token, safe="")
        return f"{base}/{clean_path}?token={token_q}", "rtsp"

    raise ValueError(f"Unsupported ingest URL scheme: {parsed.scheme!r}")


def select_video_encoder(
    preferred: str,
    available_encoders: list[str],
    hw_class: str = "",
) -> str:
    """Choose the best H.264 encoder for transcode paths."""
    if preferred != "auto" and preferred != "none":
        if not available_encoders or preferred in available_encoders:
            return preferred
        logger.warning("Requested encoder %s not available; falling back to libx264", preferred)
        return "libx264"

    if preferred == "none":
        return "libx264"

    if "raspberry_pi" in hw_class and "h264_v4l2m2m" in available_encoders:
        return "h264_v4l2m2m"
    if "jetson" in hw_class and "h264_nvenc" in available_encoders:
        return "h264_nvenc"
    if "h264_nvenc" in available_encoders:
        return "h264_nvenc"
    return "libx264"


def build_ffmpeg_command(
    source: LocalCameraSource,
    camera_cfg: ServerCameraConfig,
    ingest_url: str,
    output_format: str,
    *,
    ffmpeg_bin: str = "ffmpeg",
    ffmpeg_major_version: Optional[int] = 6,
    hw_encoder: str = "auto",
    available_encoders: Optional[list[str]] = None,
    hw_class: str = "",
    allow_transcode: bool = True,
    source_height: Optional[int] = None,
) -> list[str]:
    """Build safe argv list (never shell=True) for outbound video publishing."""
    cmd: list[str] = [ffmpeg_bin, "-nostdin", "-hide_banner", "-loglevel", "info"]

    # Server-configured outbound FPS cap (overrides stream copy so fewer frames leave the edge)
    send_fps_cap = int(camera_cfg.edge_send_fps) if camera_cfg.edge_send_fps is not None else None
    if send_fps_cap is not None:
        send_fps_cap = max(1, send_fps_cap)

    target_res = resolve_target_resolution(camera_cfg)
    target_height = target_res[1] if target_res else None
    needs_downscale = (
        target_height is not None
        and source_height is not None
        and source_height > target_height
    )

    # Input arguments
    if source.source_type == "rtsp":
        assert source.url is not None
        cmd.extend(["-rtsp_transport", source.transport])
        # FFmpeg 5+ renamed -stimeout -> -timeout for RTSP
        timeout_flag = "-timeout" if (ffmpeg_major_version is None or ffmpeg_major_version >= 5) else "-stimeout"
        cmd.extend([timeout_flag, "5000000"])
        cmd.extend(["-i", source.url])
    elif source.source_type == "usb":
        assert source.device is not None
        if send_fps_cap is not None:
            usb_fps = min(source.fps, send_fps_cap) if source.fps else send_fps_cap
        else:
            usb_fps = source.fps or camera_cfg.fps_target
        usb_w = target_res[0] if target_res else source.width
        usb_h = target_res[1] if target_res else source.height
        cmd.extend(
            build_usb_input_args(
                source.device,
                width=usb_w,
                height=usb_h,
                fps=usb_fps,
            )
        )
    elif source.source_type == "file":
        assert source.path is not None
        cmd.append("-re")
        if source.loop:
            cmd.extend(["-stream_loop", "-1"])
        cmd.extend(["-i", source.path])
    else:
        raise ValueError(f"Unsupported source_type: {source.source_type!r}")

    # Always strip audio to save bandwidth and avoid codec mismatch
    cmd.append("-an")

    # Video copy vs transcode policy
    can_copy = (
        source.prefer_copy
        and source.source_type in {"rtsp", "file"}
        and source.bitrate_kbps is None
        and send_fps_cap is None
        and not needs_downscale
    )
    if (send_fps_cap is not None or needs_downscale) and not allow_transcode and source.source_type in {"rtsp", "file"}:
        logger.warning(
            "[%s] Transcode requested (edge_send_fps=%s, downscale=%s), but allow_transcode=False; falling back to stream copy",
            camera_cfg.cam_id,
            send_fps_cap,
            needs_downscale,
        )
    if can_copy or not allow_transcode:
        cmd.extend(["-c:v", "copy"])
    else:
        encoder = select_video_encoder(hw_encoder, available_encoders or [], hw_class=hw_class)
        fps = max(1, send_fps_cap if send_fps_cap is not None else camera_cfg.fps_target)
        gop = fps * 2
        vf_parts: list[str] = []
        if send_fps_cap is not None:
            vf_parts.append(f"fps={fps}")
        if needs_downscale and target_height is not None:
            vf_parts.append(f"scale=-2:{target_height}")

        if encoder == "h264_vaapi":
            vf_parts.extend(["format=nv12", "hwupload"])
            cmd.extend(["-vaapi_device", "/dev/dri/renderD128", "-vf", ",".join(vf_parts)])
            cmd.extend(["-c:v", encoder, "-r", str(fps), "-g", str(gop)])
        else:
            if vf_parts:
                cmd.extend(["-vf", ",".join(vf_parts)])
            cmd.extend(["-c:v", encoder, "-pix_fmt", "yuv420p", "-r", str(fps), "-g", str(gop)])
            if encoder == "libx264":
                cmd.extend(["-preset", "ultrafast", "-tune", "zerolatency"])
            elif encoder == "h264_nvenc":
                cmd.extend(["-preset", "p1", "-tune", "ll"])
        if source.bitrate_kbps:
            kbps = f"{source.bitrate_kbps}k"
            cmd.extend(["-b:v", kbps, "-maxrate", kbps, "-bufsize", f"{source.bitrate_kbps * 2}k"])

    # Output format & destination
    if output_format == "mpegts":
        cmd.extend(["-f", "mpegts", ingest_url])
    elif output_format == "rtsp":
        cmd.extend(["-f", "rtsp", "-rtsp_transport", "tcp", ingest_url])
    else:
        raise ValueError(f"Unsupported output format: {output_format!r}")

    return cmd


def classify_ffmpeg_failure(
    stderr_lines: list[str],
    *,
    source: LocalCameraSource,
    ingest_base_url: str,
    ever_published_frames: bool,
) -> str:
    """Classify an FFmpeg failure as 'ingest' (server path) or 'source' (local camera).

    Only 'ingest' failures should feed into EndpointManager failover.
    """
    joined = "\n".join(stderr_lines[-30:]).lower()
    ingest_host = (urlparse(ingest_base_url).hostname or "").lower()
    source_host = (urlparse(source.url).hostname or "").lower() if source.url else ""

    if any(
        marker in joined
        for marker in ("received signal 15", "received signal 2", "exiting normally, received signal")
    ):
        return "shutdown"
    if source.source_type == "file" and "no such file or directory" in joined:
        return "source"
    if source.source_type == "usb" and ("no such file" in joined or "cannot open video device" in joined):
        return "source"

    if source_host and source_host in joined and (not ingest_host or ingest_host not in joined):
        return "source"
    if ingest_host and ingest_host in joined:
        return "ingest"
    if "401 unauthorized" in joined or "403 forbidden" in joined:
        return "auth"
    if source.source_type == "rtsp" and not ever_published_frames:
        # Check whether the failure mentions the output scheme
        out_scheme = urlparse(ingest_base_url).scheme.lower()
        if out_scheme and f"{out_scheme}://" in joined:
            return "ingest"
        if "method describe failed" in joined or "404 not found" in joined:
            return "source"
        if any(m in joined for m in ("srt:", "could not write header", "error writing trailer")):
            return "ingest"
        return "source"
    if any(m in joined for m in _INGEST_ERROR_MARKERS):
        return "ingest"
    return "unknown"


@dataclass
class PublisherMetrics:
    state: str = "stopped"
    fps: float = 0.0
    bitrate_kbps: float = 0.0
    reconnects: int = 0
    last_frame_count: int = 0
    last_progress_time_sec: float = -1.0
    last_progress_size_kb: float = -1.0
    last_frame_at: float = 0.0
    has_published_progress: bool = False

    def to_dict(self) -> dict[str, Any]:
        return {
            "state": self.state,
            "fps": round(self.fps, 1),
            "bitrate_kbps": round(self.bitrate_kbps, 1),
            "reconnects": self.reconnects,
        }


class StreamPublisher:
    """Supervises a single camera's FFmpeg push subprocess with backoff & stall watchdog."""

    def __init__(
        self,
        *,
        cam_id: str,
        source: LocalCameraSource,
        camera_cfg: ServerCameraConfig,
        ingest_base_url: str,
        device_token: str,
        srt_passphrase: str = "",
        srt_username: str = "",
        srt_latency_ms: int = 200,
        srt_pkt_size: int = 1316,
        ffmpeg_bin: str = "ffmpeg",
        ffmpeg_major_version: Optional[int] = 6,
        hw_encoder: str = "auto",
        available_encoders: Optional[list[str]] = None,
        hw_class: str = "",
        allow_transcode: bool = True,
        stall_timeout_sec: int = 30,
        on_ingest_failure: Optional[Callable[[str, str], None]] = None,
        on_ingest_success: Optional[Callable[[str], None]] = None,
    ) -> None:
        self.cam_id = cam_id
        self.source = source
        self.camera_cfg = camera_cfg
        self.ingest_base_url = ingest_base_url
        self.device_token = device_token
        self.srt_passphrase = srt_passphrase
        self.srt_username = srt_username
        self.srt_latency_ms = srt_latency_ms
        self.srt_pkt_size = srt_pkt_size
        self.ffmpeg_bin = ffmpeg_bin
        self.ffmpeg_major_version = ffmpeg_major_version
        self.hw_encoder = hw_encoder
        self.available_encoders = available_encoders or []
        self.hw_class = hw_class
        self.allow_transcode = allow_transcode
        self.stall_timeout_sec = stall_timeout_sec
        self._on_ingest_failure = on_ingest_failure
        self._on_ingest_success = on_ingest_success

        self.metrics = PublisherMetrics(state="starting")
        self._stop_event = asyncio.Event()
        self._shutting_down = False
        self._task: Optional[asyncio.Task[None]] = None
        self._proc: Optional[asyncio.subprocess.Process] = None

    def begin_shutdown(self) -> None:
        """Flag shutdown immediately so exiting FFmpeg children never trigger failover or respawn."""
        self._shutting_down = True
        self._stop_event.set()

    def start(self) -> None:
        if self._shutting_down:
            return
        if self._task and not self._task.done():
            return
        self._stop_event.clear()
        self._task = asyncio.create_task(self._run_loop(), name=f"publisher-{self.cam_id}")

    async def stop(self) -> None:
        self._stop_event.set()
        await self._terminate_process()
        if self._task:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
            self._task = None
        self.metrics.state = "stopped"
        self.metrics.fps = 0.0
        self.metrics.bitrate_kbps = 0.0

    def is_running(self) -> bool:
        return self._task is not None and not self._task.done()

    async def _terminate_process(self) -> None:
        proc = self._proc
        if proc is None or proc.returncode is not None:
            return
        try:
            proc.terminate()
        except ProcessLookupError:
            return
        try:
            await asyncio.wait_for(proc.wait(), timeout=5.0)
        except asyncio.TimeoutError:
            try:
                proc.kill()
                await asyncio.wait_for(proc.wait(), timeout=2.0)
            except (ProcessLookupError, asyncio.TimeoutError):
                pass

    async def _probe_stream_height(self) -> Optional[int]:
        """Best-effort ffprobe of RTSP stream height (returns None on timeout/failure)."""
        if self.source.source_type != "rtsp" or not self.source.url:
            return None
        ffprobe_bin = self.ffmpeg_bin.replace("ffmpeg", "ffprobe") if "ffmpeg" in self.ffmpeg_bin else "ffprobe"
        try:
            proc = await asyncio.create_subprocess_exec(
                ffprobe_bin,
                "-v", "error",
                "-rtsp_transport", self.source.transport,
                "-select_streams", "v:0",
                "-show_entries", "stream=height",
                "-of", "csv=p=0",
                self.source.url,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.DEVNULL,
            )
            stdout, _ = await asyncio.wait_for(proc.communicate(), timeout=4.0)
            val = stdout.decode("utf-8", errors="ignore").strip().splitlines()
            if val and val[0].strip().isdigit():
                return int(val[0].strip())
        except Exception:
            return None
        return None

    async def _run_loop(self) -> None:
        attempt = 0
        probed_height: Optional[int] = None
        while not self._stop_event.is_set() and not self._shutting_down:
            started_at = time.monotonic()
            ever_published = False
            reported_stable = False
            stderr_tail: list[str] = []

            try:
                if (
                    probed_height is None
                    and self.allow_transcode
                    and resolve_target_resolution(self.camera_cfg) is not None
                    and self.source.source_type == "rtsp"
                ):
                    probed_height = await self._probe_stream_height()
                    if probed_height is not None:
                        logger.info("[%s] Probed RTSP source height=%dpx", self.cam_id, probed_height)

                ingest_url, output_format = build_ingest_url(
                    self.ingest_base_url,
                    self.camera_cfg.stream_path,
                    self.device_token,
                    srt_passphrase=self.srt_passphrase,
                    srt_username=self.srt_username,
                    srt_latency_ms=self.srt_latency_ms,
                    srt_pkt_size=self.srt_pkt_size,
                )
                cmd = build_ffmpeg_command(
                    self.source,
                    self.camera_cfg,
                    ingest_url,
                    output_format,
                    ffmpeg_bin=self.ffmpeg_bin,
                    ffmpeg_major_version=self.ffmpeg_major_version,
                    hw_encoder=self.hw_encoder,
                    available_encoders=self.available_encoders,
                    hw_class=self.hw_class,
                    allow_transcode=self.allow_transcode,
                    source_height=probed_height,
                )
            except Exception as exc:
                logger.error("[%s] Failed to build FFmpeg command: %s", self.cam_id, exc)
                self.metrics.state = "error"
                await self._sleep_backoff(attempt)
                attempt += 1
                continue

            logger.info(
                "[%s] Starting FFmpeg publisher -> %s (%s)",
                self.cam_id,
                redact_text(ingest_url),
                output_format,
            )
            self.metrics.state = "connecting"
            self.metrics.last_frame_count = 0
            self.metrics.last_progress_time_sec = -1.0
            self.metrics.last_progress_size_kb = -1.0
            self.metrics.has_published_progress = False
            self.metrics.last_frame_at = time.monotonic()

            try:
                self._proc = await asyncio.create_subprocess_exec(
                    *cmd,
                    stdin=asyncio.subprocess.DEVNULL,
                    stdout=asyncio.subprocess.DEVNULL,
                    stderr=asyncio.subprocess.PIPE,
                )
            except OSError as exc:
                logger.error("[%s] Could not launch FFmpeg: %s", self.cam_id, exc)
                self.metrics.state = "error"
                await self._sleep_backoff(attempt)
                attempt += 1
                continue

            assert self._proc.stderr is not None
            reader_task = asyncio.create_task(
                self._consume_stderr(self._proc.stderr, stderr_tail)
            )
            stalled = False
            while self._proc.returncode is None and not self._stop_event.is_set() and not self._shutting_down:
                await asyncio.sleep(1.0)
                now = time.monotonic()
                if self.metrics.has_published_progress:
                    ever_published = True
                    self.metrics.state = "publishing"
                    if not reported_stable and (now - started_at) >= _STABLE_RESET_SEC:
                        attempt = 0
                        reported_stable = True
                        if self._on_ingest_success:
                            self._on_ingest_success(self.cam_id)

                if (now - self.metrics.last_frame_at) > self.stall_timeout_sec:
                    logger.warning(
                        "[%s] FFmpeg stalled (no progress for >%ds); restarting",
                        self.cam_id,
                        self.stall_timeout_sec,
                    )
                    stalled = True
                    await self._terminate_process()
                    break

            if self._stop_event.is_set() or self._shutting_down:
                await self._terminate_process()
                reader_task.cancel()
                try:
                    await reader_task
                except asyncio.CancelledError:
                    pass
                break

            rc = await self._proc.wait()
            try:
                await asyncio.wait_for(reader_task, timeout=2.0)
            except asyncio.TimeoutError:
                reader_task.cancel()

            self._proc = None
            self.metrics.fps = 0.0
            self.metrics.bitrate_kbps = 0.0

            if self._stop_event.is_set() or self._shutting_down:
                break

            if (time.monotonic() - started_at) >= _STABLE_RESET_SEC and not stalled:
                attempt = 0

            kind = classify_ffmpeg_failure(
                stderr_tail,
                source=self.source,
                ingest_base_url=self.ingest_base_url,
                ever_published_frames=ever_published,
            )
            if rc in (-15, -2, 143, 130):
                kind = "shutdown"

            tail_summary = redact_text(stderr_tail[-1]) if stderr_tail else "no stderr"
            if kind == "shutdown":
                logger.info(
                    "[%s] FFmpeg exited due to signal/shutdown (rc=%s); ignoring for failover: %s",
                    self.cam_id,
                    rc,
                    tail_summary,
                )
                break

            self.metrics.reconnects += 1
            self.metrics.state = "reconnecting"

            logger.warning(
                "[%s] FFmpeg exited (rc=%s, kind=%s, stalled=%s): %s",
                self.cam_id,
                rc,
                kind,
                stalled,
                tail_summary,
            )
            if kind == "ingest" and self._on_ingest_failure and not self._shutting_down:
                self._on_ingest_failure(self.cam_id, tail_summary)

            if self._stop_event.is_set() or self._shutting_down:
                break
            await self._sleep_backoff(attempt)
            attempt += 1

    async def _consume_stderr(
        self,
        stream: asyncio.StreamReader,
        stderr_tail: list[str],
    ) -> None:
        buf = b""
        while True:
            chunk = await stream.read(1024)
            if not chunk:
                break
            buf += chunk
            # FFmpeg uses \r for live progress updates and \n for log lines
            parts = re.split(rb"[\r\n]+", buf)
            buf = parts.pop()
            for raw_line in parts:
                line = raw_line.decode("utf-8", errors="ignore").strip()
                if not line:
                    continue
                # FFmpeg emits 'frame=' during transcode, and 'size=... time=... bitrate=...' during -c:v copy
                if "frame=" in line or ("time=" in line and ("bitrate=" in line or "size=" in line)):
                    progressed = False
                    frame_m = _PROGRESS_FRAME_RE.search(line)
                    time_m = _PROGRESS_TIME_RE.search(line)
                    size_m = _PROGRESS_SIZE_RE.search(line)
                    fps_m = _PROGRESS_FPS_RE.search(line)
                    br_m = _PROGRESS_BITRATE_RE.search(line)
                    if frame_m:
                        frame_num = int(frame_m.group(1))
                        if frame_num > self.metrics.last_frame_count:
                            self.metrics.last_frame_count = frame_num
                            progressed = True
                    if time_m:
                        h_val, m_val, s_val = time_m.groups()
                        t_sec = int(h_val) * 3600 + int(m_val) * 60 + float(s_val)
                        if t_sec > self.metrics.last_progress_time_sec:
                            self.metrics.last_progress_time_sec = t_sec
                            progressed = True
                    if size_m:
                        sz_kb = float(size_m.group(1))
                        if sz_kb > self.metrics.last_progress_size_kb:
                            self.metrics.last_progress_size_kb = sz_kb
                            progressed = True
                    if progressed:
                        self.metrics.has_published_progress = True
                        self.metrics.last_frame_at = time.monotonic()
                    if fps_m:
                        self.metrics.fps = float(fps_m.group(1))
                    if br_m:
                        self.metrics.bitrate_kbps = float(br_m.group(1))
                else:
                    stderr_tail.append(redact_text(line))
                    if len(stderr_tail) > 40:
                        del stderr_tail[:-40]

    async def _sleep_backoff(self, attempt: int) -> None:
        base = _BACKOFF_SCHEDULE[min(attempt, len(_BACKOFF_SCHEDULE) - 1)]
        delay = base + random.uniform(0.0, base * 0.25)
        try:
            await asyncio.wait_for(self._stop_event.wait(), timeout=delay)
        except asyncio.TimeoutError:
            pass
