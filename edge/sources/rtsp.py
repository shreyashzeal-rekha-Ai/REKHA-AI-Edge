"""Local IP camera RTSP URL validation and ffprobe helper."""

from __future__ import annotations

import json
import subprocess
from dataclasses import dataclass
from typing import Optional
from urllib.parse import urlparse, urlunparse


@dataclass
class RtspProbeResult:
    ok: bool
    codec: Optional[str] = None
    width: Optional[int] = None
    height: Optional[int] = None
    fps: Optional[float] = None
    error: Optional[str] = None


def validate_rtsp_url(url: str) -> str:
    """Validate an RTSP/RTSPS URL and return it normalized."""
    parsed = urlparse(url)
    if parsed.scheme not in {"rtsp", "rtsps"}:
        raise ValueError(f"Unsupported RTSP scheme: {parsed.scheme!r}")
    if not parsed.hostname:
        raise ValueError("RTSP URL is missing hostname")
    if parsed.port is not None and not (1 <= parsed.port <= 65535):
        raise ValueError(f"Invalid RTSP port: {parsed.port}")
    return url


def redact_rtsp_url(url: str) -> str:
    """Return RTSP URL with password masked for safe logging."""
    parsed = urlparse(url)
    if parsed.password is None:
        return url
    user = parsed.username or ""
    host = parsed.hostname or ""
    if ":" in host:  # IPv6 literal
        host = f"[{host}]"
    port = f":{parsed.port}" if parsed.port else ""
    netloc = f"{user}:***@{host}{port}"
    return urlunparse(parsed._replace(netloc=netloc))


def _parse_fps(rate_str: Optional[str]) -> Optional[float]:
    if not rate_str or rate_str == "0/0":
        return None
    if "/" in rate_str:
        num_s, den_s = rate_str.split("/", 1)
        try:
            num, den = float(num_s), float(den_s)
            if den > 0:
                return round(num / den, 2)
        except ValueError:
            return None
    try:
        return round(float(rate_str), 2)
    except ValueError:
        return None


def probe_rtsp_stream(
    url: str,
    *,
    ffprobe_bin: str = "ffprobe",
    transport: str = "tcp",
    timeout_sec: float = 8.0,
) -> RtspProbeResult:
    """Run ffprobe against a local RTSP camera to inspect its video codec/size/FPS."""
    validate_rtsp_url(url)
    cmd = [
        ffprobe_bin,
        "-v",
        "error",
        "-rtsp_transport",
        transport,
        "-select_streams",
        "v:0",
        "-show_entries",
        "stream=codec_name,width,height,r_frame_rate,avg_frame_rate",
        "-of",
        "json",
        url,
    ]
    try:
        proc = subprocess.run(
            cmd,
            capture_output=True,
            text=True,
            timeout=timeout_sec,
            check=False,
        )
    except (OSError, subprocess.SubprocessError) as exc:
        return RtspProbeResult(ok=False, error=str(exc))

    if proc.returncode != 0:
        return RtspProbeResult(ok=False, error=(proc.stderr or "ffprobe failed").strip()[:200])

    try:
        data = json.loads(proc.stdout)
        streams = data.get("streams") or []
        if not streams:
            return RtspProbeResult(ok=False, error="No video stream found")
        s = streams[0]
        fps = _parse_fps(s.get("avg_frame_rate")) or _parse_fps(s.get("r_frame_rate"))
        return RtspProbeResult(
            ok=True,
            codec=s.get("codec_name"),
            width=s.get("width"),
            height=s.get("height"),
            fps=fps,
        )
    except (ValueError, KeyError) as exc:
        return RtspProbeResult(ok=False, error=f"Failed to parse ffprobe output: {exc}")
