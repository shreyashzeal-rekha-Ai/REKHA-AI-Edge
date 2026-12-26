"""Hardware, OS, network, and FFmpeg capability telemetry collector."""

from __future__ import annotations

import os
import platform
import re
import shutil
import socket
import subprocess
from pathlib import Path
from typing import Any, Optional

import psutil


def normalize_os() -> str:
    sys_name = platform.system().lower()
    if sys_name.startswith("linux"):
        return "linux"
    if sys_name.startswith("darwin"):
        return "macos"
    if sys_name.startswith("win"):
        return "windows"
    return sys_name or "unknown"


def normalize_arch() -> str:
    machine = platform.machine().lower()
    mapping = {
        "x86_64": "amd64",
        "amd64": "amd64",
        "aarch64": "arm64",
        "arm64": "arm64",
        "armv7l": "armv7",
        "armv6l": "armv6",
    }
    return mapping.get(machine, machine or "unknown")


def detect_hw_class() -> str:
    """Best-effort hardware classification (Pi, Jetson, Linux/Windows/macOS host)."""
    if normalize_os() == "linux":
        model_path = Path("/proc/device-tree/model")
        if model_path.exists():
            try:
                model = model_path.read_text(encoding="utf-8", errors="ignore").strip("\x00 \n")
                lower = model.lower()
                if "raspberry pi 5" in lower:
                    return "raspberry_pi_5"
                if "raspberry pi 4" in lower:
                    return "raspberry_pi_4"
                if "raspberry pi" in lower:
                    return "raspberry_pi"
                if "jetson" in lower:
                    return "jetson"
            except OSError:
                pass
        if Path("/etc/nv_tegra_release").exists():
            return "jetson"
    return f"{normalize_os()}_{normalize_arch()}"


def detect_local_ip() -> str:
    """Determine primary outbound local IP without sending packets."""
    try:
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
            sock.connect(("192.0.2.1", 80))
            return sock.getsockname()[0]
    except OSError:
        try:
            return socket.gethostbyname(socket.gethostname())
        except OSError:
            return "127.0.0.1"


def read_cpu_temp_c() -> Optional[float]:
    """Read CPU/SoC temperature in Celsius if exposed by the platform."""
    try:
        temps = psutil.sensors_temperatures()
        if temps:
            for key in ("coretemp", "k10temp", "cpu_thermal", "soc_thermal", "acpitz"):
                entries = temps.get(key)
                if entries:
                    vals = [e.current for e in entries if e.current is not None]
                    if vals:
                        return round(float(max(vals)), 1)
            for entries in temps.values():
                vals = [e.current for e in entries if e.current is not None]
                if vals:
                    return round(float(max(vals)), 1)
    except (AttributeError, OSError, NotImplementedError):
        pass

    thermal_zone = Path("/sys/class/thermal/thermal_zone0/temp")
    if thermal_zone.exists():
        try:
            raw = int(thermal_zone.read_text(encoding="utf-8").strip())
            return round(raw / 1000.0 if raw > 1000 else float(raw), 1)
        except (OSError, ValueError):
            pass
    return None


def _can_use_encoder(ffmpeg_resolved: str, encoder: str) -> bool:
    """Quickly verify a hardware encoder can initialize on this host/container."""
    if encoder == "libx264":
        return True
    cmd = [ffmpeg_resolved, "-nostdin", "-hide_banner", "-loglevel", "error"]
    if encoder == "h264_vaapi":
        if not Path("/dev/dri/renderD128").exists():
            return False
        cmd.extend(["-vaapi_device", "/dev/dri/renderD128"])
    cmd.extend(["-f", "lavfi", "-i", "color=c=black:s=64x64:d=0.2:r=5"])
    if encoder == "h264_vaapi":
        cmd.extend(["-vf", "format=nv12,hwupload"])
    else:
        cmd.extend(["-pix_fmt", "yuv420p"])
    cmd.extend(["-frames:v", "1", "-c:v", encoder, "-f", "null", "-"])
    try:
        res = subprocess.run(cmd, capture_output=True, text=True, timeout=4, check=False)
        return res.returncode == 0
    except (OSError, subprocess.SubprocessError):
        return False


def probe_ffmpeg_capabilities(ffmpeg_bin: str = "ffmpeg") -> dict[str, Any]:
    """Probe FFmpeg availability, major version, SRT support, and H.264 encoders."""
    resolved = shutil.which(ffmpeg_bin) or ffmpeg_bin
    info: dict[str, Any] = {
        "ffmpeg": False,
        "ffmpeg_major_version": None,
        "srt_supported": False,
        "encoders": [],
        "hw_accel": [],
    }
    try:
        ver = subprocess.run(
            [resolved, "-version"],
            capture_output=True,
            text=True,
            timeout=5,
            check=False,
        )
        if ver.returncode != 0:
            return info
        info["ffmpeg"] = True
        match = re.search(r"ffmpeg version\s+n?(\d+)\.", ver.stdout)
        if match:
            info["ffmpeg_major_version"] = int(match.group(1))
    except (OSError, subprocess.SubprocessError):
        return info

    try:
        protos = subprocess.run(
            [resolved, "-protocols"],
            capture_output=True,
            text=True,
            timeout=5,
            check=False,
        )
        if re.search(r"^\s*srt\s*$", protos.stdout, re.MULTILINE):
            info["srt_supported"] = True
    except (OSError, subprocess.SubprocessError):
        pass

    try:
        encs = subprocess.run(
            [resolved, "-encoders"],
            capture_output=True,
            text=True,
            timeout=5,
            check=False,
        )
        candidates = ("h264_nvenc", "h264_v4l2m2m", "h264_vaapi", "libx264")
        listed = [name for name in candidates if name in encs.stdout]
        found = [name for name in listed if _can_use_encoder(resolved, name)]
        info["encoders"] = found
        hw = []
        for enc, accel in (
            ("h264_v4l2m2m", "v4l2m2m"),
            ("h264_nvenc", "nvenc"),
            ("h264_vaapi", "vaapi"),
        ):
            if enc in found:
                hw.append(accel)
        info["hw_accel"] = hw
    except (OSError, subprocess.SubprocessError):
        pass

    return info


class TelemetryCollector:
    """Collects static capabilities once and dynamic metrics on every heartbeat."""

    def __init__(self, ffmpeg_bin: str = "ffmpeg", state_dir: Optional[Path] = None) -> None:
        self.os_name = normalize_os()
        self.arch = normalize_arch()
        self.hw_class = detect_hw_class()
        self.ffmpeg_caps = probe_ffmpeg_capabilities(ffmpeg_bin)
        self.disk_path = str(state_dir.resolve()) if state_dir and state_dir.exists() else os.getcwd()
        # Prime psutil CPU measurement so first real call returns a meaningful sample
        try:
            psutil.cpu_percent(interval=None)
        except Exception:
            pass

    @property
    def ffmpeg_major_version(self) -> Optional[int]:
        return self.ffmpeg_caps.get("ffmpeg_major_version")

    @property
    def available_encoders(self) -> list[str]:
        return list(self.ffmpeg_caps.get("encoders", []))

    def pairing_payload(
        self,
        *,
        pairing_code: str,
        label: str,
        agent_version: str,
        local_camera_ids: list[str],
    ) -> dict[str, Any]:
        vm = psutil.virtual_memory()
        return {
            "pairing_code": pairing_code,
            "label": label,
            "reported_local_ip": detect_local_ip(),
            "os": self.os_name,
            "arch": self.arch,
            "hw_class": self.hw_class,
            "capabilities_json": {
                "ffmpeg": bool(self.ffmpeg_caps["ffmpeg"]),
                "srt_supported": bool(self.ffmpeg_caps["srt_supported"]),
                "hw_accel": list(self.ffmpeg_caps["hw_accel"]),
                "cpu_cores": os.cpu_count() or 1,
                "ram_mb": int(vm.total // (1024 * 1024)),
                # IDs only — never URLs or LAN credentials!
                "local_cameras": list(local_camera_ids),
            },
            "agent_version": agent_version,
        }

    def heartbeat_payload(
        self,
        *,
        agent_version: str,
        active_endpoint: str,
        active_streams: dict[str, dict[str, Any]],
    ) -> dict[str, Any]:
        vm = psutil.virtual_memory()
        try:
            disk = psutil.disk_usage(self.disk_path)
            disk_free_gb = round(disk.free / (1024 ** 3), 2)
        except OSError:
            disk_free_gb = None

        caps: dict[str, Any] = {
            "cpu_pct": round(psutil.cpu_percent(interval=None), 1),
            "ram_pct": round(vm.percent, 1),
            "disk_free_gb": disk_free_gb,
            "temp_c": read_cpu_temp_c(),
            "active_endpoint": active_endpoint,
            "active_streams": active_streams,
        }
        return {
            "reported_local_ip": detect_local_ip(),
            "os": self.os_name,
            "arch": self.arch,
            "hw_class": self.hw_class,
            "capabilities_json": caps,
            "agent_version": agent_version,
        }
