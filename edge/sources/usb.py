"""USB camera device enumeration and FFmpeg input argument builder."""

from __future__ import annotations

import platform
from pathlib import Path
from typing import Optional


def list_usb_devices() -> list[str]:
    """List local V4L2 video devices on Linux."""
    if platform.system().lower().startswith("linux"):
        return sorted(str(p) for p in Path("/dev").glob("video*"))
    return []


def build_usb_input_args(
    device: str,
    *,
    width: Optional[int] = None,
    height: Optional[int] = None,
    fps: Optional[int] = None,
    os_name: Optional[str] = None,
) -> list[str]:
    """Build platform-appropriate FFmpeg input arguments for a USB/webcam device."""
    sys_name = (os_name or platform.system()).lower()
    args: list[str] = []

    if sys_name.startswith("linux"):
        args.extend(["-f", "v4l2"])
        if width and height:
            args.extend(["-video_size", f"{width}x{height}"])
        if fps:
            args.extend(["-framerate", str(fps)])
        args.extend(["-i", device])
        return args

    if sys_name.startswith("win"):
        args.extend(["-f", "dshow"])
        if width and height:
            args.extend(["-video_size", f"{width}x{height}"])
        if fps:
            args.extend(["-framerate", str(fps)])
        target = device if device.startswith("video=") else f"video={device}"
        args.extend(["-i", target])
        return args

    if sys_name.startswith("darwin") or sys_name == "macos":
        args.extend(["-f", "avfoundation"])
        if width and height:
            args.extend(["-video_size", f"{width}x{height}"])
        if fps:
            args.extend(["-framerate", str(fps)])
        args.extend(["-i", device])
        return args

    raise ValueError(f"Unsupported OS for USB capture: {sys_name}")
