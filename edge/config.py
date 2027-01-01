"""Environment settings and local camera source configuration loader."""

from __future__ import annotations

from pathlib import Path
from typing import Literal, Optional
from urllib.parse import urlparse

import yaml
from pydantic import BaseModel, Field, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class EdgeSettings(BaseSettings):
    """Runtime settings loaded from environment variables and optional .env file."""

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
        case_sensitive=False,
    )

    # Bootstrap URLs (used only before first pairing; server endpoints override afterward)
    bootstrap_api_url: str = Field(default="https://api.yourdomain.com")
    bootstrap_backup_api_url: Optional[str] = Field(default=None)
    pairing_code: Optional[str] = Field(default=None)

    # Persistent state & local camera mappings
    state_file: Path = Field(default=Path("/var/lib/rekha-edge/state.json"))
    local_cameras_file: Path = Field(default=Path("/etc/rekha-edge/local_cameras.yaml"))

    # Stream transport settings
    srt_passphrase: str = Field(default="")
    srt_username: str = Field(default="")
    srt_latency_ms: int = Field(default=200, ge=20, le=5000)
    srt_pkt_size: int = Field(default=1316, ge=188, le=1456)
    preferred_primary_protocol: Literal["srt", "rtsps"] = Field(default="srt")
    ffmpeg_bin: str = Field(default="ffmpeg")
    ffprobe_bin: str = Field(default="ffprobe")
    hw_encoder: Literal[
        "auto",
        "none",
        "h264_v4l2m2m",
        "h264_nvenc",
        "h264_vaapi",
        "libx264",
    ] = Field(default="auto")
    allow_transcode: bool = Field(default=True)

    # Failover timing
    failover_failure_threshold: int = Field(default=3, ge=1, le=20)
    primary_probe_interval_sec: int = Field(default=300, ge=5, le=3600)
    primary_recovery_successes: int = Field(default=2, ge=1, le=10)
    failover_startup_grace_sec: float = Field(default=15.0, ge=0.0, le=120.0)
    request_timeout_sec: float = Field(default=10.0, ge=1.0, le=120.0)
    primary_probe_timeout_sec: float = Field(default=5.0, ge=1.0, le=30.0)

    # Heartbeat, watchdog & motion gate
    default_heartbeat_interval_sec: int = Field(default=15, ge=5, le=300)
    revoked_backoff_sec: int = Field(default=300, ge=10, le=3600)
    stall_timeout_sec: int = Field(default=30, ge=5, le=300)
    motion_tail_sec: int = Field(default=15, ge=1, le=300)
    migrate_stagger_sec: float = Field(default=2.0, ge=0.0, le=30.0)

    # Optional localhost-only health endpoint (set port=0 to disable)
    health_host: str = Field(default="127.0.0.1")
    health_port: int = Field(default=9108, ge=0, le=65535)

    # Optional CP Plus / Dahua NVR Sub-Stream CGI auto-sync (strictly ExtraFormat[0])
    nvr_sync_enabled: bool = Field(default=False)
    nvr_sync_port: int = Field(default=443, ge=1, le=65535)
    nvr_sync_timeout_sec: float = Field(default=5.0, ge=1.0, le=30.0)

    # Optional CP Plus / Dahua NVR clock verification, CGI time sync, and NTP config
    nvr_time_sync_enabled: bool = Field(default=False)
    nvr_time_sync_interval_sec: int = Field(default=900, ge=60, le=86400)
    nvr_time_max_drift_sec: float = Field(default=5.0, ge=1.0, le=300.0)
    nvr_time_configure_ntp: bool = Field(default=True)
    nvr_time_ntp_server_ip: Optional[str] = Field(default=None)
    nvr_time_require_edge_ntp_sync: bool = Field(default=True)

    # Hardware / logging metadata
    log_level: str = Field(default="INFO")
    log_file: Optional[str] = Field(default=None)
    device_label: str = Field(default="rekha-edge-01")
    agent_version: str = Field(default="1.0.0")

    @field_validator("bootstrap_api_url", "bootstrap_backup_api_url")
    @classmethod
    def _strip_trailing_slash(cls, v: Optional[str]) -> Optional[str]:
        if v is None:
            return None
        cleaned = v.strip().rstrip("/")
        return cleaned or None

    def clear_pairing_code(self) -> None:
        """Erase pairing code from in-memory settings after successful pairing."""
        self.pairing_code = None


class LocalCameraSource(BaseModel):
    """Local camera configuration that NEVER leaves the edge device."""

    source_type: Literal["rtsp", "usb", "file"]
    # RTSP fields
    url: Optional[str] = None
    transport: Literal["tcp", "udp"] = "tcp"
    # USB fields
    device: Optional[str] = None
    width: Optional[int] = Field(default=None, gt=0)
    height: Optional[int] = Field(default=None, gt=0)
    fps: Optional[int] = Field(default=None, gt=0, le=120)
    # File fields
    path: Optional[str] = None
    loop: bool = True
    # Common
    prefer_copy: bool = True
    bitrate_kbps: Optional[int] = Field(default=None, gt=50, le=20000)

    def validate_source(self, cam_id: str) -> None:
        if self.source_type == "rtsp":
            if not self.url:
                raise ValueError(f"Camera '{cam_id}': rtsp source requires 'url'")
            parsed = urlparse(self.url)
            if parsed.scheme not in {"rtsp", "rtsps"}:
                raise ValueError(
                    f"Camera '{cam_id}': invalid RTSP scheme '{parsed.scheme}'"
                )
            if not parsed.hostname:
                raise ValueError(f"Camera '{cam_id}': RTSP URL missing hostname")
        elif self.source_type == "usb":
            if not self.device:
                raise ValueError(f"Camera '{cam_id}': usb source requires 'device'")
        elif self.source_type == "file":
            if not self.path:
                raise ValueError(f"Camera '{cam_id}': file source requires 'path'")

    def extract_secret(self) -> Optional[str]:
        """Return any embedded password in the source URL for log redaction."""
        if self.source_type == "rtsp" and self.url:
            parsed = urlparse(self.url)
            return parsed.password
        return None


def load_local_cameras(path: Path) -> dict[str, LocalCameraSource]:
    """Load and validate local_cameras.yaml mapping cam_id -> LocalCameraSource."""
    if not path.exists():
        return {}
    raw = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
    if not isinstance(raw, dict):
        raise ValueError(f"{path}: top-level YAML must be a mapping")
    cameras_raw = raw.get("cameras") or {}
    if not isinstance(cameras_raw, dict):
        raise ValueError(f"{path}: 'cameras' must be a mapping")

    result: dict[str, LocalCameraSource] = {}
    for cam_id, entry in cameras_raw.items():
        if not isinstance(entry, dict):
            raise ValueError(f"{path}: camera '{cam_id}' entry must be a mapping")
        source = LocalCameraSource.model_validate(entry)
        source.validate_source(str(cam_id))
        result[str(cam_id)] = source
    return result
