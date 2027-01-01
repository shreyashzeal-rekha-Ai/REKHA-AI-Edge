"""Atomic, mode-0600 persistent state store for device identity and cached config."""

from __future__ import annotations

import json
import logging
import os
import stat
import tempfile
import threading
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Literal, Optional

from pydantic import BaseModel, Field

logger = logging.getLogger(__name__)


class EndpointEntry(BaseModel):
    api_url: str
    ingest_url: Optional[str] = None
    rtsps_url: Optional[str] = None


class EndpointsConfig(BaseModel):
    primary: EndpointEntry
    backup: Optional[EndpointEntry] = None


class ServerCameraConfig(BaseModel):
    cam_id: str
    stream_path: str
    source_type: Optional[str] = None
    source_url: Optional[str] = None
    fps_target: int = Field(default=5, ge=1, le=60)
    edge_send_fps: Optional[int] = Field(default=None, ge=1, le=60)
    mode: str = Field(default="relay")
    enabled_features: list[str] = Field(default_factory=list)
    zones_json: dict[str, Any] = Field(default_factory=dict)
    stream_resolution: Optional[Literal["580p", "720p", "1080p", "native"]] = None
    active: bool = True
    config_version: int = 1


class EdgeState(BaseModel):
    device_id: Optional[str] = None
    tenant_id: Optional[str] = None
    device_token: Optional[str] = None
    heartbeat_interval_sec: int = 15
    endpoints: Optional[EndpointsConfig] = None
    cameras: list[ServerCameraConfig] = Field(default_factory=list)
    active_endpoint: str = "primary"
    revoked: bool = False
    revoked_reason: Optional[str] = None
    paired_at: Optional[str] = None
    last_heartbeat_at: Optional[str] = None

    @property
    def is_paired(self) -> bool:
        return bool(self.device_id and self.device_token and self.endpoints)


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def atomic_write_json(path: Path, payload: dict[str, Any], mode: int = 0o600) -> None:
    """Atomically write JSON via tmp file -> fsync -> chmod 0600 -> rename."""
    path.parent.mkdir(parents=True, exist_ok=True)
    data = json.dumps(payload, indent=2, sort_keys=True).encode("utf-8")

    fd, tmp_name = tempfile.mkstemp(
        dir=str(path.parent),
        prefix=f".{path.name}.",
        suffix=".tmp",
    )
    try:
        try:
            os.fchmod(fd, mode)
        except (AttributeError, OSError):
            pass
        with os.fdopen(fd, "wb") as tmp_file:
            tmp_file.write(data)
            tmp_file.flush()
            os.fsync(tmp_file.fileno())
        os.replace(tmp_name, path)
        if os.name == "posix":
            try:
                os.chmod(path, mode)
            except OSError:
                pass
            # Best-effort directory fsync so rename is durable across power loss
            try:
                dir_fd = os.open(str(path.parent), os.O_RDONLY)
                try:
                    os.fsync(dir_fd)
                finally:
                    os.close(dir_fd)
            except OSError:
                pass
    except Exception:
        try:
            os.unlink(tmp_name)
        except OSError:
            pass
        raise


class StateStore:
    """Thread-safe wrapper around the persistent JSON state file."""

    def __init__(self, path: Path) -> None:
        self.path = path
        self._lock = threading.RLock()
        self._state = EdgeState()

    @property
    def state(self) -> EdgeState:
        with self._lock:
            return self._state.model_copy(deep=True)

    def load(self) -> EdgeState:
        with self._lock:
            if not self.path.exists():
                self._state = EdgeState()
                return self.state

            if os.name == "posix":
                try:
                    current_mode = stat.S_IMODE(self.path.stat().st_mode)
                    if current_mode & 0o077:
                        logger.warning(
                            "State file %s has permissive mode %o; tightening to 0600",
                            self.path,
                            current_mode,
                        )
                        os.chmod(self.path, 0o600)
                except OSError as exc:
                    logger.warning("Unable to inspect state file mode: %s", exc)

            try:
                raw = json.loads(self.path.read_text(encoding="utf-8"))
                self._state = EdgeState.model_validate(raw)
            except Exception as exc:
                backup_path = self.path.with_suffix(
                    f"{self.path.suffix}.corrupt.{int(datetime.now(timezone.utc).timestamp())}"
                )
                logger.error(
                    "State file %s is corrupt (%s); backing up to %s and starting unpaired",
                    self.path,
                    exc,
                    backup_path,
                )
                try:
                    os.replace(self.path, backup_path)
                except OSError as move_exc:
                    logger.warning("Could not back up corrupt state file: %s", move_exc)
                self._state = EdgeState()
            return self.state

    def save(self) -> None:
        with self._lock:
            atomic_write_json(
                self.path,
                self._state.model_dump(mode="json"),
                mode=0o600,
            )

    def set_pairing(
        self,
        *,
        device_id: str,
        tenant_id: str,
        device_token: str,
        heartbeat_interval_sec: int,
        endpoints: EndpointsConfig,
    ) -> EdgeState:
        with self._lock:
            self._state = EdgeState(
                device_id=device_id,
                tenant_id=tenant_id,
                device_token=device_token,
                heartbeat_interval_sec=heartbeat_interval_sec,
                endpoints=endpoints,
                cameras=[],
                active_endpoint="primary",
                revoked=False,
                revoked_reason=None,
                paired_at=_utc_now_iso(),
                last_heartbeat_at=None,
            )
            self.save()
            return self.state

    def update_from_heartbeat(
        self,
        *,
        heartbeat_interval_sec: int,
        endpoints: Optional[EndpointsConfig],
        cameras: list[ServerCameraConfig],
        active_endpoint: str,
    ) -> EdgeState:
        with self._lock:
            self._state.heartbeat_interval_sec = heartbeat_interval_sec
            if endpoints is not None:
                self._state.endpoints = endpoints
            self._state.cameras = cameras
            self._state.active_endpoint = active_endpoint
            self._state.revoked = False
            self._state.revoked_reason = None
            self._state.last_heartbeat_at = _utc_now_iso()
            self.save()
            return self.state

    def set_active_endpoint(self, active_endpoint: str) -> None:
        with self._lock:
            if self._state.active_endpoint != active_endpoint:
                self._state.active_endpoint = active_endpoint
                self.save()

    def mark_revoked(self, reason: str) -> EdgeState:
        with self._lock:
            self._state.revoked = True
            self._state.revoked_reason = reason
            self.save()
            return self.state

    def clear_pairing(self) -> EdgeState:
        with self._lock:
            self._state = EdgeState()
            if self.path.exists():
                self.save()
            return self.state
