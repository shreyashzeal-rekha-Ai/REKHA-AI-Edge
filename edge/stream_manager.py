"""Reconciles desired server camera policy against local per-camera publishers."""

from __future__ import annotations

import asyncio
import hashlib
import logging
from dataclasses import dataclass
from typing import Any, Callable, Optional

from edge.config import LocalCameraSource
from edge.motion_gate import MotionGatedWorker
from edge.publisher import StreamPublisher
from edge.state import ServerCameraConfig

logger = logging.getLogger(__name__)


@dataclass
class _ManagedWorker:
    signature: tuple[Any, ...]
    camera_cfg: ServerCameraConfig
    worker: StreamPublisher | MotionGatedWorker


def _camera_signature(cfg: ServerCameraConfig, ingest_url: str, device_token: str) -> tuple[Any, ...]:
    src_hash = hashlib.sha256((cfg.source_url or "").encode("utf-8")).hexdigest()[:16] if cfg.source_url else ""
    res_key = cfg.stream_resolution or (cfg.zones_json or {}).get("stream_resolution") or "native"
    return (
        cfg.stream_path,
        cfg.config_version,
        cfg.mode,
        cfg.fps_target,
        cfg.edge_send_fps,
        res_key,
        cfg.active,
        src_hash,
        ingest_url,
        device_token,
    )


class StreamManager:
    """Supervises isolated per-camera workers; one bad camera never affects others."""

    def __init__(
        self,
        local_cameras: dict[str, LocalCameraSource],
        *,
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
        motion_tail_sec: int = 15,
        migrate_stagger_sec: float = 2.0,
        on_ingest_failure: Optional[Callable[[str, str], None]] = None,
        on_ingest_success: Optional[Callable[[str], None]] = None,
        publisher_cls: type[StreamPublisher] = StreamPublisher,
    ) -> None:
        self.local_cameras = local_cameras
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
        self.motion_tail_sec = motion_tail_sec
        self.migrate_stagger_sec = migrate_stagger_sec
        self._on_ingest_failure = on_ingest_failure
        self._on_ingest_success = on_ingest_success
        self._publisher_cls = publisher_cls

        self._workers: dict[str, _ManagedWorker] = {}
        self._unmapped_ids: set[str] = set()
        self._inactive_ids: set[str] = set()
        self._lock = asyncio.Lock()
        self._last_cameras: list[ServerCameraConfig] = []
        self._last_ingest_url: Optional[str] = None
        self._last_device_token: Optional[str] = None
        self._shutting_down = False

    def begin_shutdown(self) -> None:
        """Mark manager and all active publishers as shutting down to suppress false failovers."""
        self._shutting_down = True
        for managed in list(self._workers.values()):
            fn = getattr(managed.worker, "begin_shutdown", None)
            if callable(fn):
                fn()

    def has_healthy_ingest(self, max_stale_sec: float = 15.0) -> bool:
        """Return True if at least one active publisher is currently publishing cleanly."""
        import time as _time

        now = _time.monotonic()
        for managed in self._workers.values():
            worker = managed.worker
            if isinstance(worker, MotionGatedWorker):
                m = worker.metrics_dict()
                if m.get("state") == "publishing":
                    return True
                continue
            metrics = worker.metrics
            if metrics.state != "publishing":
                continue
            if metrics.last_frame_at <= 0.0 or (now - metrics.last_frame_at) <= max_stale_sec:
                return True
        return False

    def _make_publisher(
        self,
        cam_id: str,
        source: LocalCameraSource,
        cfg: ServerCameraConfig,
        ingest_url: str,
        device_token: str,
    ) -> StreamPublisher:
        return self._publisher_cls(
            cam_id=cam_id,
            source=source,
            camera_cfg=cfg,
            ingest_base_url=ingest_url,
            device_token=device_token,
            srt_passphrase=self.srt_passphrase,
            srt_username=self.srt_username,
            srt_latency_ms=self.srt_latency_ms,
            srt_pkt_size=self.srt_pkt_size,
            ffmpeg_bin=self.ffmpeg_bin,
            ffmpeg_major_version=self.ffmpeg_major_version,
            hw_encoder=self.hw_encoder,
            available_encoders=self.available_encoders,
            hw_class=self.hw_class,
            allow_transcode=self.allow_transcode,
            stall_timeout_sec=self.stall_timeout_sec,
            on_ingest_failure=self._on_ingest_failure,
            on_ingest_success=self._on_ingest_success,
        )

    def _build_worker(
        self,
        cam_id: str,
        source: LocalCameraSource,
        cfg: ServerCameraConfig,
        ingest_url: str,
        device_token: str,
    ) -> StreamPublisher | MotionGatedWorker:
        if cfg.mode == "motion_gate":
            return MotionGatedWorker(
                cam_id=cam_id,
                source=source,
                publisher_factory=lambda: self._make_publisher(
                    cam_id, source, cfg, ingest_url, device_token
                ),
                tail_sec=self.motion_tail_sec,
            )
        if cfg.mode != "relay":
            logger.warning(
                "[%s] Camera mode '%s' is not yet implemented locally; running in 'relay' mode",
                cam_id,
                cfg.mode,
            )
        return self._make_publisher(cam_id, source, cfg, ingest_url, device_token)

    async def reconcile(
        self,
        cameras: list[ServerCameraConfig],
        *,
        ingest_url: Optional[str],
        device_token: Optional[str],
        stagger_sec: float = 0.0,
    ) -> None:
        """Start/stop/reload workers so running set matches desired server cameras."""
        async with self._lock:
            if self._shutting_down:
                logger.debug("Skipping stream reconcile during shutdown")
                return
            self._last_cameras = list(cameras)
            self._last_ingest_url = ingest_url
            self._last_device_token = device_token

            if not ingest_url or not device_token:
                await self._stop_all_locked()
                return

            desired_ids = {c.cam_id for c in cameras}
            self._unmapped_ids.clear()
            self._inactive_ids.clear()

            # Stop cameras removed from server assignment
            for cam_id in list(self._workers.keys()):
                if cam_id not in desired_ids:
                    logger.info("[%s] Removed from server assignment; stopping publisher", cam_id)
                    await self._workers.pop(cam_id).worker.stop()

            migrated_any = False
            for cfg in cameras:
                if self._shutting_down:
                    logger.debug("Aborting stream reconcile loop during shutdown")
                    return
                if not cfg.active:
                    self._inactive_ids.add(cfg.cam_id)
                    if cfg.cam_id in self._workers:
                        logger.info("[%s] Marked inactive by server; stopping publisher", cfg.cam_id)
                        await self._workers.pop(cfg.cam_id).worker.stop()
                    continue

                source = self.local_cameras.get(cfg.cam_id)
                if source is None and cfg.source_type == "rtsp" and cfg.source_url:
                    try:
                        candidate = LocalCameraSource(
                            source_type="rtsp",
                            url=cfg.source_url,
                            transport="tcp",
                        )
                        candidate.validate_source(cfg.cam_id)
                        source = candidate
                    except Exception as exc:
                        logger.warning(
                            "[%s] Invalid server-supplied RTSP source_url (%s)",
                            cfg.cam_id,
                            type(exc).__name__,
                        )
                        source = None
                if source is None:
                    logger.warning(
                        "[%s] Server assigned camera has no entry in local_cameras.yaml and no valid server RTSP URL",
                        cfg.cam_id,
                    )
                    self._unmapped_ids.add(cfg.cam_id)
                    if cfg.cam_id in self._workers:
                        await self._workers.pop(cfg.cam_id).worker.stop()
                    continue

                sig = _camera_signature(cfg, ingest_url, device_token)
                existing = self._workers.get(cfg.cam_id)
                if existing and existing.signature == sig:
                    continue

                if existing:
                    if stagger_sec > 0 and migrated_any:
                        await asyncio.sleep(stagger_sec)
                        if self._shutting_down:
                            return
                    logger.info(
                        "[%s] Reloading publisher (config_version=%d, mode=%s, fps=%d, edge_send_fps=%s)",
                        cfg.cam_id,
                        cfg.config_version,
                        cfg.mode,
                        cfg.fps_target,
                        cfg.edge_send_fps,
                    )
                    await existing.worker.stop()
                    if self._shutting_down:
                        return
                    migrated_any = True

                worker = self._build_worker(cfg.cam_id, source, cfg, ingest_url, device_token)
                worker.start()
                self._workers[cfg.cam_id] = _ManagedWorker(
                    signature=sig,
                    camera_cfg=cfg,
                    worker=worker,
                )

    async def migrate_endpoint(
        self,
        new_ingest_url: Optional[str],
        *,
        stagger: bool = False,
    ) -> None:
        """Restart running camera workers onto a new ingest endpoint."""
        if self._shutting_down:
            logger.debug("Skipping endpoint migration during shutdown")
            return
        await self.reconcile(
            self._last_cameras,
            ingest_url=new_ingest_url,
            device_token=self._last_device_token,
            stagger_sec=self.migrate_stagger_sec if stagger else 0.0,
        )

    async def _stop_all_locked(self) -> None:
        if not self._workers:
            return
        for managed in self._workers.values():
            fn = getattr(managed.worker, "begin_shutdown", None)
            if callable(fn):
                fn()
        await asyncio.gather(
            *(managed.worker.stop() for managed in self._workers.values()),
            return_exceptions=True,
        )
        self._workers.clear()

    async def stop_all(self) -> None:
        async with self._lock:
            await self._stop_all_locked()

    def active_streams_telemetry(self) -> dict[str, dict[str, Any]]:
        """Build the `active_streams` map reported inside /api/edge/heartbeat."""
        out: dict[str, dict[str, Any]] = {}
        for cam_id, managed in self._workers.items():
            if isinstance(managed.worker, MotionGatedWorker):
                entry = dict(managed.worker.metrics_dict())
            else:
                entry = dict(managed.worker.metrics.to_dict())
            entry["send_fps_cap"] = managed.camera_cfg.edge_send_fps
            out[cam_id] = entry
        for cam_id in self._unmapped_ids:
            out[cam_id] = {"state": "unmapped", "fps": 0.0, "bitrate_kbps": 0.0, "reconnects": 0}
        for cam_id in self._inactive_ids:
            out[cam_id] = {"state": "inactive", "fps": 0.0, "bitrate_kbps": 0.0, "reconnects": 0}
        return out
