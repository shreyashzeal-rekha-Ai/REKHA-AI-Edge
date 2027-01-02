"""Supervisor entrypoint for rekha-edge.

Coordinates pairing, periodic heartbeats, Primary <-> Tailscale failover,
stream reconciliation, revocation handling, localhost /healthz, and signals.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import logging
import signal
import sys
import time
from pathlib import Path
from typing import Any, Optional
from urllib.parse import urlparse

from edge.api_client import (
    DeviceRevokedError,
    EdgeApiClient,
    EdgeApiError,
    ServerUnavailableError,
)
from edge.config import EdgeSettings, LocalCameraSource, load_local_cameras
from edge.endpoint_manager import EndpointManager, FailoverTransition
from edge.health import HealthServer
from edge.logging_utils import RedactingFilter, configure_logging
from edge.nvr_sync import (
    NvrTimeSyncResult,
    extract_rtsp_channel,
    is_local_lan_ip,
    sync_camera_substream_from_rtsp,
    sync_nvr_time_from_rtsp,
)
from edge.sources.onvif_discovery import discover_onvif_cameras
from edge.state import EndpointEntry, EndpointsConfig, StateStore
from edge.stream_manager import StreamManager
from edge.telemetry import TelemetryCollector

logger = logging.getLogger("edge.main")


class EdgeSupervisor:
    """Top-level async supervisor coordinating control and media planes."""

    def __init__(
        self,
        settings: EdgeSettings,
        *,
        local_cameras: dict[str, LocalCameraSource],
        redactor: RedactingFilter,
        api_client: Optional[EdgeApiClient] = None,
        state_store: Optional[StateStore] = None,
        telemetry: Optional[TelemetryCollector] = None,
        stream_manager: Optional[StreamManager] = None,
    ) -> None:
        self.settings = settings
        self.local_cameras = local_cameras
        self.redactor = redactor
        self.started_at = time.monotonic()

        self.store = state_store or StateStore(settings.state_file)
        self.api = api_client or EdgeApiClient(
            timeout_sec=settings.request_timeout_sec,
            user_agent=f"rekha-edge/{settings.agent_version}",
        )
        self.telemetry = telemetry or TelemetryCollector(
            ffmpeg_bin=settings.ffmpeg_bin,
            state_dir=settings.state_file.parent,
        )
        self.stream_manager = stream_manager or StreamManager(
            local_cameras,
            srt_passphrase=settings.srt_passphrase,
            srt_username=settings.srt_username,
            srt_latency_ms=settings.srt_latency_ms,
            srt_pkt_size=settings.srt_pkt_size,
            ffmpeg_bin=settings.ffmpeg_bin,
            ffmpeg_major_version=self.telemetry.ffmpeg_major_version,
            hw_encoder=settings.hw_encoder,
            available_encoders=self.telemetry.available_encoders,
            hw_class=self.telemetry.hw_class,
            allow_transcode=settings.allow_transcode,
            stall_timeout_sec=settings.stall_timeout_sec,
            motion_tail_sec=settings.motion_tail_sec,
            migrate_stagger_sec=settings.migrate_stagger_sec,
            on_ingest_failure=self._on_ingest_failure,
            on_ingest_success=self._on_ingest_success,
        )

        self.endpoint_manager: Optional[EndpointManager] = None
        self._stop_event = asyncio.Event()
        self._wake_event = asyncio.Event()
        self._shutting_down = False
        self._pending_migration: Optional[FailoverTransition] = None
        self._health_server: Optional[HealthServer] = None
        self._warned_no_server_cameras = False
        self._nvr_synced_targets: dict[tuple[str, int], tuple[int, Optional[int]]] = {}
        self._nvr_time_last_checked: dict[str, float] = {}
        self._nvr_time_status: dict[str, NvrTimeSyncResult] = {}

        # Register known secrets before any logging happens
        self.redactor.add_secrets(
            [
                settings.srt_passphrase,
                settings.pairing_code,
                *(cam.extract_secret() for cam in local_cameras.values()),
            ]
        )

    def request_stop(self) -> None:
        self._shutting_down = True
        self._pending_migration = None
        fn = getattr(self.stream_manager, "begin_shutdown", None)
        if callable(fn):
            fn()
        self._stop_event.set()
        self._wake_event.set()

    def _on_ingest_failure(self, cam_id: str, reason: str) -> None:
        if self._shutting_down or self._stop_event.is_set() or self.endpoint_manager is None:
            return
        transition = self.endpoint_manager.record_failure(f"ingest:{cam_id}: {reason}")
        if transition is not None:
            self._pending_migration = transition
            self._wake_event.set()

    def _on_ingest_success(self, cam_id: str) -> None:
        if self._shutting_down or self._stop_event.is_set():
            return
        if self.endpoint_manager is not None:
            self.endpoint_manager.record_success(f"ingest:{cam_id}")

    def health_snapshot(self) -> dict[str, Any]:
        st = self.store.state
        status = "revoked" if st.revoked else ("ok" if st.is_paired else "unpaired")
        return {
            "status": status,
            "device_id": st.device_id,
            "tenant_id": st.tenant_id,
            "active_endpoint": self.endpoint_manager.mode if self.endpoint_manager else st.active_endpoint,
            "active_api_endpoint": (
                self.endpoint_manager.api_mode if self.endpoint_manager else st.active_endpoint
            ),
            "revoked": st.revoked,
            "revoked_reason": st.revoked_reason,
            "uptime_sec": round(time.monotonic() - self.started_at, 1),
            "streams": self.stream_manager.active_streams_telemetry(),
        }

    def _init_endpoint_manager(self, endpoints: EndpointsConfig, initial_mode: str = "primary") -> None:
        mode = "backup" if initial_mode == "backup" and endpoints.backup else "primary"
        self.endpoint_manager = EndpointManager(
            endpoints,
            failure_threshold=self.settings.failover_failure_threshold,
            probe_interval_sec=self.settings.primary_probe_interval_sec,
            recovery_successes=self.settings.primary_recovery_successes,
            initial_mode=mode,
            preferred_primary_protocol=self.settings.preferred_primary_protocol,
            startup_grace_sec=self.settings.failover_startup_grace_sec,
        )

    async def _apply_transition(self, transition: FailoverTransition) -> None:
        if self._shutting_down or self._stop_event.is_set():
            return
        assert self.endpoint_manager is not None
        self.store.set_active_endpoint(self.endpoint_manager.mode)
        if not transition.migrate_ingest:
            return
        stagger = self.endpoint_manager.mode == "primary"  # smooth failback, immediate failover
        await self.stream_manager.migrate_endpoint(
            self.endpoint_manager.active_ingest_url,
            stagger=stagger,
        )

    async def ensure_paired(self) -> bool:
        """Load persisted pairing or perform one-time pairing using PAIRING_CODE."""
        st = self.store.load()
        if st.is_paired:
            assert st.device_token and st.endpoints
            self.redactor.add_secret(st.device_token)
            self._init_endpoint_manager(st.endpoints, initial_mode=st.active_endpoint)
            logger.info(
                "Loaded paired identity device_id=%s tenant_id=%s active_endpoint=%s",
                st.device_id,
                st.tenant_id,
                self.endpoint_manager.mode if self.endpoint_manager else "primary",
            )
            return True

        pairing_code = (self.settings.pairing_code or "").strip()
        if not pairing_code:
            logger.error(
                "Device is not paired (no device_token in %s) and PAIRING_CODE is empty. "
                "Set PAIRING_CODE in .env to pair.",
                self.settings.state_file,
            )
            return False

        candidates = [self.settings.bootstrap_api_url]
        if self.settings.bootstrap_backup_api_url:
            candidates.append(self.settings.bootstrap_backup_api_url)

        payload = self.telemetry.pairing_payload(
            pairing_code=pairing_code,
            label=self.settings.device_label,
            agent_version=self.settings.agent_version,
            local_camera_ids=sorted(self.local_cameras.keys()),
        )

        backoff = 2.0
        while not self._stop_event.is_set():
            for base_url in candidates:
                try:
                    logger.info("Attempting pairing with %s", base_url)
                    resp = await self.api.pair(base_url, payload)
                except ServerUnavailableError as exc:
                    logger.warning("Pairing unavailable at %s: %s", base_url, exc)
                    continue
                except EdgeApiError as exc:
                    logger.error("Pairing rejected by %s: %s", base_url, exc)
                    return False

                # Persist token atomically (0600) and erase pairing code from memory
                self.redactor.add_secret(resp.device_token)
                self.store.set_pairing(
                    device_id=resp.device_id,
                    tenant_id=resp.tenant_id,
                    device_token=resp.device_token,
                    heartbeat_interval_sec=resp.heartbeat_interval_sec,
                    endpoints=resp.endpoints,
                )
                self.settings.clear_pairing_code()
                payload["pairing_code"] = ""
                self._init_endpoint_manager(resp.endpoints, initial_mode="primary")
                logger.info(
                    "Paired successfully: device_id=%s tenant_id=%s heartbeat=%ds",
                    resp.device_id,
                    resp.tenant_id,
                    resp.heartbeat_interval_sec,
                )
                return True

            logger.warning("All bootstrap pairing URLs unreachable; retrying in %.0fs", backoff)
            try:
                await asyncio.wait_for(self._stop_event.wait(), timeout=backoff)
            except asyncio.TimeoutError:
                pass
            backoff = min(backoff * 2.0, 60.0)

        return False

    async def _sync_nvr_substreams(self, cameras: list[Any]) -> None:
        """Sync NVR ExtraFormat[0] per (nvr_host, channel_index) using max(target_fps) across shared cameras."""
        if not self.settings.nvr_sync_enabled or self._shutting_down:
            return
        # Group active RTSP cameras by (nvr_host, channel_index) so a lower-FPS camera
        # sharing the same NVR channel never overwrites a higher-FPS camera's NVR setting.
        grouped: dict[tuple[str, int], dict[str, Any]] = {}
        for cam in cameras:
            if not cam.active:
                continue
            local_src = self.local_cameras.get(cam.cam_id)
            rtsp_url = (local_src.url if local_src and local_src.source_type == "rtsp" else None) or (
                cam.source_url if cam.source_type == "rtsp" else None
            )
            if not rtsp_url:
                continue
            host = urlparse(rtsp_url).hostname or ""
            ch_idx = extract_rtsp_channel(rtsp_url)
            if not host or ch_idx is None:
                continue
            target_fps = cam.edge_send_fps if cam.edge_send_fps is not None else cam.fps_target
            bitrate = local_src.bitrate_kbps if local_src else None
            key = (host, ch_idx)
            entry = grouped.get(key)
            if entry is None:
                grouped[key] = {
                    "cam_ids": [cam.cam_id],
                    "rtsp_url": rtsp_url,
                    "fps": target_fps,
                    "bitrate": bitrate,
                }
            else:
                entry["cam_ids"].append(cam.cam_id)
                if target_fps > entry["fps"]:
                    entry["fps"] = target_fps
                    entry["rtsp_url"] = rtsp_url
                if bitrate is not None and (entry["bitrate"] is None or bitrate > entry["bitrate"]):
                    entry["bitrate"] = bitrate

        for key, entry in grouped.items():
            sig = (entry["fps"], entry["bitrate"])
            if self._nvr_synced_targets.get(key) == sig:
                continue
            label = "+".join(sorted(entry["cam_ids"]))
            result = await sync_camera_substream_from_rtsp(
                label,
                entry["rtsp_url"],
                entry["fps"],
                bitrate_kbps=entry["bitrate"],
                port=self.settings.nvr_sync_port,
                timeout_sec=self.settings.nvr_sync_timeout_sec,
            )
            if result.status in ("unchanged", "skipped") or (result.status == "updated" and result.verified):
                self._nvr_synced_targets[key] = sig

    async def heartbeat_once(self) -> int:
        """Execute a single heartbeat cycle. Returns sleep interval in seconds."""
        if self._shutting_down or self._stop_event.is_set():
            return self.settings.default_heartbeat_interval_sec
        st = self.store.state
        if not st.is_paired or self.endpoint_manager is None or not st.device_token:
            return self.settings.default_heartbeat_interval_sec

        # Handle any failover triggered asynchronously by FFmpeg ingest errors
        if self._pending_migration is not None:
            transition = self._pending_migration
            self._pending_migration = None
            await self._apply_transition(transition)

        # If on backup, probe primary for auto-failback (immediate on startup when persisted as backup)
        if self.endpoint_manager.should_probe_primary():
            ok = await self.api.probe_health(
                self.endpoint_manager.primary_api_url,
                timeout_sec=self.settings.primary_probe_timeout_sec,
            )
            transition = self.endpoint_manager.record_primary_probe(ok)
            if transition is not None:
                await self._apply_transition(transition)

        payload = self.telemetry.heartbeat_payload(
            agent_version=self.settings.agent_version,
            active_endpoint=self.endpoint_manager.mode,
            active_streams=self.stream_manager.active_streams_telemetry(),
        )

        try:
            resp = await self.api.heartbeat(
                self.endpoint_manager.active_api_url,
                st.device_token,
                payload,
            )
        except DeviceRevokedError as exc:
            logger.error(
                "DEVICE REVOKED OR SUSPENDED (%s). Stopping all streams immediately. "
                "Automatic re-pairing is disabled; operator must re-pair this device.",
                exc,
            )
            self.store.mark_revoked(str(exc))
            await self.stream_manager.stop_all()
            return self.settings.revoked_backoff_sec
        except ServerUnavailableError as exc:
            logger.warning("Heartbeat failed on api=%s (ingest=%s): %s", self.endpoint_manager.api_mode, self.endpoint_manager.mode, exc)
            ingest_ok = False
            healthy_fn = getattr(self.stream_manager, "has_healthy_ingest", None)
            if callable(healthy_fn):
                ingest_ok = bool(healthy_fn())
            transition = self.endpoint_manager.record_api_failure(str(exc), ingest_healthy=ingest_ok)
            if transition is not None:
                await self._apply_transition(transition)
                return 1.0  # send immediate heartbeat on backup API path
            return st.heartbeat_interval_sec or self.settings.default_heartbeat_interval_sec
        except EdgeApiError as exc:
            logger.error("Heartbeat API error on %s: %s", self.endpoint_manager.api_mode, exc)
            return st.heartbeat_interval_sec or self.settings.default_heartbeat_interval_sec

        # Heartbeat succeeded
        self.endpoint_manager.record_success("heartbeat")
        if resp.endpoints is not None:
            self.endpoint_manager.update_endpoints(resp.endpoints)

        self.store.update_from_heartbeat(
            heartbeat_interval_sec=resp.heartbeat_interval_sec,
            endpoints=resp.endpoints,
            cameras=resp.cameras,
            active_endpoint=self.endpoint_manager.mode,
        )

        for cam in resp.cameras:
            if cam.source_type == "rtsp" and cam.source_url:
                try:
                    secret = LocalCameraSource(source_type="rtsp", url=cam.source_url).extract_secret()
                    if secret:
                        self.redactor.add_secret(secret)
                except Exception:
                    pass

        await self._sync_nvr_substreams(resp.cameras)

        if self.settings.nvr_time_sync_enabled and not self._shutting_down:
            now_mono = time.monotonic()
            seen_hosts: set[str] = set()
            for cam in resp.cameras:
                if not cam.active:
                    continue
                local_src = self.local_cameras.get(cam.cam_id)
                rtsp_url = (local_src.url if local_src and local_src.source_type == "rtsp" else None) or (
                    cam.source_url if cam.source_type == "rtsp" else None
                )
                if not rtsp_url:
                    continue
                host = urlparse(rtsp_url).hostname or ""
                if not host or host in seen_hosts or not is_local_lan_ip(host):
                    continue
                seen_hosts.add(host)
                last_checked = self._nvr_time_last_checked.get(host)
                if last_checked is not None and (now_mono - last_checked) < self.settings.nvr_time_sync_interval_sec:
                    continue
                time_res = await sync_nvr_time_from_rtsp(
                    rtsp_url,
                    port=self.settings.nvr_sync_port,
                    timeout_sec=self.settings.nvr_sync_timeout_sec,
                    max_drift_sec=self.settings.nvr_time_max_drift_sec,
                    configure_ntp=self.settings.nvr_time_configure_ntp,
                    ntp_server_ip=self.settings.nvr_time_ntp_server_ip,
                    require_edge_ntp_sync=self.settings.nvr_time_require_edge_ntp_sync,
                )
                self._nvr_time_last_checked[host] = time.monotonic()
                self._nvr_time_status[host] = time_res

        await self.stream_manager.reconcile(
            resp.cameras,
            ingest_url=self.endpoint_manager.active_ingest_url,
            device_token=st.device_token,
        )
        if not resp.cameras and self.local_cameras and not self._warned_no_server_cameras:
            self._warned_no_server_cameras = True
            logger.warning(
                "Heartbeat returned 0 cameras while local_cameras.yaml has %s. "
                "Edge devices do not auto-register cameras; register them on RekhaAIServer via "
                "PUT /api/tenants/%s/devices/%s/cameras/<cam_id> (with X-Admin-Key).",
                sorted(self.local_cameras.keys()),
                resp.tenant_id,
                resp.device_id,
            )
        elif resp.cameras:
            self._warned_no_server_cameras = False
        return resp.heartbeat_interval_sec or self.settings.default_heartbeat_interval_sec

    async def run(self, *, once: bool = False) -> int:
        if self.settings.health_port > 0:
            self._health_server = HealthServer(
                host=self.settings.health_host,
                port=self.settings.health_port,
                status_provider=self.health_snapshot,
            )
            await self._health_server.start()

        try:
            paired = await self.ensure_paired()
            if not paired:
                return 1

            st = self.store.state
            # Start last-known-good cameras while we perform the first heartbeat
            if st.cameras and self.endpoint_manager and st.device_token and not st.revoked:
                await self.stream_manager.reconcile(
                    st.cameras,
                    ingest_url=self.endpoint_manager.active_ingest_url,
                    device_token=st.device_token,
                )

            if st.revoked:
                logger.error(
                    "State indicates device is currently revoked (%s). "
                    "Stopping streams and waiting for operator intervention (use --re-pair).",
                    st.revoked_reason,
                )
                await self.stream_manager.stop_all()

            while not self._stop_event.is_set():
                if self.store.state.revoked:
                    sleep_sec = self.settings.revoked_backoff_sec
                else:
                    sleep_sec = await self.heartbeat_once()

                if once:
                    return 0

                self._wake_event.clear()
                try:
                    await asyncio.wait_for(self._wake_event.wait(), timeout=sleep_sec)
                except asyncio.TimeoutError:
                    pass
            return 0
        finally:
            await self.shutdown()

    async def shutdown(self) -> None:
        self._shutting_down = True
        self._pending_migration = None
        fn = getattr(self.stream_manager, "begin_shutdown", None)
        if callable(fn):
            fn()
        logger.info("Shutting down rekha-edge supervisor")
        await self.stream_manager.stop_all()
        if self._health_server:
            await self._health_server.stop()
            self._health_server = None
        await self.api.aclose()


def _parse_args(argv: Optional[list[str]] = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Rekha AI Edge Agent (rekha-edge)")
    parser.add_argument("--env-file", default=".env", help="Path to .env file")
    parser.add_argument(
        "--re-pair",
        action="store_true",
        help="Clear stored device_token and perform a fresh pairing using PAIRING_CODE",
    )
    parser.add_argument(
        "--check-config",
        action="store_true",
        help="Validate .env, local_cameras.yaml, and FFmpeg capabilities then exit",
    )
    parser.add_argument(
        "--discover-onvif",
        action="store_true",
        help="Broadcast an ONVIF WS-Discovery probe on the local LAN and print results",
    )
    parser.add_argument(
        "--once",
        action="store_true",
        help="Perform pairing (if needed) and a single heartbeat then exit",
    )
    return parser.parse_args(argv)


def main(argv: Optional[list[str]] = None) -> int:
    args = _parse_args(argv)

    if args.discover_onvif:
        cameras = discover_onvif_cameras(timeout_sec=3.0)
        print(
            json.dumps(
                [
                    {"source_ip": c.source_ip, "xaddrs": c.xaddrs, "scopes": c.scopes}
                    for c in cameras
                ],
                indent=2,
            )
        )
        return 0

    env_path = Path(args.env_file)
    missing_explicit_env = not env_path.exists() and args.env_file != ".env"
    if env_path.exists():
        settings = EdgeSettings(_env_file=str(env_path))
    else:
        settings = EdgeSettings()

    redactor = configure_logging(level=settings.log_level, log_file=settings.log_file)
    if missing_explicit_env:
        logger.warning("Specified --env-file %s does not exist; using environment/defaults", env_path)
    local_cameras = load_local_cameras(settings.local_cameras_file)

    if args.check_config:
        collector = TelemetryCollector(
            ffmpeg_bin=settings.ffmpeg_bin,
            state_dir=settings.state_file.parent,
        )
        summary = {
            "os": collector.os_name,
            "arch": collector.arch,
            "hw_class": collector.hw_class,
            "ffmpeg": collector.ffmpeg_caps,
            "state_file": str(settings.state_file),
            "local_cameras_file": str(settings.local_cameras_file),
            "local_camera_ids": sorted(local_cameras.keys()),
            "preferred_primary_protocol": settings.preferred_primary_protocol,
            "bootstrap_api_url": settings.bootstrap_api_url,
            "bootstrap_backup_api_url": settings.bootstrap_backup_api_url,
            "health_endpoint": (
                f"http://{settings.health_host}:{settings.health_port}/healthz"
                if settings.health_port > 0
                else "disabled"
            ),
        }
        print(json.dumps(summary, indent=2))
        return 0

    store = StateStore(settings.state_file)
    if args.re_pair:
        logger.warning("--re-pair requested; clearing previous device pairing state")
        store.clear_pairing()

    supervisor = EdgeSupervisor(
        settings,
        local_cameras=local_cameras,
        redactor=redactor,
        state_store=store,
    )

    async def _runner() -> int:
        loop = asyncio.get_running_loop()
        for sig_name in ("SIGINT", "SIGTERM"):
            sig = getattr(signal, sig_name, None)
            if sig is not None:
                try:
                    loop.add_signal_handler(sig, supervisor.request_stop)
                except NotImplementedError:
                    pass
        return await supervisor.run(once=args.once)

    try:
        return asyncio.run(_runner())
    except KeyboardInterrupt:
        return 0


if __name__ == "__main__":
    sys.exit(main())
