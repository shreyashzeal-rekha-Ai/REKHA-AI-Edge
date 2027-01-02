"""Comprehensive tests for rekha-edge control plane, failover, publisher, and revocation."""

from __future__ import annotations

import asyncio
import json
import os
import stat
from pathlib import Path
from typing import Any

import httpx
import pytest

from edge.api_client import EdgeApiClient
from edge.config import EdgeSettings, LocalCameraSource, load_local_cameras
from edge.endpoint_manager import EndpointManager
from edge.health import HealthServer
from edge.logging_utils import RedactingFilter
from edge.main import EdgeSupervisor
from edge.publisher import (
    PublisherMetrics,
    build_ffmpeg_command,
    build_ingest_url,
    classify_ffmpeg_failure,
)
from edge.state import EndpointEntry, EndpointsConfig, ServerCameraConfig, StateStore
from edge.stream_manager import StreamManager
from edge.telemetry import TelemetryCollector


class FakePublisher:
    """In-memory stand-in for StreamPublisher to test lifecycle & revocation."""

    instances: list["FakePublisher"] = []

    def __init__(self, *, cam_id: str, ingest_base_url: str, camera_cfg: ServerCameraConfig, **kwargs: Any) -> None:
        self.cam_id = cam_id
        self.ingest_base_url = ingest_base_url
        self.camera_cfg = camera_cfg
        self.started = False
        self.stopped = False
        self.metrics = PublisherMetrics(state="publishing", fps=5.0, bitrate_kbps=480.0)
        FakePublisher.instances.append(self)

    def start(self) -> None:
        self.started = True
        self.stopped = False

    async def stop(self) -> None:
        self.stopped = True
        self.metrics.state = "stopped"


def _sample_endpoints() -> EndpointsConfig:
    return EndpointsConfig(
        primary=EndpointEntry(
            api_url="https://api.example.com",
            ingest_url="srt://ingest.example.com:8890",
            rtsps_url="rtsps://ingest.example.com:8322",
        ),
        backup=EndpointEntry(
            api_url="https://server.tailnet.ts.net",
            ingest_url="rtsp://100.64.0.10:8554",
        ),
    )


def test_state_store_atomic_mode_0600_and_tightening(tmp_path: Path) -> None:
    state_path = tmp_path / "state.json"
    store = StateStore(state_path)
    store.set_pairing(
        device_id="dev_123",
        tenant_id="tenant_a",
        device_token="rkd_secret_token",
        heartbeat_interval_sec=15,
        endpoints=_sample_endpoints(),
    )
    if os.name == "posix":
        mode = stat.S_IMODE(state_path.stat().st_mode)
        assert mode == 0o600
        os.chmod(state_path, 0o644)

    reloaded = StateStore(state_path)
    st = reloaded.load()
    assert st.device_id == "dev_123"
    assert st.tenant_id == "tenant_a"
    assert st.is_paired
    if os.name == "posix":
        assert stat.S_IMODE(state_path.stat().st_mode) == 0o600


def test_redacting_filter_masks_all_secrets() -> None:
    rf = RedactingFilter()
    rf.add_secrets(["rkd_super_secret", "my_srt_pass", "ABCD-EFGH-IJKL-MNOP"])

    sample = (
        "ffmpeg -i rtsp://admin:camPass99@192.168.1.20:554/stream1 "
        "srt://ingest.example.com:8890?streamid=publish:tenant_a/dev_1/cam_a1::rkd_super_secret"
        "&passphrase=my_srt_pass&latency=200000 Authorization: Bearer rkd_super_secret "
        "code=ABCD-EFGH-IJKL-MNOP"
    )
    redacted = rf.redact(sample)
    for leaked in ("camPass99", "rkd_super_secret", "my_srt_pass", "ABCD-EFGH-IJKL-MNOP"):
        assert leaked not in redacted
    assert "rtsp://admin:***@192.168.1.20:554/stream1" in redacted


def test_local_cameras_yaml_and_pairing_payload_hides_credentials(tmp_path: Path) -> None:
    cam_yaml = tmp_path / "local_cameras.yaml"
    cam_yaml.write_text(
        """
cameras:
  cam_a1:
    source_type: rtsp
    url: rtsp://viewer:topsecret@192.168.1.20:554/Streaming/Channels/102
    transport: tcp
    prefer_copy: true
  cam_test:
    source_type: file
    path: /media/sample.mp4
    loop: true
""",
        encoding="utf-8",
    )
    cams = load_local_cameras(cam_yaml)
    assert set(cams.keys()) == {"cam_a1", "cam_test"}
    assert cams["cam_a1"].extract_secret() == "topsecret"

    collector = TelemetryCollector(ffmpeg_bin="nonexistent_ffmpeg_for_test", state_dir=tmp_path)
    payload = collector.pairing_payload(
        pairing_code="ABCD-1234",
        label="site-a-nvr-01",
        agent_version="1.0.0",
        local_camera_ids=sorted(cams.keys()),
    )
    serialized = json.dumps(payload)
    assert "topsecret" not in serialized
    assert "192.168.1.20" not in serialized
    assert payload["capabilities_json"]["local_cameras"] == ["cam_a1", "cam_test"]


def test_endpoint_manager_failover_and_auto_failback() -> None:
    now = [100.0]
    em = EndpointManager(
        _sample_endpoints(),
        failure_threshold=3,
        probe_interval_sec=300,
        recovery_successes=2,
        clock=lambda: now[0],
    )
    assert em.mode == "primary"
    assert em.record_failure("timeout 1") is None
    assert em.record_failure("timeout 2") is None
    tr = em.record_failure("timeout 3")
    assert tr is not None and tr.current == "backup"
    assert em.active_api_url == "https://server.tailnet.ts.net"
    assert em.active_ingest_url == "rtsp://100.64.0.10:8554"

    # Not time to probe yet
    now[0] += 60.0
    assert not em.should_probe_primary()

    # Probe interval elapsed
    now[0] += 241.0
    assert em.should_probe_primary()
    assert em.record_primary_probe(True) is None
    assert em.mode == "backup"

    # Second confirmation probe succeeds promptly
    now[0] += 5.0
    assert em.should_probe_primary()
    back = em.record_primary_probe(True)
    assert back is not None and back.current == "primary"
    assert em.active_api_url == "https://api.example.com"


def test_build_ingest_urls_and_ffmpeg_commands() -> None:
    srt_url, srt_fmt = build_ingest_url(
        "srt://ingest.example.com:8890",
        "tenant_a/dev_1/cam_a1",
        "rkd_tok123",
        srt_passphrase="s@fe pass",
        srt_latency_ms=200,
        srt_pkt_size=1316,
    )
    assert srt_fmt == "mpegts"
    assert srt_url == (
        "srt://ingest.example.com:8890"
        "?streamid=publish:tenant_a/dev_1/cam_a1::rkd_tok123"
        "&passphrase=s%40fe%20pass&latency=200000&pkt_size=1316"
    )

    rtsps_url, rtsps_fmt = build_ingest_url(
        "rtsps://ingest.example.com:8322",
        "tenant_a/dev_1/cam_a1",
        "rkd_tok123",
    )
    assert rtsps_fmt == "rtsp"
    assert rtsps_url == "rtsps://ingest.example.com:8322/tenant_a/dev_1/cam_a1?token=rkd_tok123"

    src = LocalCameraSource(
        source_type="rtsp",
        url="rtsp://user:pass@192.168.1.20:554/stream2",
        transport="tcp",
        prefer_copy=True,
    )
    cfg = ServerCameraConfig(cam_id="cam_a1", stream_path="tenant_a/dev_1/cam_a1", fps_target=5)
    cmd6 = build_ffmpeg_command(src, cfg, srt_url, srt_fmt, ffmpeg_major_version=6)
    assert "-timeout" in cmd6
    assert "-an" in cmd6
    assert "-c:v" in cmd6 and "copy" in cmd6
    assert cmd6[-2:] == ["mpegts", srt_url]

    cmd4 = build_ffmpeg_command(src, cfg, srt_url, srt_fmt, ffmpeg_major_version=4)
    assert "-stimeout" in cmd4

    usb_src = LocalCameraSource(source_type="usb", device="/dev/video0", width=640, height=480, fps=10)
    usb_cmd = build_ffmpeg_command(
        usb_src,
        cfg,
        rtsps_url,
        rtsps_fmt,
        available_encoders=["libx264"],
        hw_encoder="auto",
    )
    assert "libx264" in usb_cmd
    assert "-g" in usb_cmd and "10" in usb_cmd
    assert "-rtsp_transport" in usb_cmd


def test_classify_ffmpeg_failure_distinguishes_lan_camera_from_server() -> None:
    src = LocalCameraSource(source_type="rtsp", url="rtsp://admin:pw@192.168.1.20:554/s1")
    kind_lan = classify_ffmpeg_failure(
        ["[rtsp @ 0x1] Connection to tcp://192.168.1.20:554 failed: Connection refused"],
        source=src,
        ingest_base_url="srt://ingest.example.com:8890",
        ever_published_frames=False,
    )
    assert kind_lan == "source"

    kind_ingest = classify_ffmpeg_failure(
        ["Could not write header for output file srt://ingest.example.com:8890: Connection refused"],
        source=src,
        ingest_base_url="srt://ingest.example.com:8890",
        ever_published_frames=True,
    )
    assert kind_ingest == "ingest"


@pytest.mark.asyncio
async def test_stream_manager_reconcile_and_unmapped_isolation() -> None:
    FakePublisher.instances.clear()
    cams = {
        "cam_a1": LocalCameraSource(source_type="rtsp", url="rtsp://192.168.1.20/s1"),
    }
    mgr = StreamManager(cams, publisher_cls=FakePublisher)  # type: ignore[arg-type]

    cfg_v1 = ServerCameraConfig(
        cam_id="cam_a1", stream_path="tenant_a/dev_1/cam_a1", config_version=1, active=True
    )
    cfg_unmapped = ServerCameraConfig(
        cam_id="cam_missing", stream_path="tenant_a/dev_1/cam_missing", config_version=1, active=True
    )
    await mgr.reconcile([cfg_v1, cfg_unmapped], ingest_url="srt://ingest.example.com:8890", device_token="tok")

    assert len(FakePublisher.instances) == 1
    first_pub = FakePublisher.instances[0]
    assert first_pub.started and not first_pub.stopped

    telemetry = mgr.active_streams_telemetry()
    assert telemetry["cam_a1"]["state"] == "publishing"
    assert telemetry["cam_missing"]["state"] == "unmapped"

    # Config version bump reloads cam_a1
    cfg_v2 = cfg_v1.model_copy(update={"config_version": 2})
    await mgr.reconcile([cfg_v2], ingest_url="srt://ingest.example.com:8890", device_token="tok")
    assert first_pub.stopped
    assert len(FakePublisher.instances) == 2

    # Marking inactive stops publisher
    cfg_off = cfg_v2.model_copy(update={"active": False})
    await mgr.reconcile([cfg_off], ingest_url="srt://ingest.example.com:8890", device_token="tok")
    assert FakePublisher.instances[1].stopped


@pytest.mark.asyncio
async def test_supervisor_pair_heartbeat_failover_and_revocation(tmp_path: Path) -> None:
    FakePublisher.instances.clear()
    primary_down = {"flag": False}
    revoked = {"flag": False}
    calls: list[tuple[str, str]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        assert request.headers.get("User-Agent") == "rekha-edge/1.0"
        calls.append((request.url.host, request.url.path))
        if request.url.path == "/api/edge/pair":
            return httpx.Response(
                201,
                json={
                    "device_id": "dev_001",
                    "tenant_id": "tenant_a",
                    "device_token": "rkd_tok_xyz",
                    "heartbeat_interval_sec": 15,
                    "endpoints": _sample_endpoints().model_dump(),
                },
            )
        if request.url.path == "/health":
            if primary_down["flag"]:
                return httpx.Response(503)
            return httpx.Response(200, json={"ok": True})
        if request.url.path == "/api/edge/heartbeat":
            assert request.headers["Authorization"] == "Bearer rkd_tok_xyz"
            if revoked["flag"]:
                return httpx.Response(403, json={"detail": "device revoked"})
            if request.url.host == "api.example.com" and primary_down["flag"]:
                return httpx.Response(502, json={"detail": "bad gateway"})
            return httpx.Response(
                200,
                json={
                    "device_id": "dev_001",
                    "tenant_id": "tenant_a",
                    "heartbeat_interval_sec": 15,
                    "cameras": [
                        {
                            "cam_id": "cam_a1",
                            "stream_path": "tenant_a/dev_001/cam_a1",
                            "fps_target": 5,
                            "mode": "relay",
                            "active": True,
                            "config_version": 1,
                        }
                    ],
                    "endpoints": _sample_endpoints().model_dump(),
                },
            )
        return httpx.Response(404)

    settings = EdgeSettings(
        bootstrap_api_url="https://api.example.com",
        bootstrap_backup_api_url="https://server.tailnet.ts.net",
        pairing_code="PAIR-ME-1234",
        state_file=tmp_path / "state.json",
        local_cameras_file=tmp_path / "local_cameras.yaml",
        failover_failure_threshold=3,
        primary_probe_interval_sec=5,
        primary_recovery_successes=2,
        failover_startup_grace_sec=0.0,
        migrate_stagger_sec=0.0,
        health_port=0,
    )
    local_cams = {"cam_a1": LocalCameraSource(source_type="rtsp", url="rtsp://192.168.1.20/s1")}
    api = EdgeApiClient(transport=httpx.MockTransport(handler))
    mgr = StreamManager(local_cams, migrate_stagger_sec=0.0, publisher_cls=FakePublisher)  # type: ignore[arg-type]
    sup = EdgeSupervisor(
        settings,
        local_cameras=local_cams,
        redactor=RedactingFilter(),
        api_client=api,
        stream_manager=mgr,
    )

    try:
        assert await sup.ensure_paired()
        assert settings.pairing_code is None  # cleared from memory
        assert sup.store.state.device_token == "rkd_tok_xyz"

        # Initial heartbeat starts cam_a1 on primary SRT
        await sup.heartbeat_once()
        assert len(FakePublisher.instances) == 1
        assert FakePublisher.instances[0].ingest_base_url.startswith("srt://")

        # Simulate primary API HTTP 502 while SRT publisher is healthy -> API fails over, SRT stays on primary
        primary_down["flag"] = True
        await sup.heartbeat_once()
        await sup.heartbeat_once()
        await sup.heartbeat_once()
        assert sup.endpoint_manager is not None
        assert sup.endpoint_manager.api_mode == "backup"
        assert sup.endpoint_manager.mode == "primary"
        assert FakePublisher.instances[-1].ingest_base_url.startswith("srt://")

        # Heartbeat on backup API succeeds while primary SRT remains untouched
        await sup.heartbeat_once()
        assert sup.endpoint_manager.api_mode == "backup"
        assert sup.endpoint_manager.mode == "primary"

        # Actual ingest failures switch ingest tunnel to Tailscale backup
        sup._on_ingest_failure("cam_a1", "srt: connection timed out")
        sup._on_ingest_failure("cam_a1", "srt: connection timed out")
        sup._on_ingest_failure("cam_a1", "srt: connection timed out")
        await sup.heartbeat_once()
        assert sup.endpoint_manager.mode == "backup"
        assert FakePublisher.instances[-1].ingest_base_url.startswith("rtsp://100.64.0.10:8554")

        # Revocation drill -> 403 stops all publishers immediately
        revoked["flag"] = True
        await sup.heartbeat_once()
        assert sup.store.state.revoked is True
        assert all(p.stopped for p in FakePublisher.instances)
    finally:
        await sup.shutdown()


@pytest.mark.asyncio
async def test_health_server_refuses_non_loopback() -> None:
    with pytest.raises(ValueError, match="non-loopback"):
        HealthServer(host="0.0.0.0", port=9108, status_provider=lambda: {"status": "ok"})


def test_build_ingest_url_requires_three_segments() -> None:
    with pytest.raises(ValueError, match="strictly 3 segments"):
        build_ingest_url("srt://ingest.example.com:8890", "tenant_a/cam_only", "rkd_tok")
    with pytest.raises(ValueError, match="strictly 3 segments"):
        build_ingest_url("srt://ingest.example.com:8890", "a/b/c/d", "rkd_tok")


@pytest.mark.asyncio
async def test_supervisor_warns_when_heartbeat_returns_no_cameras(
    tmp_path: Path,
    caplog: pytest.LogCaptureFixture,
) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/api/edge/pair":
            return httpx.Response(
                201,
                json={
                    "device_id": "dev_99",
                    "tenant_id": "tenant_a",
                    "device_token": "rkd_tok_99",
                    "heartbeat_interval_sec": 15,
                    "endpoints": _sample_endpoints().model_dump(),
                },
            )
        if request.url.path == "/api/edge/heartbeat":
            return httpx.Response(
                200,
                json={
                    "device_id": "dev_99",
                    "tenant_id": "tenant_a",
                    "heartbeat_interval_sec": 15,
                    "cameras": [],
                    "endpoints": _sample_endpoints().model_dump(),
                },
            )
        return httpx.Response(404)

    settings = EdgeSettings(
        bootstrap_api_url="https://api.example.com",
        pairing_code="PAIR-99",
        state_file=tmp_path / "state.json",
        local_cameras_file=tmp_path / "local_cameras.yaml",
        health_port=0,
    )
    cams = {"cam_a1": LocalCameraSource(source_type="rtsp", url="rtsp://192.168.1.20/s1")}
    sup = EdgeSupervisor(
        settings,
        local_cameras=cams,
        redactor=RedactingFilter(),
        api_client=EdgeApiClient(transport=httpx.MockTransport(handler)),
        stream_manager=StreamManager(cams, publisher_cls=FakePublisher),  # type: ignore[arg-type]
    )
    try:
        assert await sup.ensure_paired()
        with caplog.at_level("WARNING"):
            await sup.heartbeat_once()
        assert "do not auto-register cameras" in caplog.text
        assert "PUT /api/tenants/tenant_a/devices/dev_99/cameras/<cam_id>" in caplog.text
    finally:
        await sup.shutdown()


def test_edge_send_fps_overrides_stream_copy_and_caps_usb(caplog: pytest.LogCaptureFixture) -> None:
    rtsp_src = LocalCameraSource(
        source_type="rtsp",
        url="rtsp://user:pass@192.168.1.20:554/stream1",
        transport="tcp",
        prefer_copy=True,
    )
    ingest_url, fmt = build_ingest_url(
        "srt://ingest.example.com:8890",
        "tenant_a/dev_1/cam_a1",
        "rkd_tok123",
    )

    # Without edge_send_fps, prefer_copy keeps -c:v copy
    cfg_native = ServerCameraConfig(
        cam_id="cam_a1", stream_path="tenant_a/dev_1/cam_a1", fps_target=5, edge_send_fps=None
    )
    cmd_native = build_ffmpeg_command(rtsp_src, cfg_native, ingest_url, fmt)
    assert "-c:v" in cmd_native and cmd_native[cmd_native.index("-c:v") + 1] == "copy"
    assert "-vf" not in cmd_native

    # With edge_send_fps=3, edge transcodes with fps=3 filter so extra frames are not sent
    cfg_capped = ServerCameraConfig(
        cam_id="cam_a1", stream_path="tenant_a/dev_1/cam_a1", fps_target=10, edge_send_fps=3
    )
    cmd_capped = build_ffmpeg_command(
        rtsp_src,
        cfg_capped,
        ingest_url,
        fmt,
        available_encoders=["libx264"],
        hw_encoder="auto",
    )
    assert "copy" not in cmd_capped
    assert "-vf" in cmd_capped and cmd_capped[cmd_capped.index("-vf") + 1] == "fps=3"
    assert "-r" in cmd_capped and cmd_capped[cmd_capped.index("-r") + 1] == "3"
    assert "-g" in cmd_capped and cmd_capped[cmd_capped.index("-g") + 1] == "6"

    # With allow_transcode=False, safely falls back to stream copy and logs warning
    with caplog.at_level("WARNING"):
        cmd_no_tc = build_ffmpeg_command(
            rtsp_src, cfg_capped, ingest_url, fmt, allow_transcode=False
        )
    assert "-c:v" in cmd_no_tc and cmd_no_tc[cmd_no_tc.index("-c:v") + 1] == "copy"
    assert "allow_transcode=False" in caplog.text

    # USB camera input framerate is capped to min(source.fps, edge_send_fps)
    usb_src = LocalCameraSource(source_type="usb", device="/dev/video0", width=640, height=480, fps=15)
    cmd_usb = build_ffmpeg_command(
        usb_src,
        cfg_capped,
        ingest_url,
        fmt,
        available_encoders=["libx264"],
        hw_encoder="auto",
    )
    assert "-framerate" in cmd_usb and cmd_usb[cmd_usb.index("-framerate") + 1] == "3"
    assert "-vf" in cmd_usb and cmd_usb[cmd_usb.index("-vf") + 1] == "fps=3"

    # VAAPI encoder combines fps filter with format/hwupload
    cmd_vaapi = build_ffmpeg_command(
        rtsp_src,
        cfg_capped,
        ingest_url,
        fmt,
        available_encoders=["h264_vaapi"],
        hw_encoder="h264_vaapi",
    )
    assert cmd_vaapi[cmd_vaapi.index("-vf") + 1] == "fps=3,format=nv12,hwupload"


@pytest.mark.asyncio
async def test_stream_manager_reloads_on_edge_send_fps_change_and_reports_telemetry() -> None:
    FakePublisher.instances.clear()
    cams = {"cam_a1": LocalCameraSource(source_type="rtsp", url="rtsp://192.168.1.20/s1")}
    mgr = StreamManager(cams, publisher_cls=FakePublisher)  # type: ignore[arg-type]

    cfg_1 = ServerCameraConfig(
        cam_id="cam_a1",
        stream_path="tenant_a/dev_1/cam_a1",
        config_version=1,
        fps_target=5,
        edge_send_fps=None,
    )
    await mgr.reconcile([cfg_1], ingest_url="srt://ingest.example.com:8890", device_token="tok")
    assert mgr.active_streams_telemetry()["cam_a1"]["send_fps_cap"] is None

    # Updating edge_send_fps triggers reload even without config_version bump
    cfg_2 = cfg_1.model_copy(update={"edge_send_fps": 2})
    await mgr.reconcile([cfg_2], ingest_url="srt://ingest.example.com:8890", device_token="tok")
    assert FakePublisher.instances[0].stopped
    assert len(FakePublisher.instances) == 2
    assert mgr.active_streams_telemetry()["cam_a1"]["send_fps_cap"] == 2


def test_sigterm_classified_as_shutdown_not_ingest() -> None:
    src = LocalCameraSource(source_type="rtsp", url="rtsp://admin:pw@192.168.1.155:554/cam/realmonitor?channel=1&subtype=1")
    kind = classify_ffmpeg_failure(
        ["Exiting normally, received signal 15."],
        source=src,
        ingest_base_url="srt://100.86.230.91:18890",
        ever_published_frames=True,
    )
    assert kind == "shutdown"


@pytest.mark.asyncio
async def test_request_stop_suppresses_failover_and_respawn(tmp_path: Path) -> None:
    FakePublisher.instances.clear()
    cams = {"cam1": LocalCameraSource(source_type="rtsp", url="rtsp://192.168.1.155/s1")}
    mgr = StreamManager(cams, publisher_cls=FakePublisher)  # type: ignore[arg-type]
    settings = EdgeSettings(
        bootstrap_api_url="https://api.example.com",
        bootstrap_backup_api_url="https://server.tailnet.ts.net",
        state_file=tmp_path / "state.json",
        local_cameras_file=tmp_path / "local_cameras.yaml",
        failover_failure_threshold=3,
        health_port=0,
    )
    sup = EdgeSupervisor(settings, local_cameras=cams, redactor=RedactingFilter(), stream_manager=mgr)
    sup._init_endpoint_manager(_sample_endpoints(), initial_mode="primary")
    assert sup.endpoint_manager is not None

    sup.request_stop()
    sup._on_ingest_failure("cam1", "received signal 15")
    sup._on_ingest_failure("cam1", "received signal 15")
    sup._on_ingest_failure("cam1", "received signal 15")
    assert sup.endpoint_manager.mode == "primary"
    assert sup.endpoint_manager.consecutive_failures == 0
    assert sup._pending_migration is None

    # reconcile() must refuse to spawn publishers once shutting down
    cfg = ServerCameraConfig(cam_id="cam1", stream_path="tenant_a/dev_1/cam1", active=True)
    await mgr.reconcile([cfg], ingest_url="srt://ingest.example.com:8890", device_token="tok")
    assert len(FakePublisher.instances) == 0


def test_endpoint_manager_probes_immediately_when_starting_in_backup() -> None:
    now = [1000.0]
    em = EndpointManager(
        _sample_endpoints(),
        failure_threshold=3,
        probe_interval_sec=300,
        recovery_successes=2,
        initial_mode="backup",
        clock=lambda: now[0],
    )
    assert em.mode == "backup"
    assert em.should_probe_primary() is True
    assert em.record_primary_probe(True) is None
    now[0] += 5.0
    assert em.should_probe_primary() is True
    back = em.record_primary_probe(True)
    assert back is not None and back.current == "primary"
    assert em.mode == "primary" and em.api_mode == "primary"


@pytest.mark.asyncio
async def test_nvr_sync_security_diff_verify_and_fallback() -> None:
    from edge.nvr_sync import (
        DahuaNvrClient,
        default_substream_profile,
        extract_rtsp_channel,
        is_local_lan_ip,
        validate_extra_format_keys,
    )

    assert is_local_lan_ip("192.168.1.155") is True
    assert is_local_lan_ip("8.8.8.8") is False
    assert is_local_lan_ip("nvr.example.com") is False

    assert extract_rtsp_channel("rtsp://u:p@192.168.1.155:554/cam/realmonitor?channel=1&subtype=1") == 0
    assert extract_rtsp_channel("rtsp://u:p@192.168.1.155:554/cam/realmonitor?channel=7&subtype=1") == 6
    assert extract_rtsp_channel("rtsp://u:p@192.168.1.155:554/stream") is None

    p5 = default_substream_profile(5)
    assert (p5.fps, p5.bitrate_kbps, p5.gop) == (5, 512, 10)
    p12 = default_substream_profile(12)
    assert (p12.fps, p12.bitrate_kbps, p12.gop) == (12, 768, 24)

    # Reject non-LAN host and MainFormat keys
    with pytest.raises(ValueError, match="non-LAN"):
        DahuaNvrClient("8.8.8.8", "u", "p")
    with pytest.raises(ValueError, match="disallowed"):
        validate_extra_format_keys(0, {"MainFormat[0].Video.FPS": "5"})
    with pytest.raises(ValueError, match="disallowed"):
        validate_extra_format_keys(0, {"Video.resolution": "352x288"})

    state = {
        "table.Encode[0].MainFormat[0].Video.FPS": "25",
        "table.Encode[0].ExtraFormat[0].Video.FPS": "15",
        "table.Encode[0].ExtraFormat[0].Video.BitRate": "1024",
        "table.Encode[0].ExtraFormat[0].Video.GOP": "30",
    }
    write_calls: list[dict[str, str]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        assert request.url.scheme == "https"
        assert request.url.host == "192.168.1.155"
        assert request.headers.get("Connection") == "close"
        action = request.url.params.get("action")
        if action == "getConfig":
            body = "\n".join(f"{k}={v}" for k, v in state.items())
            return httpx.Response(200, text=body)
        if action == "setConfig":
            params = dict(request.url.params)
            params.pop("action", None)
            write_calls.append(params)
            for k, v in params.items():
                assert "ExtraFormat[0]" in k and "MainFormat" not in k
                state[f"table.{k}"] = v
            return httpx.Response(200, text="OK")
        return httpx.Response(404)

    client = DahuaNvrClient("192.168.1.155", "admin", "secret", transport=httpx.MockTransport(handler))
    res = await client.sync_channel("cam1", 0, p5)
    assert res.status == "updated" and res.verified is True
    assert len(write_calls) == 1
    assert state["table.Encode[0].MainFormat[0].Video.FPS"] == "25"
    assert state["table.Encode[0].ExtraFormat[0].Video.FPS"] == "5"
    assert state["table.Encode[0].ExtraFormat[0].Video.BitRate"] == "512"
    assert state["table.Encode[0].ExtraFormat[0].Video.GOP"] == "10"

    # Second sync skips write (already matches)
    res2 = await client.sync_channel("cam1", 0, p5)
    assert res2.status == "unchanged" and res2.verified is True
    assert len(write_calls) == 1

    # Read-only / 403 fallback returns skipped without raising
    ro_client = DahuaNvrClient(
        "192.168.1.155",
        "viewer",
        "secret",
        transport=httpx.MockTransport(lambda req: httpx.Response(403, text="Forbidden")),
    )
    res_ro = await ro_client.sync_channel("cam1", 0, p12)
    assert res_ro.status == "skipped" and res_ro.reason == "HTTP 403"


@pytest.mark.asyncio
async def test_stream_resolution_presets_and_reconcile() -> None:
    rtsp_src = LocalCameraSource(
        source_type="rtsp",
        url="rtsp://user:pass@192.168.1.20:554/stream1",
        transport="tcp",
        prefer_copy=True,
    )
    ingest_url, fmt = build_ingest_url(
        "srt://ingest.example.com:8890",
        "tenant_a/dev_1/cam_a1",
        "rkd_tok123",
    )

    # 1. Native or incoming <= target keeps -c:v copy (no wasted transcoding)
    cfg_720 = ServerCameraConfig(
        cam_id="cam_a1", stream_path="tenant_a/dev_1/cam_a1", fps_target=5, stream_resolution="720p"
    )
    cmd_same = build_ffmpeg_command(rtsp_src, cfg_720, ingest_url, fmt, source_height=720)
    assert "-c:v" in cmd_same and cmd_same[cmd_same.index("-c:v") + 1] == "copy"

    # 2. 1080p incoming with 720p target downscales to 720
    cmd_down_720 = build_ffmpeg_command(rtsp_src, cfg_720, ingest_url, fmt, source_height=1080)
    assert "scale=-2:720" in " ".join(cmd_down_720)
    assert "copy" not in cmd_down_720

    # 3. 1080p incoming with 580p target downscales to 576
    cfg_580 = ServerCameraConfig(
        cam_id="cam_a1", stream_path="tenant_a/dev_1/cam_a1", fps_target=5, stream_resolution="580p"
    )
    cmd_down_580 = build_ffmpeg_command(rtsp_src, cfg_580, ingest_url, fmt, source_height=1080)
    assert "scale=-2:576" in " ".join(cmd_down_580)

    # 4. StreamManager reloads worker when stream_resolution changes
    FakePublisher.instances.clear()
    cams = {"cam_a1": LocalCameraSource(source_type="rtsp", url="rtsp://192.168.1.20/s1")}
    mgr = StreamManager(cams, publisher_cls=FakePublisher)  # type: ignore[arg-type]
    await mgr.reconcile([cfg_720], ingest_url="srt://ingest.example.com:8890", device_token="tok")
    assert len(FakePublisher.instances) == 1
    await mgr.reconcile([cfg_580], ingest_url="srt://ingest.example.com:8890", device_token="tok")
    assert len(FakePublisher.instances) == 2
    assert FakePublisher.instances[0].stopped is True


def test_endpoint_manager_startup_grace_window() -> None:
    now = [100.0]
    em = EndpointManager(
        _sample_endpoints(),
        failure_threshold=3,
        startup_grace_sec=15.0,
        clock=lambda: now[0],
    )
    # Burst failures during startup grace window must not trigger failover
    for _ in range(5):
        assert em.record_failure("startup burst") is None
    assert em.mode == "primary"
    assert em.consecutive_failures == 0

    # Once past startup_grace_sec, normal threshold applies
    now[0] += 16.0
    assert em.record_failure("real failure 1") is None
    assert em.record_failure("real failure 2") is None
    tr = em.record_failure("real failure 3")
    assert tr is not None and tr.current == "backup"


@pytest.mark.asyncio
async def test_nvr_shared_channel_max_fps_arbitration(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    synced_calls: list[tuple[str, int, Optional[int]]] = []

    async def _fake_sync(
        cam_id: str,
        rtsp_url: str,
        target_fps: int,
        *,
        bitrate_kbps: Optional[int] = None,
        port: int = 443,
        timeout_sec: float = 5.0,
    ):
        from edge.nvr_sync import NvrSyncResult

        synced_calls.append((cam_id, target_fps, bitrate_kbps))
        return NvrSyncResult(cam_id, 3, "updated", verified=True)

    monkeypatch.setattr("edge.main.sync_camera_substream_from_rtsp", _fake_sync)

    settings = EdgeSettings(
        bootstrap_api_url="https://api.example.com",
        state_file=tmp_path / "state.json",
        local_cameras_file=tmp_path / "local_cameras.yaml",
        nvr_sync_enabled=True,
        migrate_stagger_sec=0.0,
        health_port=0,
    )
    shared_url = "rtsp://admin:pass@192.168.1.155:554/cam/realmonitor?channel=4&subtype=1"
    local_cams = {
        "gate": LocalCameraSource(source_type="rtsp", url=shared_url),
        "gaate_2": LocalCameraSource(source_type="rtsp", url=shared_url),
    }
    mgr = StreamManager(local_cams, migrate_stagger_sec=0.0, publisher_cls=FakePublisher)  # type: ignore[arg-type]
    sup = EdgeSupervisor(settings, local_cameras=local_cams, redactor=RedactingFilter(), stream_manager=mgr)

    gate_cfg = ServerCameraConfig(cam_id="gate", stream_path="t/d/gate", fps_target=5, active=True)
    gaate2_cfg = ServerCameraConfig(cam_id="gaate_2", stream_path="t/d/gaate_2", fps_target=12, active=True)

    # Both share channel=4 -> syncs ONCE to max(5, 12) = 12 FPS (no overwrite back to 5)
    await sup._sync_nvr_substreams([gaate2_cfg, gate_cfg])
    assert len(synced_calls) == 1
    assert synced_calls[0][1] == 12

    # Second pass with same targets -> cached, no redundant NVR write
    await sup._sync_nvr_substreams([gaate2_cfg, gate_cfg])
    assert len(synced_calls) == 1

    # If gaate_2 is deactivated, NVR steps back down to 5 FPS for gate
    gaate2_off = ServerCameraConfig(cam_id="gaate_2", stream_path="t/d/gaate_2", fps_target=12, active=False)
    await sup._sync_nvr_substreams([gaate2_off, gate_cfg])
    assert len(synced_calls) == 2
    assert synced_calls[1][1] == 5





