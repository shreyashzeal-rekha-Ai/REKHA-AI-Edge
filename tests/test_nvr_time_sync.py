"""Unit tests for NVR clock verification, CGI time sync, and NTP config sync."""

from __future__ import annotations

from datetime import datetime, timedelta
from urllib.parse import parse_qs

import httpx
import pytest

from edge.nvr_sync import (
    DahuaNvrClient,
    parse_dahua_time,
    sync_nvr_time_from_rtsp,
    validate_ntp_keys,
)


def test_parse_dahua_time_formats() -> None:
    assert parse_dahua_time("result=2026-12-31 19:30:05\r\n") == datetime(2026, 12, 31, 19, 30, 5)
    assert parse_dahua_time("2026/12/31 08:05:00") == datetime(2026, 12, 31, 8, 5, 0)
    assert parse_dahua_time("OK") is None


def test_validate_ntp_keys_rejects_disallowed() -> None:
    assert validate_ntp_keys({"Enable": "true", "Address": "192.168.1.50", "Port": "123"}) == {
        "NTP.Enable": "true",
        "NTP.Address": "192.168.1.50",
        "NTP.Port": "123",
    }
    with pytest.raises(ValueError, match="Disallowed|disallowed"):
        validate_ntp_keys({"MainFormat": "bad"})


@pytest.mark.asyncio
async def test_sync_and_verify_time_skips_when_edge_unsynced() -> None:
    async def _unsynced() -> bool:
        return False

    client = DahuaNvrClient("192.168.1.108", "admin", "secret")
    res = await client.sync_and_verify_time(
        require_edge_ntp_sync=True,
        edge_synced_fn=_unsynced,
    )
    assert res.status == "skipped"
    assert res.reason == "edge_clock_unsynced"


@pytest.mark.asyncio
async def test_sync_and_verify_time_within_tolerance_and_configures_ntp() -> None:
    fixed_now = datetime(2026, 12, 31, 19, 0, 0)
    ntp_state = {
        "table.NTP.Enable": "false",
        "table.NTP.Address": "time.windows.com",
        "table.NTP.Port": "123",
        "table.NTP.UpdatePeriod": "60",
    }
    calls: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        qs = parse_qs(request.url.query.decode())
        action = qs.get("action", [""])[0]
        calls.append(f"{request.url.path}:{action}")
        if request.url.path == "/cgi-bin/configManager.cgi":
            if action == "getConfig":
                body = "\n".join(f"{k}={v}" for k, v in ntp_state.items())
                return httpx.Response(200, text=body)
            if action == "setConfig":
                for k, v in qs.items():
                    if k.startswith("NTP."):
                        ntp_state[f"table.{k}"] = v[0]
                return httpx.Response(200, text="OK")
        if request.url.path == "/cgi-bin/global.cgi" and action == "getCurrentTime":
            return httpx.Response(200, text="result=2026-12-31 19:00:02\r\n")
        return httpx.Response(404, text="Not Found")

    async def _synced() -> bool:
        return True

    transport = httpx.MockTransport(handler)
    res = await sync_nvr_time_from_rtsp(
        "rtsp://admin:pass123@192.168.1.108:554/cam/realmonitor?channel=1&subtype=1",
        max_drift_sec=5.0,
        configure_ntp=True,
        ntp_server_ip="192.168.1.50",
        transport=transport,
        now_fn=lambda: fixed_now,
        edge_synced_fn=_synced,
    )
    assert res.status == "ok"
    assert res.verified is True
    assert res.drift_sec == 2.0
    assert res.ntp_configured is True
    assert ntp_state["table.NTP.Enable"] == "true"
    assert ntp_state["table.NTP.Address"] == "192.168.1.50"
    assert "/cgi-bin/global.cgi:setCurrentTime" not in calls


@pytest.mark.asyncio
async def test_sync_and_verify_time_corrects_drift_and_verifies() -> None:
    fixed_now = datetime(2026, 12, 31, 19, 0, 0)
    nvr_clock = fixed_now + timedelta(seconds=45)

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal nvr_clock
        qs = parse_qs(request.url.query.decode())
        action = qs.get("action", [""])[0]
        if request.url.path == "/cgi-bin/global.cgi":
            if action == "getCurrentTime":
                return httpx.Response(200, text=f"result={nvr_clock.strftime('%Y-%m-%d %H:%M:%S')}")
            if action == "setCurrentTime":
                nvr_clock = datetime.strptime(qs["time"][0], "%Y-%m-%d %H:%M:%S")
                return httpx.Response(200, text="OK")
        return httpx.Response(404, text="Not Found")

    async def _synced() -> bool:
        return True

    transport = httpx.MockTransport(handler)
    res = await sync_nvr_time_from_rtsp(
        "rtsp://admin:pass123@192.168.1.108:554/cam/realmonitor?channel=1&subtype=1",
        max_drift_sec=5.0,
        configure_ntp=False,
        transport=transport,
        now_fn=lambda: fixed_now,
        edge_synced_fn=_synced,
    )
    assert res.status == "corrected"
    assert res.verified is True
    assert res.drift_sec == 0.0
    assert res.reason == "ok"


@pytest.mark.asyncio
async def test_sync_nvr_time_skips_non_lan_and_missing_creds() -> None:
    res_public = await sync_nvr_time_from_rtsp("rtsp://admin:pass@8.8.8.8:554/stream")
    assert res_public.status == "skipped"
    assert res_public.reason == "non_lan_host"

    res_nocreds = await sync_nvr_time_from_rtsp("rtsp://192.168.1.108:554/stream")
    assert res_nocreds.status == "skipped"
    assert res_nocreds.reason == "missing_credentials"


@pytest.mark.asyncio
async def test_sync_nvr_time_decodes_percent_encoded_password(monkeypatch: pytest.MonkeyPatch) -> None:
    captured: dict[str, str] = {}

    class _FakeClient:
        def __init__(self, host: str, username: str, password: str, **_: object) -> None:
            captured["host"] = host
            captured["username"] = username
            captured["password"] = password

        async def sync_and_verify_time(self, **_: object) -> object:
            from edge.nvr_sync import NvrTimeSyncResult

            return NvrTimeSyncResult(captured["host"], "ok", drift_sec=0.0, verified=True)

    monkeypatch.setattr("edge.nvr_sync.DahuaNvrClient", _FakeClient)
    res = await sync_nvr_time_from_rtsp(
        "rtsp://admin:Ivs%402026@192.168.1.155:554/cam/realmonitor?channel=2&subtype=1"
    )
    assert res.status == "ok"
    assert captured == {"host": "192.168.1.155", "username": "admin", "password": "Ivs@2026"}
