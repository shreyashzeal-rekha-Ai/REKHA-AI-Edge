"""Optional CP Plus / Dahua NVR Sub-Stream (ExtraFormat[0]) HTTP CGI auto-sync.

Security & safety invariants:
  - HTTPS (:443 by default) with TLS verification disabled STRICTLY for private/LAN IPv4/IPv6 NVR hosts.
  - HTTP Digest auth with ``Connection: close`` and strict request timeouts.
  - Credentials come solely from existing protected local camera config (never hardcoded or logged).
  - Strict write allowlist: ONLY ``Encode[ch].ExtraFormat[0].Video.{FPS,BitRate,GOP,BitRateControl}``.
    ``MainFormat`` writes are hard-rejected before any network call.
  - Diff check before write + read-after-write verification to avoid unnecessary NVR flash writes.
  - Graceful no-op fallback on read-only users, non-Dahua brands, timeouts, or network errors.
"""

from __future__ import annotations

import asyncio
import ipaddress
import logging
import socket
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Awaitable, Callable, Literal, Optional
from urllib.parse import parse_qs, unquote, urlparse

import httpx

logger = logging.getLogger(__name__)

# Hard allowlist: NEVER permit MainFormat or arbitrary CGI keys.
ALLOWED_EXTRA_KEYS = frozenset(
    {
        "Video.FPS",
        "Video.BitRate",
        "Video.GOP",
        "Video.BitRateControl",
    }
)
ALLOWED_NTP_KEYS = frozenset({"Enable", "Address", "Port", "UpdatePeriod"})

SyncStatus = Literal["unchanged", "updated", "skipped", "error"]
TimeSyncStatus = Literal["ok", "corrected", "skipped", "error"]


@dataclass(frozen=True)
class SubStreamProfile:
    """Desired NVR ExtraFormat[0] encoding target for a single channel."""

    fps: int
    bitrate_kbps: int
    gop: int
    bitrate_control: Optional[Literal["CBR", "VBR"]] = None

    def __post_init__(self) -> None:
        if not (1 <= self.fps <= 30):
            raise ValueError(f"FPS must be 1..30, got {self.fps}")
        if not (64 <= self.bitrate_kbps <= 8192):
            raise ValueError(f"BitRate must be 64..8192 Kbps, got {self.bitrate_kbps}")
        if not (1 <= self.gop <= 120):
            raise ValueError(f"GOP must be 1..120, got {self.gop}")
        if self.bitrate_control is not None and self.bitrate_control not in ("CBR", "VBR"):
            raise ValueError(f"Unsupported BitRateControl: {self.bitrate_control!r}")

    def as_extra_params(self) -> dict[str, str]:
        params = {
            "Video.FPS": str(self.fps),
            "Video.BitRate": str(self.bitrate_kbps),
            "Video.GOP": str(self.gop),
        }
        if self.bitrate_control is not None:
            params["Video.BitRateControl"] = self.bitrate_control
        return params


@dataclass
class NvrSyncResult:
    """Structured outcome returned by sync_channel without crashing the supervisor."""

    cam_id: str
    channel_index: Optional[int]
    status: SyncStatus
    verified: bool = False
    changed: dict[str, tuple[Optional[str], str]] = field(default_factory=dict)
    reason: str = ""


@dataclass
class NvrTimeSyncResult:
    """Structured outcome for NVR clock verification, CGI time sync, and NTP setup."""

    host: str
    status: TimeSyncStatus
    drift_sec: Optional[float] = None
    verified: bool = False
    ntp_configured: Optional[bool] = None
    reason: str = ""


def is_local_lan_ip(host: str) -> bool:
    """Return True strictly for RFC1918/private/link-local IP addresses (not public IPs or hostnames)."""
    try:
        addr = ipaddress.ip_address(host.strip())
    except ValueError:
        return False
    return bool(addr.is_private or addr.is_link_local) and not addr.is_unspecified and not addr.is_multicast


def extract_rtsp_channel(rtsp_url: str) -> Optional[int]:
    """Extract 1-based Dahua/CP Plus RTSP ``channel=`` query parameter and convert to 0-based index."""
    parsed = urlparse(rtsp_url)
    qs = parse_qs(parsed.query)
    raw = qs.get("channel")
    if not raw:
        return None
    try:
        ch_1based = int(raw[0])
    except (TypeError, ValueError):
        return None
    if ch_1based < 1:
        return None
    return ch_1based - 1


def default_substream_profile(
    target_fps: int,
    *,
    bitrate_kbps: Optional[int] = None,
    gop_multiplier: int = 2,
) -> SubStreamProfile:
    """Map target FPS to a sensible Sub-Stream (D1/CIF) BitRate and ~2s GOP."""
    fps = max(1, min(30, int(target_fps)))
    if bitrate_kbps is None:
        if fps <= 5:
            bitrate_kbps = 512
        elif fps <= 8:
            bitrate_kbps = 576
        elif fps <= 10:
            bitrate_kbps = 640
        elif fps <= 12:
            bitrate_kbps = 768
        else:
            bitrate_kbps = 1024
    gop = max(1, min(120, fps * max(1, gop_multiplier)))
    return SubStreamProfile(fps=fps, bitrate_kbps=bitrate_kbps, gop=gop)


def parse_dahua_config(body: str) -> dict[str, str]:
    """Parse Dahua/CP Plus ``table.Encode[0].ExtraFormat[0].Video.FPS=12`` text responses."""
    out: dict[str, str] = {}
    for line in body.splitlines():
        line = line.strip()
        if not line or "=" not in line:
            continue
        k, v = line.split("=", 1)
        out[k.strip()] = v.strip()
    return out


def validate_extra_format_keys(channel_index: int, updates: dict[str, str]) -> dict[str, str]:
    """Validate strictly that every write key targets ``Encode[ch].ExtraFormat[0]`` allowlist."""
    if channel_index < 0:
        raise ValueError(f"channel_index must be >= 0, got {channel_index}")
    validated: dict[str, str] = {}
    for key, val in updates.items():
        if "MainFormat" in key or key not in ALLOWED_EXTRA_KEYS:
            raise ValueError(f"Rejected disallowed NVR CGI key: {key!r}")
        validated[f"Encode[{channel_index}].ExtraFormat[0].{key}"] = str(val)
    return validated


def validate_ntp_keys(updates: dict[str, str]) -> dict[str, str]:
    """Validate strictly that every NTP write key is in ALLOWED_NTP_KEYS."""
    validated: dict[str, str] = {}
    for key, val in updates.items():
        if key not in ALLOWED_NTP_KEYS:
            raise ValueError(f"Rejected disallowed NVR NTP CGI key: {key!r}")
        validated[f"NTP.{key}"] = str(val)
    return validated


def parse_dahua_time(body: str) -> Optional[datetime]:
    """Parse Dahua/CP Plus ``result=YYYY-MM-DD HH:MM:SS`` or bare timestamp text."""
    for raw_line in body.splitlines():
        line = raw_line.strip()
        if not line:
            continue
        if "=" in line:
            key, val = line.split("=", 1)
            if key.strip().lower() not in ("result", "time"):
                continue
            candidate = val.strip()
        else:
            candidate = line
        for fmt in ("%Y-%m-%d %H:%M:%S", "%Y/%m/%d %H:%M:%S"):
            try:
                return datetime.strptime(candidate, fmt)
            except ValueError:
                continue
    return None


def detect_local_ip_for_host(target_host: str, port: int = 123) -> Optional[str]:
    """Determine the local LAN IPv4 address used to reach ``target_host`` without sending packets."""
    try:
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
            sock.connect((target_host, port))
            local_ip = sock.getsockname()[0]
        if is_local_lan_ip(local_ip):
            return local_ip
    except OSError:
        return None
    return None


async def is_edge_clock_synchronized() -> bool:
    """Return True if the host OS reports its clock is NTP-synchronized."""
    for cmd, expected in (
        (("timedatectl", "show", "-p", "NTPSynchronized", "--value"), "yes"),
        (("chronyc", "tracking"), "leap status     : normal"),
    ):
        try:
            proc = await asyncio.create_subprocess_exec(
                *cmd,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.DEVNULL,
            )
            stdout, _ = await asyncio.wait_for(proc.communicate(), timeout=2.0)
        except (FileNotFoundError, asyncio.TimeoutError, OSError):
            continue
        if proc.returncode == 0:
            text = stdout.decode("utf-8", errors="ignore").strip().lower()
            if expected in text:
                return True
            if cmd[0] == "timedatectl":
                return text == "yes"
    return False


class DahuaNvrClient:
    """Minimal HTTPS Digest-auth client for CP Plus / Dahua NVR ExtraFormat[0] tuning."""

    def __init__(
        self,
        host: str,
        username: str,
        password: str,
        *,
        port: int = 443,
        timeout_sec: float = 5.0,
        transport: Optional[httpx.AsyncBaseTransport] = None,
    ) -> None:
        if not is_local_lan_ip(host):
            raise ValueError(
                f"Refusing insecure TLS (verify=False) for non-LAN NVR host: {host!r}"
            )
        if not username or not password:
            raise ValueError("NVR CGI credentials are required")
        self.host = host.strip()
        self.port = port
        self._base_url = f"https://{self.host}:{self.port}"
        self._timeout_sec = timeout_sec
        self._auth = httpx.DigestAuth(username, password)
        self._transport = transport

    def _make_client(self) -> httpx.AsyncClient:
        # CP Plus NVRs reply with Connection: close and self-signed certs on :443.
        return httpx.AsyncClient(
            base_url=self._base_url,
            auth=self._auth,
            verify=False,
            timeout=httpx.Timeout(self._timeout_sec),
            headers={"Connection": "close"},
            follow_redirects=False,
            transport=self._transport,
        )

    async def get_encode_config(self, channel_index: int) -> dict[str, str]:
        if channel_index < 0:
            raise ValueError(f"channel_index must be >= 0, got {channel_index}")
        async with self._make_client() as client:
            resp = await client.get(
                "/cgi-bin/configManager.cgi",
                params={"action": "getConfig", "name": f"Encode[{channel_index}]"},
            )
            resp.raise_for_status()
            return parse_dahua_config(resp.text)

    async def set_extra_format(self, channel_index: int, updates: dict[str, str]) -> str:
        """Apply ONLY allowlisted ``ExtraFormat[0]`` keys. MainFormat writes are hard-rejected."""
        params: dict[str, str] = {"action": "setConfig"}
        params.update(validate_extra_format_keys(channel_index, updates))
        async with self._make_client() as client:
            resp = await client.get("/cgi-bin/configManager.cgi", params=params)
            resp.raise_for_status()
            return resp.text.strip()

    async def sync_channel(
        self,
        cam_id: str,
        channel_index: int,
        profile: SubStreamProfile,
    ) -> NvrSyncResult:
        """Diff current ExtraFormat[0] against target, write only changes, and verify via read-back."""
        try:
            current_all = await self.get_encode_config(channel_index)
        except httpx.HTTPStatusError as exc:
            code = exc.response.status_code
            logger.warning(
                "[%s] NVR CGI getConfig failed for %s ch=%d (HTTP %d); skipping auto-sync",
                cam_id,
                self.host,
                channel_index,
                code,
            )
            return NvrSyncResult(cam_id, channel_index, "skipped", reason=f"HTTP {code}")
        except (httpx.HTTPError, OSError) as exc:
            logger.warning(
                "[%s] NVR CGI unreachable on %s ch=%d (%s); continuing without sync",
                cam_id,
                self.host,
                channel_index,
                type(exc).__name__,
            )
            return NvrSyncResult(cam_id, channel_index, "error", reason=type(exc).__name__)

        prefix = f"table.Encode[{channel_index}].ExtraFormat[0]."
        alt_prefix = f"Encode[{channel_index}].ExtraFormat[0]."
        # Ensure response looks like a Dahua/CP Plus Encode table
        if not any(k.startswith(prefix) or k.startswith(alt_prefix) for k in current_all):
            logger.warning(
                "[%s] NVR %s did not return Dahua ExtraFormat[0] table; skipping auto-sync",
                cam_id,
                self.host,
            )
            return NvrSyncResult(cam_id, channel_index, "skipped", reason="non_dahua_response")

        desired = profile.as_extra_params()
        diff_updates: dict[str, str] = {}
        changed_map: dict[str, tuple[Optional[str], str]] = {}
        for key, want_val in desired.items():
            cur_val = current_all.get(f"{prefix}{key}", current_all.get(f"{alt_prefix}{key}"))
            if cur_val != want_val:
                diff_updates[key] = want_val
                changed_map[key] = (cur_val, want_val)

        if not diff_updates:
            return NvrSyncResult(
                cam_id,
                channel_index,
                "unchanged",
                verified=True,
                reason="already_matches",
            )

        try:
            reply = await self.set_extra_format(channel_index, diff_updates)
        except httpx.HTTPStatusError as exc:
            code = exc.response.status_code
            logger.warning(
                "[%s] NVR CGI setConfig denied/failed on %s ch=%d (HTTP %d); continuing without sync",
                cam_id,
                self.host,
                channel_index,
                code,
            )
            return NvrSyncResult(
                cam_id,
                channel_index,
                "skipped" if code in (401, 403, 404) else "error",
                changed=changed_map,
                reason=f"setConfig HTTP {code}",
            )
        except (httpx.HTTPError, OSError) as exc:
            logger.warning(
                "[%s] NVR CGI setConfig failed on %s ch=%d (%s); continuing without sync",
                cam_id,
                self.host,
                channel_index,
                type(exc).__name__,
            )
            return NvrSyncResult(
                cam_id,
                channel_index,
                "error",
                changed=changed_map,
                reason=f"setConfig {type(exc).__name__}",
            )

        if reply.upper() != "OK":
            logger.warning(
                "[%s] NVR CGI setConfig returned unexpected reply %r on %s ch=%d",
                cam_id,
                reply[:60],
                self.host,
                channel_index,
            )
            return NvrSyncResult(
                cam_id,
                channel_index,
                "error",
                verified=False,
                changed=changed_map,
                reason=f"unexpected_reply:{reply[:40]}",
            )

        # Read-after-write verification (MainFormat untouched)
        try:
            after_all = await self.get_encode_config(channel_index)
        except (httpx.HTTPError, OSError) as exc:
            logger.warning(
                "[%s] NVR CGI read-after-write failed on %s ch=%d (%s)",
                cam_id,
                self.host,
                channel_index,
                type(exc).__name__,
            )
            return NvrSyncResult(
                cam_id,
                channel_index,
                "updated",
                verified=False,
                changed=changed_map,
                reason=f"verify_failed:{type(exc).__name__}",
            )

        mismatches = [
            k
            for k, want_val in diff_updates.items()
            if after_all.get(f"{prefix}{k}", after_all.get(f"{alt_prefix}{k}")) != want_val
        ]
        verified = not mismatches
        if verified:
            logger.info(
                "[%s] NVR %s Encode[%d].ExtraFormat[0] synced & verified: %s",
                cam_id,
                self.host,
                channel_index,
                {k: v[1] for k, v in changed_map.items()},
            )
        else:
            logger.warning(
                "[%s] NVR %s Encode[%d].ExtraFormat[0] verification mismatch for %s",
                cam_id,
                self.host,
                channel_index,
                mismatches,
            )
        return NvrSyncResult(
            cam_id,
            channel_index,
            "updated",
            verified=verified,
            changed=changed_map,
            reason="ok" if verified else f"mismatch:{','.join(mismatches)}",
        )

    async def get_current_time(self) -> datetime:
        """Read current NVR system time via ``/cgi-bin/global.cgi?action=getCurrentTime``."""
        async with self._make_client() as client:
            resp = await client.get(
                "/cgi-bin/global.cgi",
                params={"action": "getCurrentTime"},
            )
            resp.raise_for_status()
            parsed = parse_dahua_time(resp.text)
            if parsed is None:
                raise ValueError(f"Unrecognized NVR getCurrentTime response: {resp.text.strip()[:80]!r}")
            return parsed

    async def set_current_time(self, target_time: datetime) -> str:
        """Set NVR system time via ``/cgi-bin/global.cgi?action=setCurrentTime``."""
        async with self._make_client() as client:
            resp = await client.get(
                "/cgi-bin/global.cgi",
                params={
                    "action": "setCurrentTime",
                    "time": target_time.strftime("%Y-%m-%d %H:%M:%S"),
                },
            )
            resp.raise_for_status()
            return resp.text.strip()

    async def get_ntp_config(self) -> dict[str, str]:
        """Read NVR NTP configuration via ``/cgi-bin/configManager.cgi?action=getConfig&name=NTP``."""
        async with self._make_client() as client:
            resp = await client.get(
                "/cgi-bin/configManager.cgi",
                params={"action": "getConfig", "name": "NTP"},
            )
            resp.raise_for_status()
            return parse_dahua_config(resp.text)

    async def set_ntp_config(self, updates: dict[str, str]) -> str:
        """Apply allowlisted ``NTP.*`` settings via ``setConfig``."""
        params: dict[str, str] = {"action": "setConfig"}
        params.update(validate_ntp_keys(updates))
        async with self._make_client() as client:
            resp = await client.get("/cgi-bin/configManager.cgi", params=params)
            resp.raise_for_status()
            return resp.text.strip()

    async def ensure_ntp_server(
        self,
        ntp_server_ip: str,
        *,
        ntp_port: int = 123,
        update_period_min: int = 10,
    ) -> bool:
        """Ensure NVR NTP client is enabled and pointed at ``ntp_server_ip`` (diff-before-write + verify)."""
        if not is_local_lan_ip(ntp_server_ip):
            raise ValueError(f"NTP server IP must be a private/LAN IP, got {ntp_server_ip!r}")
        current = await self.get_ntp_config()
        if not any(k.startswith("table.NTP.") or k.startswith("NTP.") for k in current):
            return False

        def _get(key: str) -> Optional[str]:
            return current.get(f"table.NTP.{key}", current.get(f"NTP.{key}"))

        desired = {
            "Enable": "true",
            "Address": ntp_server_ip.strip(),
            "Port": str(ntp_port),
        }
        if _get("UpdatePeriod") is not None:
            desired["UpdatePeriod"] = str(update_period_min)

        diff: dict[str, str] = {}
        for key, want in desired.items():
            cur = _get(key)
            if cur is None or cur.lower() != want.lower():
                diff[key] = want

        if not diff:
            return True

        reply = await self.set_ntp_config(diff)
        if reply.upper() != "OK":
            logger.warning("NVR %s NTP setConfig returned unexpected reply %r", self.host, reply[:60])
            return False

        after = await self.get_ntp_config()
        verified = all(
            (after.get(f"table.NTP.{k}", after.get(f"NTP.{k}")) or "").lower() == v.lower()
            for k, v in desired.items()
        )
        if verified:
            logger.info("NVR %s NTP configured & verified -> %s:%d", self.host, ntp_server_ip, ntp_port)
        else:
            logger.warning("NVR %s NTP verification mismatch after setConfig", self.host)
        return verified

    async def sync_and_verify_time(
        self,
        *,
        max_drift_sec: float = 5.0,
        configure_ntp: bool = True,
        ntp_server_ip: Optional[str] = None,
        require_edge_ntp_sync: bool = True,
        now_fn: Callable[[], datetime] = datetime.now,
        edge_synced_fn: Callable[[], Awaitable[bool]] = is_edge_clock_synchronized,
    ) -> NvrTimeSyncResult:
        """Verify NVR clock against Edge local time; optionally configure NVR NTP and correct drift > max_drift_sec."""
        if require_edge_ntp_sync and not await edge_synced_fn():
            logger.warning("Edge OS clock is not NTP-synchronized; skipping NVR %s time sync", self.host)
            return NvrTimeSyncResult(self.host, "skipped", reason="edge_clock_unsynced")

        ntp_configured: Optional[bool] = None
        if configure_ntp:
            target_ntp_ip = ntp_server_ip or detect_local_ip_for_host(self.host)
            if target_ntp_ip:
                try:
                    ntp_configured = await self.ensure_ntp_server(target_ntp_ip)
                except (httpx.HTTPError, OSError, ValueError) as exc:
                    logger.warning("NVR %s NTP config check failed (%s); continuing with CGI time check", self.host, exc)
                    ntp_configured = False

        try:
            nvr_dt = await self.get_current_time()
        except httpx.HTTPStatusError as exc:
            code = exc.response.status_code
            logger.warning("NVR %s getCurrentTime failed (HTTP %d); skipping", self.host, code)
            return NvrTimeSyncResult(self.host, "skipped", ntp_configured=ntp_configured, reason=f"HTTP {code}")
        except (httpx.HTTPError, OSError, ValueError) as exc:
            logger.warning("NVR %s getCurrentTime failed (%s)", self.host, exc)
            return NvrTimeSyncResult(self.host, "error", ntp_configured=ntp_configured, reason=type(exc).__name__)

        edge_dt = now_fn().replace(tzinfo=None)
        drift_sec = abs((nvr_dt - edge_dt).total_seconds())
        if drift_sec <= max_drift_sec:
            logger.debug("NVR %s clock verified OK (drift=%.2fs)", self.host, drift_sec)
            return NvrTimeSyncResult(
                self.host,
                "ok",
                drift_sec=round(drift_sec, 2),
                verified=True,
                ntp_configured=ntp_configured,
                reason="within_tolerance",
            )

        logger.warning(
            "NVR %s clock drift %.2fs exceeds %.2fs (nvr=%s, edge=%s); updating via CGI",
            self.host,
            drift_sec,
            max_drift_sec,
            nvr_dt.isoformat(sep=" "),
            edge_dt.isoformat(sep=" "),
        )
        try:
            reply = await self.set_current_time(now_fn().replace(tzinfo=None))
        except httpx.HTTPStatusError as exc:
            code = exc.response.status_code
            return NvrTimeSyncResult(
                self.host,
                "skipped" if code in (401, 403, 404) else "error",
                drift_sec=round(drift_sec, 2),
                ntp_configured=ntp_configured,
                reason=f"setCurrentTime HTTP {code}",
            )
        except (httpx.HTTPError, OSError) as exc:
            return NvrTimeSyncResult(
                self.host,
                "error",
                drift_sec=round(drift_sec, 2),
                ntp_configured=ntp_configured,
                reason=f"setCurrentTime {type(exc).__name__}",
            )

        if reply.upper() != "OK":
            return NvrTimeSyncResult(
                self.host,
                "error",
                drift_sec=round(drift_sec, 2),
                ntp_configured=ntp_configured,
                reason=f"unexpected_reply:{reply[:40]}",
            )

        # Read-after-write verification
        try:
            after_dt = await self.get_current_time()
        except (httpx.HTTPError, OSError, ValueError) as exc:
            return NvrTimeSyncResult(
                self.host,
                "corrected",
                drift_sec=round(drift_sec, 2),
                verified=False,
                ntp_configured=ntp_configured,
                reason=f"verify_failed:{type(exc).__name__}",
            )

        after_drift = abs((after_dt - now_fn().replace(tzinfo=None)).total_seconds())
        verified = after_drift <= max_drift_sec
        if verified:
            logger.info(
                "NVR %s clock corrected & verified (before=%.2fs, after=%.2fs)",
                self.host,
                drift_sec,
                after_drift,
            )
        else:
            logger.warning(
                "NVR %s clock verification mismatch after setCurrentTime (drift=%.2fs)",
                self.host,
                after_drift,
            )
        return NvrTimeSyncResult(
            self.host,
            "corrected",
            drift_sec=round(after_drift, 2),
            verified=verified,
            ntp_configured=ntp_configured,
            reason="ok" if verified else f"drift_after_set:{after_drift:.2f}s",
        )


async def sync_camera_substream_from_rtsp(
    cam_id: str,
    rtsp_url: str,
    target_fps: int,
    *,
    bitrate_kbps: Optional[int] = None,
    port: int = 443,
    timeout_sec: float = 5.0,
    transport: Optional[httpx.AsyncBaseTransport] = None,
) -> NvrSyncResult:
    """Convenience helper extracting LAN host, Digest creds, and 1-based channel from an RTSP URL.

    Gracefully returns ``status='skipped'`` when URL lacks credentials, is non-LAN, or has no ``channel=``.
    """
    parsed = urlparse(rtsp_url)
    host = parsed.hostname or ""
    if not is_local_lan_ip(host):
        return NvrSyncResult(cam_id, None, "skipped", reason="non_lan_host")
    if not parsed.username or not parsed.password:
        return NvrSyncResult(cam_id, None, "skipped", reason="missing_credentials")
    channel_index = extract_rtsp_channel(rtsp_url)
    if channel_index is None:
        return NvrSyncResult(cam_id, None, "skipped", reason="missing_channel_param")

    client = DahuaNvrClient(
        host=host,
        username=unquote(parsed.username),
        password=unquote(parsed.password),
        port=port,
        timeout_sec=timeout_sec,
        transport=transport,
    )
    profile = default_substream_profile(target_fps, bitrate_kbps=bitrate_kbps)
    return await client.sync_channel(cam_id, channel_index, profile)


async def sync_nvr_time_from_rtsp(
    rtsp_url: str,
    *,
    port: int = 443,
    timeout_sec: float = 5.0,
    max_drift_sec: float = 5.0,
    configure_ntp: bool = True,
    ntp_server_ip: Optional[str] = None,
    require_edge_ntp_sync: bool = True,
    transport: Optional[httpx.AsyncBaseTransport] = None,
    now_fn: Callable[[], datetime] = datetime.now,
    edge_synced_fn: Callable[[], Awaitable[bool]] = is_edge_clock_synchronized,
) -> NvrTimeSyncResult:
    """Extract LAN host & Digest credentials from an RTSP URL, then verify/sync NVR clock & NTP."""
    parsed = urlparse(rtsp_url)
    host = parsed.hostname or ""
    if not is_local_lan_ip(host):
        return NvrTimeSyncResult(host, "skipped", reason="non_lan_host")
    if not parsed.username or not parsed.password:
        return NvrTimeSyncResult(host, "skipped", reason="missing_credentials")

    client = DahuaNvrClient(
        host=host,
        username=unquote(parsed.username),
        password=unquote(parsed.password),
        port=port,
        timeout_sec=timeout_sec,
        transport=transport,
    )
    return await client.sync_and_verify_time(
        max_drift_sec=max_drift_sec,
        configure_ntp=configure_ntp,
        ntp_server_ip=ntp_server_ip,
        require_edge_ntp_sync=require_edge_ntp_sync,
        now_fn=now_fn,
        edge_synced_fn=edge_synced_fn,
    )
