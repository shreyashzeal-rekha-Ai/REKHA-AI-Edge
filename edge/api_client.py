"""HTTP client for RekhaAIServer /api/edge/pair, /heartbeat, and /health."""

from __future__ import annotations

import logging
from typing import Any, Optional

import httpx
from pydantic import BaseModel, Field

from edge.state import EndpointsConfig, ServerCameraConfig

logger = logging.getLogger(__name__)


class EdgeApiError(Exception):
    """Base error for edge API communication."""


class DeviceRevokedError(EdgeApiError):
    """Raised on HTTP 401/403 (device revoked or tenant suspended)."""

    def __init__(self, status_code: int, detail: str) -> None:
        super().__init__(f"HTTP {status_code}: {detail}")
        self.status_code = status_code
        self.detail = detail


class ServerUnavailableError(EdgeApiError):
    """Raised on timeout, connection failure, or HTTP 5xx."""


class PairResponse(BaseModel):
    device_id: str
    tenant_id: str
    device_token: str
    heartbeat_interval_sec: int = Field(default=15, ge=5, le=300)
    endpoints: EndpointsConfig


class HeartbeatResponse(BaseModel):
    device_id: str
    tenant_id: str
    heartbeat_interval_sec: int = Field(default=15, ge=5, le=300)
    cameras: list[ServerCameraConfig] = Field(default_factory=list)
    endpoints: Optional[EndpointsConfig] = None


def _extract_detail(resp: httpx.Response) -> str:
    try:
        data = resp.json()
        if isinstance(data, dict):
            return str(data.get("detail") or data.get("error") or data)
    except ValueError:
        pass
    return resp.text[:200] or resp.reason_phrase


DEFAULT_USER_AGENT = "rekha-edge/1.0"


class EdgeApiClient:
    """Async HTTP client speaking exact RekhaAIServer edge contracts."""

    def __init__(
        self,
        *,
        timeout_sec: float = 10.0,
        transport: Optional[httpx.AsyncBaseTransport] = None,
        user_agent: str = DEFAULT_USER_AGENT,
    ) -> None:
        self._timeout_sec = timeout_sec
        self._client = httpx.AsyncClient(
            timeout=httpx.Timeout(timeout_sec),
            transport=transport,
            follow_redirects=False,
            verify=True,
            headers={"User-Agent": user_agent},
        )

    async def aclose(self) -> None:
        await self._client.aclose()

    async def pair(self, base_url: str, payload: dict[str, Any]) -> PairResponse:
        url = f"{base_url.rstrip('/')}/api/edge/pair"
        try:
            resp = await self._client.post(url, json=payload)
        except (httpx.TimeoutException, httpx.NetworkError, httpx.ProtocolError) as exc:
            raise ServerUnavailableError(f"Pairing request failed for {base_url}: {exc}") from exc

        if resp.status_code in (200, 201):
            return PairResponse.model_validate(resp.json())
        if resp.status_code >= 500:
            raise ServerUnavailableError(
                f"Pairing server error HTTP {resp.status_code}: {_extract_detail(resp)}"
            )
        raise EdgeApiError(
            f"Pairing rejected HTTP {resp.status_code}: {_extract_detail(resp)}"
        )

    async def heartbeat(
        self,
        base_url: str,
        device_token: str,
        payload: dict[str, Any],
    ) -> HeartbeatResponse:
        url = f"{base_url.rstrip('/')}/api/edge/heartbeat"
        headers = {"Authorization": f"Bearer {device_token}"}
        try:
            resp = await self._client.post(url, json=payload, headers=headers)
        except (httpx.TimeoutException, httpx.NetworkError, httpx.ProtocolError) as exc:
            raise ServerUnavailableError(f"Heartbeat failed for {base_url}: {exc}") from exc

        if resp.status_code == 200:
            return HeartbeatResponse.model_validate(resp.json())
        if resp.status_code in (401, 403):
            raise DeviceRevokedError(resp.status_code, _extract_detail(resp))
        if resp.status_code >= 500:
            raise ServerUnavailableError(
                f"Heartbeat server error HTTP {resp.status_code}: {_extract_detail(resp)}"
            )
        raise EdgeApiError(
            f"Heartbeat error HTTP {resp.status_code}: {_extract_detail(resp)}"
        )

    async def probe_health(self, base_url: str, timeout_sec: float = 5.0) -> bool:
        url = f"{base_url.rstrip('/')}/health"
        try:
            resp = await self._client.get(url, timeout=timeout_sec)
            return resp.status_code == 200
        except (httpx.TimeoutException, httpx.NetworkError, httpx.ProtocolError):
            return False
