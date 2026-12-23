"""Localhost-only HTTP /healthz endpoint for systemd/Docker/watchdog checks."""

from __future__ import annotations

import asyncio
import json
import logging
from typing import Any, Callable, Optional

logger = logging.getLogger(__name__)

_LOOPBACK_HOSTS = {"127.0.0.1", "localhost", "::1"}


class HealthServer:
    """Minimal zero-dependency asyncio HTTP server bound strictly to loopback."""

    def __init__(
        self,
        *,
        host: str = "127.0.0.1",
        port: int = 9108,
        status_provider: Callable[[], dict[str, Any]],
    ) -> None:
        if host not in _LOOPBACK_HOSTS:
            raise ValueError(
                f"Refusing to bind health server to non-loopback host {host!r}; "
                "edge devices never accept inbound connections from the network."
            )
        self.host = host
        self.port = port
        self._status_provider = status_provider
        self._server: Optional[asyncio.AbstractServer] = None

    async def start(self) -> None:
        if self.port <= 0:
            return
        self._server = await asyncio.start_server(
            self._handle_client,
            host=self.host,
            port=self.port,
        )
        logger.info("Local health endpoint listening on http://%s:%d/healthz", self.host, self.port)

    async def stop(self) -> None:
        if self._server is None:
            return
        self._server.close()
        try:
            await self._server.wait_closed()
        except Exception:
            pass
        self._server = None

    async def _handle_client(
        self,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
    ) -> None:
        try:
            request_line = await asyncio.wait_for(reader.readline(), timeout=2.0)
            parts = request_line.decode("ascii", errors="ignore").strip().split()
            path = parts[1] if len(parts) >= 2 else "/"

            if path.split("?", 1)[0] == "/healthz":
                payload = self._status_provider()
                body = json.dumps(payload).encode("utf-8")
                code = 200 if payload.get("status") in {"ok", "degraded"} else 503
                reason = "OK" if code == 200 else "Service Unavailable"
                ctype = "application/json"
            else:
                body = b'{"error":"not_found"}'
                code = 404
                reason = "Not Found"
                ctype = "application/json"

            response = (
                f"HTTP/1.1 {code} {reason}\r\n"
                f"Content-Type: {ctype}\r\n"
                f"Content-Length: {len(body)}\r\n"
                "Connection: close\r\n"
                "\r\n"
            ).encode("ascii") + body
            writer.write(response)
            await writer.drain()
        except Exception:
            pass
        finally:
            writer.close()
            try:
                await writer.wait_closed()
            except Exception:
                pass
