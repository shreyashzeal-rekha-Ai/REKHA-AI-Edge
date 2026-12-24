"""Dual-path Primary <-> Tailscale backup failover state machine."""

from __future__ import annotations

import logging
import time
from dataclasses import dataclass
from typing import Callable, Literal, Optional

from edge.state import EndpointEntry, EndpointsConfig

logger = logging.getLogger(__name__)

EndpointMode = Literal["primary", "backup"]


@dataclass
class FailoverTransition:
    previous: EndpointMode
    current: EndpointMode
    reason: str
    endpoint: EndpointEntry


class EndpointManager:
    """Tracks control-plane / ingest path failures and manages auto-failback.

    Single LAN camera outages must NOT be reported to this class.
    """

    def __init__(
        self,
        endpoints: EndpointsConfig,
        *,
        failure_threshold: int = 3,
        probe_interval_sec: int = 300,
        recovery_successes: int = 2,
        initial_mode: EndpointMode = "primary",
        preferred_primary_protocol: Literal["srt", "rtsps"] = "srt",
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._endpoints = endpoints
        self.failure_threshold = max(1, failure_threshold)
        self.probe_interval_sec = max(1, probe_interval_sec)
        self.recovery_successes = max(1, recovery_successes)
        self.preferred_primary_protocol = preferred_primary_protocol
        self._clock = clock

        self._mode: EndpointMode = (
            initial_mode if (initial_mode == "primary" or endpoints.backup) else "primary"
        )
        self._consecutive_primary_failures = 0
        self._consecutive_primary_probe_ok = 0
        self._last_probe_at = self._clock() if self._mode == "backup" else 0.0

    @property
    def mode(self) -> EndpointMode:
        return self._mode

    @property
    def endpoints(self) -> EndpointsConfig:
        return self._endpoints

    @property
    def has_backup(self) -> bool:
        return self._endpoints.backup is not None

    @property
    def active_entry(self) -> EndpointEntry:
        if self._mode == "backup" and self._endpoints.backup is not None:
            return self._endpoints.backup
        return self._endpoints.primary

    @property
    def active_api_url(self) -> str:
        return self.active_entry.api_url.rstrip("/")

    @property
    def primary_api_url(self) -> str:
        return self._endpoints.primary.api_url.rstrip("/")

    @property
    def active_ingest_url(self) -> Optional[str]:
        entry = self.active_entry
        if self._mode == "primary":
            if self.preferred_primary_protocol == "rtsps" and entry.rtsps_url:
                return entry.rtsps_url
            return entry.ingest_url or entry.rtsps_url
        return entry.ingest_url or entry.rtsps_url

    @property
    def consecutive_failures(self) -> int:
        return self._consecutive_primary_failures

    @property
    def consecutive_probe_ok(self) -> int:
        return self._consecutive_primary_probe_ok

    def update_endpoints(self, endpoints: EndpointsConfig) -> bool:
        """Update cached server endpoints. Returns True if active URL changed."""
        old_api = self.active_api_url
        old_ingest = self.active_ingest_url
        self._endpoints = endpoints
        if self._mode == "backup" and endpoints.backup is None:
            self._mode = "primary"
            self._consecutive_primary_failures = 0
            self._consecutive_primary_probe_ok = 0
            return True
        return old_api != self.active_api_url or old_ingest != self.active_ingest_url

    def record_success(self, source: str = "control") -> None:
        if self._mode == "primary":
            if self._consecutive_primary_failures:
                logger.info(
                    "Primary path recovered (%s); resetting failure count from %d",
                    source,
                    self._consecutive_primary_failures,
                )
            self._consecutive_primary_failures = 0

    def record_failure(self, reason: str = "error") -> Optional[FailoverTransition]:
        """Record a server-path failure (API timeout/5xx or ingest connection error)."""
        if self._mode != "primary":
            return None
        self._consecutive_primary_failures += 1
        logger.warning(
            "Primary path failure %d/%d (%s)",
            self._consecutive_primary_failures,
            self.failure_threshold,
            reason,
        )
        if self._consecutive_primary_failures < self.failure_threshold:
            return None
        if not self._endpoints.backup:
            logger.warning(
                "Primary reached failure threshold but no backup endpoint is configured"
            )
            return None

        self._mode = "backup"
        self._consecutive_primary_failures = 0
        self._consecutive_primary_probe_ok = 0
        self._last_probe_at = self._clock()
        transition = FailoverTransition(
            previous="primary",
            current="backup",
            reason=reason,
            endpoint=self._endpoints.backup,
        )
        logger.warning(
            "Switching active endpoint: primary -> backup (%s)",
            self._endpoints.backup.api_url,
        )
        return transition

    def should_probe_primary(self) -> bool:
        if self._mode != "backup":
            return False
        now = self._clock()
        if self._consecutive_primary_probe_ok > 0:
            # Once first probe succeeds, confirm promptly rather than waiting another 5 min
            return (now - self._last_probe_at) >= min(self.probe_interval_sec, 5.0)
        return (now - self._last_probe_at) >= self.probe_interval_sec

    def record_primary_probe(self, ok: bool) -> Optional[FailoverTransition]:
        """Feed result of GET {primary.api_url}/health while on backup."""
        if self._mode != "backup":
            return None
        self._last_probe_at = self._clock()
        if not ok:
            if self._consecutive_primary_probe_ok:
                logger.info(
                    "Primary probe failed; resetting recovery count from %d",
                    self._consecutive_primary_probe_ok,
                )
            self._consecutive_primary_probe_ok = 0
            return None

        self._consecutive_primary_probe_ok += 1
        logger.info(
            "Primary recovery probe succeeded (%d/%d)",
            self._consecutive_primary_probe_ok,
            self.recovery_successes,
        )
        if self._consecutive_primary_probe_ok < self.recovery_successes:
            return None

        self._mode = "primary"
        self._consecutive_primary_probe_ok = 0
        self._consecutive_primary_failures = 0
        transition = FailoverTransition(
            previous="backup",
            current="primary",
            reason="primary_probe_recovered",
            endpoint=self._endpoints.primary,
        )
        logger.info(
            "Switching active endpoint: backup -> primary (%s)",
            self._endpoints.primary.api_url,
        )
        return transition
