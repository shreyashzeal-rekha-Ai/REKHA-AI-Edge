"""Logging configuration with secret redaction for edge safety."""

from __future__ import annotations

import logging
import logging.handlers
import re
import threading
from typing import Iterable, Optional
from urllib.parse import quote

# Redact credentials embedded in URLs (rtsp://user:pass@host -> rtsp://user:***@host)
_URL_USERINFO_RE = re.compile(r"([a-zA-Z][a-zA-Z0-9+.-]*://[^:/\s@]+:)([^@/\s]+)(@)")
# Redact sensitive query parameters
_QUERY_SECRET_RE = re.compile(
    r"((?:passphrase|token|password|api_key|pairing_code)=)([^&\s'\"]+)",
    re.IGNORECASE,
)
# Redact SRT streamid password field: publish:<path>:<user>:<pass>
_SRT_STREAMID_RE = re.compile(
    r"(streamid=publish:[^:&\s'\"]+:[^:&\s'\"]*:)" r"([^&\s'\"]+)",
    re.IGNORECASE,
)
# Redact Bearer authorization headers
_BEARER_RE = re.compile(r"(Bearer\s+)([A-Za-z0-9._\-]+)", re.IGNORECASE)


class RedactingFilter(logging.Filter):
    """Scrubs known secrets and credential patterns from all log records."""

    def __init__(self) -> None:
        super().__init__()
        self._lock = threading.Lock()
        self._secrets: list[str] = []

    def add_secret(self, value: Optional[str]) -> None:
        if not value:
            return
        variants = {value, quote(value, safe="")}
        with self._lock:
            for item in variants:
                if len(item) >= 4 and item not in self._secrets:
                    self._secrets.append(item)
            # Replace longer secrets first to avoid partial leaks
            self._secrets.sort(key=len, reverse=True)

    def add_secrets(self, values: Iterable[Optional[str]]) -> None:
        for val in values:
            self.add_secret(val)

    def redact(self, text: str) -> str:
        if not text:
            return text
        out = _URL_USERINFO_RE.sub(r"\1***\3", text)
        out = _SRT_STREAMID_RE.sub(r"\1***", out)
        out = _QUERY_SECRET_RE.sub(r"\1***", out)
        out = _BEARER_RE.sub(r"\1***", out)
        with self._lock:
            for secret in self._secrets:
                if secret in out:
                    out = out.replace(secret, "***")
        return out

    def filter(self, record: logging.LogRecord) -> bool:
        try:
            rendered = record.getMessage()
        except Exception:
            rendered = str(record.msg)
        redacted = self.redact(rendered)
        record.msg = redacted
        record.args = ()
        return True


_GLOBAL_FILTER = RedactingFilter()


def get_redacting_filter() -> RedactingFilter:
    return _GLOBAL_FILTER


def redact_text(text: str) -> str:
    """Convenience helper to redact arbitrary strings before printing/logging."""
    return _GLOBAL_FILTER.redact(text)


def configure_logging(level: str = "INFO", log_file: Optional[str] = None) -> RedactingFilter:
    """Configure root logger with secret redaction and optional rotating file handler."""
    root = logging.getLogger()
    root.setLevel(getattr(logging, level.upper(), logging.INFO))

    formatter = logging.Formatter(
        fmt="%(asctime)s %(levelname)-7s [%(name)s] %(message)s",
        datefmt="%Y-%m-%dT%H:%M:%S%z",
    )

    # Clear existing handlers to avoid duplicate lines on re-init
    for handler in list(root.handlers):
        root.removeHandler(handler)

    stream_handler = logging.StreamHandler()
    stream_handler.setFormatter(formatter)
    stream_handler.addFilter(_GLOBAL_FILTER)
    root.addHandler(stream_handler)

    if log_file:
        file_handler = logging.handlers.RotatingFileHandler(
            log_file,
            maxBytes=20 * 1024 * 1024,
            backupCount=3,
            encoding="utf-8",
        )
        file_handler.setFormatter(formatter)
        file_handler.addFilter(_GLOBAL_FILTER)
        root.addHandler(file_handler)

    # Keep noisy HTTP client logs from dumping headers/URLs
    logging.getLogger("httpx").setLevel(logging.WARNING)
    logging.getLogger("httpcore").setLevel(logging.WARNING)

    return _GLOBAL_FILTER
