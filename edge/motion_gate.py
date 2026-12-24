"""Optional local OpenCV frame-diff motion gate for mode='motion_gate'."""

from __future__ import annotations

import asyncio
import logging
import threading
import time
from typing import Any, Callable, Optional

from edge.config import LocalCameraSource

logger = logging.getLogger(__name__)


def opencv_available() -> bool:
    try:
        import cv2  # noqa: F401
        return True
    except ImportError:
        return False


class MotionGateMonitor:
    """Watches a local video source with lightweight frame differencing.

    Calls ``on_motion_state(active: bool)`` when motion begins or after
    ``tail_sec`` seconds of stillness.
    """

    def __init__(
        self,
        *,
        cam_id: str,
        source: LocalCameraSource,
        on_motion_state: Callable[[bool], None],
        tail_sec: int = 15,
        sample_interval_sec: float = 0.5,
        pixel_diff_threshold: int = 25,
        min_changed_ratio: float = 0.008,
    ) -> None:
        self.cam_id = cam_id
        self.source = source
        self._on_motion_state = on_motion_state
        self.tail_sec = max(1, tail_sec)
        self.sample_interval_sec = max(0.1, sample_interval_sec)
        self.pixel_diff_threshold = pixel_diff_threshold
        self.min_changed_ratio = min_changed_ratio

        self._stop_event = threading.Event()
        self._thread: Optional[threading.Thread] = None
        self.motion_active = False
        self.last_motion_at = 0.0
        self.available = opencv_available()

    def start(self) -> bool:
        if not self.available:
            logger.error(
                "[%s] mode=motion_gate requires opencv-python-headless "
                "(install requirements-motion.txt)",
                self.cam_id,
            )
            return False
        if self._thread and self._thread.is_alive():
            return True
        self._stop_event.clear()
        self._thread = threading.Thread(
            target=self._loop,
            name=f"motion-{self.cam_id}",
            daemon=True,
        )
        self._thread.start()
        return True

    def stop(self) -> None:
        self._stop_event.set()
        if self._thread:
            self._thread.join(timeout=3.0)
            self._thread = None
        self.motion_active = False

    def _source_target(self) -> Any:
        if self.source.source_type == "rtsp":
            return self.source.url
        if self.source.source_type == "file":
            return self.source.path
        if self.source.source_type == "usb":
            dev = self.source.device or "0"
            if dev.isdigit():
                return int(dev)
            return dev
        raise ValueError(f"Unsupported source_type for motion gate: {self.source.source_type}")

    def _compute_motion_ratio(self, cv2: Any, prev_gray: Any, curr_gray: Any) -> float:
        diff = cv2.absdiff(prev_gray, curr_gray)
        _, thresh = cv2.threshold(diff, self.pixel_diff_threshold, 255, cv2.THRESH_BINARY)
        changed = int(cv2.countNonZero(thresh))
        total = thresh.shape[0] * thresh.shape[1]
        return (changed / total) if total else 0.0

    def _loop(self) -> None:
        import cv2

        target = self._source_target()
        prev_gray = None
        cap = None

        while not self._stop_event.is_set():
            if cap is None or not cap.isOpened():
                cap = cv2.VideoCapture(target)
                if not cap.isOpened():
                    logger.warning("[%s] Motion gate failed to open source; retrying in 5s", self.cam_id)
                    self._stop_event.wait(5.0)
                    continue
                prev_gray = None

            ok, frame = cap.read()
            if not ok or frame is None:
                if self.source.source_type == "file" and self.source.loop:
                    cap.set(cv2.CAP_PROP_POS_FRAMES, 0)
                    continue
                cap.release()
                cap = None
                self._stop_event.wait(2.0)
                continue

            small = cv2.resize(frame, (320, 180))
            gray = cv2.cvtColor(small, cv2.COLOR_BGR2GRAY)
            gray = cv2.GaussianBlur(gray, (5, 5), 0)

            now = time.monotonic()
            if prev_gray is not None:
                ratio = self._compute_motion_ratio(cv2, prev_gray, gray)
                if ratio >= self.min_changed_ratio:
                    self.last_motion_at = now
                    if not self.motion_active:
                        self.motion_active = True
                        logger.info("[%s] Motion detected (ratio=%.4f); waking publisher", self.cam_id, ratio)
                        self._on_motion_state(True)
                elif self.motion_active and (now - self.last_motion_at) >= self.tail_sec:
                    self.motion_active = False
                    logger.info("[%s] Motion tail elapsed (%ds); pausing publisher", self.cam_id, self.tail_sec)
                    self._on_motion_state(False)

            prev_gray = gray
            self._stop_event.wait(self.sample_interval_sec)

        if cap is not None:
            cap.release()


class MotionGatedWorker:
    """Async wrapper coupling MotionGateMonitor with a StreamPublisher."""

    def __init__(
        self,
        *,
        cam_id: str,
        source: LocalCameraSource,
        publisher_factory: Callable[[], Any],
        tail_sec: int = 15,
    ) -> None:
        self.cam_id = cam_id
        self.source = source
        self._publisher_factory = publisher_factory
        self._tail_sec = tail_sec
        self._loop: Optional[asyncio.AbstractEventLoop] = None
        self._publisher: Optional[Any] = None
        self._stop_task: Optional[asyncio.Task[Any]] = None
        self._monitor: Optional[MotionGateMonitor] = None
        self._started = False

    def start(self) -> None:
        self._loop = asyncio.get_running_loop()
        self._started = True
        if self.source.source_type == "usb":
            logger.warning(
                "[%s] mode=motion_gate on USB device %r opens a second capture handle "
                "which may conflict with FFmpeg on single-consumer V4L2/DirectShow devices",
                self.cam_id,
                self.source.device,
            )
        self._monitor = MotionGateMonitor(
            cam_id=self.cam_id,
            source=self.source,
            on_motion_state=self._handle_motion_threadsafe,
            tail_sec=self._tail_sec,
        )
        if not self._monitor.start():
            # If OpenCV is unavailable, fall back to relay so site isn't blind
            logger.warning("[%s] Falling back to continuous relay mode", self.cam_id)
            self._ensure_publisher_started()

    def _handle_motion_threadsafe(self, active: bool) -> None:
        if not self._loop or not self._started:
            return
        if active:
            self._loop.call_soon_threadsafe(self._ensure_publisher_started)
        else:
            self._loop.call_soon_threadsafe(self._schedule_publisher_stop)

    def _ensure_publisher_started(self) -> None:
        if not self._started:
            return
        if self._stop_task is not None and not self._stop_task.done():
            # Wait for previous publisher shutdown to complete before starting a new one
            pending = self._stop_task
            self._stop_task = asyncio.create_task(self._start_after_stop(pending))
            return
        if self._publisher is None:
            self._publisher = self._publisher_factory()
        self._publisher.start()

    async def _start_after_stop(self, pending: asyncio.Task[Any]) -> None:
        try:
            await pending
        except asyncio.CancelledError:
            return
        except Exception as exc:
            logger.warning("[%s] Error waiting for previous publisher stop: %s", self.cam_id, exc)
        if not self._started or not self._monitor or not self._monitor.motion_active:
            return
        if self._publisher is None:
            self._publisher = self._publisher_factory()
        self._publisher.start()

    def _schedule_publisher_stop(self) -> None:
        if self._publisher is not None and self._loop is not None:
            pub = self._publisher
            self._publisher = None
            prev = self._stop_task

            async def _stop_seq() -> None:
                if prev is not None and not prev.done():
                    await prev
                await pub.stop()

            self._stop_task = asyncio.create_task(_stop_seq())

    async def stop(self) -> None:
        self._started = False
        if self._monitor:
            self._monitor.stop()
            self._monitor = None
        if self._stop_task is not None:
            task = self._stop_task
            self._stop_task = None
            if not task.done():
                try:
                    await task
                except asyncio.CancelledError:
                    pass
        if self._publisher:
            await self._publisher.stop()
            self._publisher = None

    def metrics_dict(self) -> dict[str, Any]:
        if self._publisher is not None:
            return self._publisher.metrics.to_dict()
        state = "idle_motion_gate" if (self._monitor and self._monitor.available) else "degraded"
        return {"state": state, "fps": 0.0, "bitrate_kbps": 0.0, "reconnects": 0}
