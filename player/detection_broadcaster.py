import asyncio
import logging
import threading
from collections.abc import AsyncIterator
from typing import Any

from small_stream_processor.detectors import DetectionResult
from small_stream_processor.frame import FrameQueue
from small_stream_processor.metrics import StreamMetrics

logger = logging.getLogger(__name__)


class DetectionBroadcaster:
    """Consumes detection results and broadcasts them to WebSocket subscribers."""

    def __init__(
        self,
        input_queue: FrameQueue,
        metrics: StreamMetrics,
        stop_event: threading.Event,
    ) -> None:
        self.input_queue = input_queue
        self.metrics = metrics
        self._shutdown_event = stop_event
        self._running = threading.Event()
        self._running.set()
        self._loop: asyncio.AbstractEventLoop | None = None
        self._subscribers: list[asyncio.Queue[dict[str, Any] | None]] = []
        self._thread: threading.Thread | None = None

    def start(self, loop: asyncio.AbstractEventLoop) -> None:
        self._loop = loop
        self._running.set()
        self.input_queue.seek_latest()
        self._thread = threading.Thread(
            target=self._consume,
            name="detection-broadcaster",
            daemon=True,
        )
        self._thread.start()
        logger.info("Detection broadcaster started on queue %s", self.input_queue.name)

    def stop(self) -> None:
        self._running.clear()
        if self._loop is not None:
            for subscriber in list(self._subscribers):
                self._loop.call_soon_threadsafe(self._enqueue_sentinel, subscriber)
        if self._thread is not None and self._thread.is_alive():
            self._thread.join(timeout=2)

    async def stream(self) -> AsyncIterator[dict[str, Any]]:
        queue: asyncio.Queue[dict[str, Any] | None] = asyncio.Queue(maxsize=100)
        self._subscribers.append(queue)
        try:
            while True:
                payload = await queue.get()
                if payload is None:
                    break
                yield payload
        finally:
            self._subscribers.remove(queue)

    def _consume(self) -> None:
        while self._running.is_set() and not self._shutdown_event.is_set():
            data = self.input_queue.get_data(timeout=1.0)
            if data is None:
                continue

            result = DetectionResult.from_dict(data)
            self.metrics.record_detection(result.inference_latency_ms)
            self._broadcast(data)

    def _broadcast(self, payload: dict[str, Any]) -> None:
        if self._loop is None:
            return

        for queue in list(self._subscribers):
            self._loop.call_soon_threadsafe(self._enqueue, queue, payload)

    @staticmethod
    def _enqueue(queue: asyncio.Queue[dict[str, Any] | None], payload: dict[str, Any]) -> None:
        try:
            queue.put_nowait(payload)
        except asyncio.QueueFull:
            try:
                queue.get_nowait()
            except asyncio.QueueEmpty:
                pass
            try:
                queue.put_nowait(payload)
            except asyncio.QueueFull:
                logger.debug("Dropped detection result for slow subscriber")

    @staticmethod
    def _enqueue_sentinel(queue: asyncio.Queue[dict[str, Any] | None]) -> None:
        try:
            queue.put_nowait(None)
        except asyncio.QueueFull:
            try:
                queue.get_nowait()
            except asyncio.QueueEmpty:
                pass
            try:
                queue.put_nowait(None)
            except asyncio.QueueFull:
                pass
