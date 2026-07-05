import asyncio
import logging
import queue
import threading
from collections.abc import AsyncIterator

logger = logging.getLogger(__name__)


class JsmpegBroadcastHub:
    """Thread-safe fan-out for MPEG-TS chunks to WebSocket clients."""

    def __init__(self, camera_name: str, queue_size: int = 32) -> None:
        self.camera_name = camera_name
        self.queue_size = queue_size
        self._subscribers: set[queue.Queue[bytes | None]] = set()
        self._lock = threading.Lock()

    def publish(self, data: bytes) -> None:
        with self._lock:
            subscribers = list(self._subscribers)

        for subscriber in subscribers:
            try:
                subscriber.put_nowait(data)
            except queue.Full:
                logger.debug("Dropping JSMpeg chunk for slow client")

    def close(self) -> None:
        with self._lock:
            subscribers = list(self._subscribers)

        for subscriber in subscribers:
            try:
                subscriber.put_nowait(None)
            except queue.Full:
                pass

    async def stream(self) -> AsyncIterator[bytes]:
        subscriber: queue.Queue[bytes | None] = queue.Queue(maxsize=self.queue_size)
        with self._lock:
            self._subscribers.add(subscriber)

        try:
            while True:
                try:
                    chunk = subscriber.get(timeout=0.25)
                except queue.Empty:
                    await asyncio.sleep(0)
                    continue

                if chunk is None:
                    break
                yield chunk
        finally:
            with self._lock:
                self._subscribers.discard(subscriber)
