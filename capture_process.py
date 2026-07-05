from __future__ import annotations

import logging
import queue
import time
from multiprocessing import Event, Process
from multiprocessing import Queue as MpQueue

from small_stream_processor.frame import FrameAddress, FrameBufferManager, FrameQueue
from small_stream_processor.stream_reader import StreamReader

logger = logging.getLogger(__name__)


class CaptureProcess(Process):
    """Reads RTSP frames, writes them into shared memory, and publishes frame addresses."""

    def __init__(
        self,
        stream_reader: StreamReader,
        frame_buffer: FrameBufferManager,
        output_queue: FrameQueue,
        stop_event: Event,
        preview_queue: MpQueue | None = None,
    ) -> None:
        super().__init__(name=f"capture:{frame_buffer.camera_name}", daemon=True)
        self.stream_reader = stream_reader
        self.frame_buffer = frame_buffer
        self.output_queue = output_queue
        self.stop_event = stop_event
        self.preview_queue = preview_queue

    def run(self) -> None:
        logging.basicConfig(
            level=logging.INFO,
            format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
        )

        frame_id = 0

        try:
            self.stream_reader.start()
            logger.info(
                "Capture started for %s -> queue %s",
                self.frame_buffer.camera_name,
                self.output_queue.name,
            )

            while not self.stop_event.is_set():
                raw_frame = self.stream_reader.read_frame()
                if raw_frame is None:
                    if self.stream_reader.poll_exited():
                        stderr = self.stream_reader.read_stderr()
                        if stderr:
                            logger.error("ffmpeg exited: %s", stderr.strip())
                        else:
                            logger.error("ffmpeg exited unexpectedly")
                        break
                    continue

                shm_slot = self.frame_buffer.write_frame(raw_frame)
                if self.preview_queue is not None:
                    try:
                        self.preview_queue.put_nowait(raw_frame)
                    except queue.Full:
                        pass
                self.output_queue.put(
                    FrameAddress(
                        timestamp=time.time(),
                        frame_id=frame_id,
                        camera_name=self.frame_buffer.camera_name,
                        shm_slot=shm_slot,
                        width=self.frame_buffer.width,
                        height=self.frame_buffer.height,
                        channels=self.frame_buffer.channels,
                    )
                )

                frame_id += 1

                if frame_id % 50 == 0:
                    logger.info(
                        "Captured %s frames (queue depth=%s)",
                        frame_id,
                        self.output_queue.depth(),
                    )
        finally:
            self.stream_reader.stop()
            logger.info("Capture process stopped")
