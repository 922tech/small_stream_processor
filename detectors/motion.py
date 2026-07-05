import logging
from multiprocessing import Event, Process

import numpy as np

from small_stream_processor.frame import FrameAddress, FrameBufferManager, FrameQueue
from small_stream_processor.process_utils import bootstrap_worker_process

logger = logging.getLogger(__name__)


class MotionDetector(Process):
    """Forwards frames with motion to the detection queue and drops static frames."""

    def __init__(
        self,
        frame_buffer: FrameBufferManager,
        input_queue: FrameQueue,
        output_queue: FrameQueue,
        stop_event: Event,
        threshold: float = 2.5,
    ) -> None:
        super().__init__(name=f"motion:{frame_buffer.camera_name}", daemon=True)
        self.frame_buffer = frame_buffer
        self.input_queue = input_queue
        self.output_queue = output_queue
        self.stop_event = stop_event
        self.threshold = threshold
        self._previous_sample: np.ndarray | None = None

    def run(self) -> None:
        bootstrap_worker_process(self.stop_event)
        logging.basicConfig(
            level=logging.INFO,
            format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
        )

        forwarded = 0
        dropped = 0

        try:
            logger.info(
                "Motion detector started for %s (%s -> %s)",
                self.frame_buffer.camera_name,
                self.input_queue.name,
                self.output_queue.name,
            )

            while not self.stop_event.is_set():
                address = self.input_queue.get(timeout=1.0)
                if address is None:
                    continue

                if self.process_frame(address):
                    forwarded += 1
                else:
                    dropped += 1

                if (forwarded + dropped) % 50 == 0:
                    logger.info(
                        "Motion checked %s frames (forwarded=%s dropped=%s)",
                        forwarded + dropped,
                        forwarded,
                        dropped,
                    )
        finally:
            logger.info(
                "Motion detector stopped (forwarded=%s dropped=%s)",
                forwarded,
                dropped,
            )

    def process_frame(self, address: FrameAddress) -> bool:
        frame = self.frame_buffer.read_slot(address.shm_slot)
        if frame is None:
            logger.warning("Missing frame for slot %s", address.shm_slot)
            return False

        sample = self.sample_frame(frame)
        has_motion = self.detect_motion(sample)

        if has_motion:
            self.output_queue.put(address)
            self._previous_sample = sample
            return True

        self.frame_buffer.release_slot(address.shm_slot)
        self._previous_sample = sample
        return False

    def detect_motion(self, sample: np.ndarray) -> bool:
        if self._previous_sample is None:
            return True

        diff = np.mean(np.abs(sample - self._previous_sample))
        return diff >= self.threshold

    @staticmethod
    def sample_frame(frame: np.ndarray, step: int = 8) -> np.ndarray:
        gray = frame.mean(axis=2, dtype=np.float32)
        return gray[::step, ::step]
