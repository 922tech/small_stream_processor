import logging
import random
import time
from dataclasses import asdict, dataclass
from multiprocessing import Event, Process

import numpy as np

from small_stream_processor.frame import FrameAddress, FrameBufferManager, FrameQueue
from small_stream_processor.process_utils import bootstrap_worker_process

logger = logging.getLogger(__name__)


@dataclass
class BoundingBox:
    x: int
    y: int
    w: int
    h: int
    confidence: float
    label: str = "object"

    def to_dict(self) -> dict:
        return asdict(self)

    @classmethod
    def from_dict(cls, data: dict) -> "BoundingBox":
        return cls(
            x=int(data["x"]),
            y=int(data["y"]),
            w=int(data["w"]),
            h=int(data["h"]),
            confidence=float(data["confidence"]),
            label=str(data.get("label", "object")),
        )


@dataclass
class DetectionResult:
    frame_id: int
    timestamp: float
    camera_name: str
    detections: list[BoundingBox]
    inference_latency_ms: float

    def to_dict(self) -> dict:
        return {
            "frame_id": self.frame_id,
            "timestamp": self.timestamp,
            "camera_name": self.camera_name,
            "detections": [box.to_dict() for box in self.detections],
            "inference_latency_ms": self.inference_latency_ms,
        }

    @classmethod
    def from_dict(cls, data: dict) -> "DetectionResult":
        return cls(
            frame_id=int(data["frame_id"]),
            timestamp=float(data["timestamp"]),
            camera_name=str(data["camera_name"]),
            detections=[BoundingBox.from_dict(item) for item in data["detections"]],
            inference_latency_ms=float(data["inference_latency_ms"]),
        )


class ObjectDetector(Process):
    """Consumes frame addresses, runs detection, and publishes results."""

    def __init__(
        self,
        frame_buffer: FrameBufferManager,
        input_queue: FrameQueue,
        output_queue: FrameQueue,
        stop_event: Event,
    ) -> None:
        super().__init__(name=f"detector:{frame_buffer.camera_name}", daemon=True)
        self.frame_buffer = frame_buffer
        self.input_queue = input_queue
        self.output_queue = output_queue
        self.stop_event = stop_event

    def run(self) -> None:
        bootstrap_worker_process(self.stop_event)
        logging.basicConfig(
            level=logging.INFO,
            format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
        )

        processed = 0

        try:
            logger.info(
                "Detector started for %s (%s -> %s)",
                self.frame_buffer.camera_name,
                self.input_queue.name,
                self.output_queue.name,
            )

            while not self.stop_event.is_set():
                address = self.input_queue.get(timeout=1.0)
                if address is None:
                    continue

                result = self.process_frame(address)
                if result is None:
                    continue

                self.output_queue.put_data(result.to_dict())
                processed += 1

                if processed % 50 == 0:
                    logger.info(
                        "Processed %s frames (player queue depth=%s)",
                        processed,
                        self.output_queue.depth(),
                    )
        finally:
            logger.info("Detector process stopped after %s frames", processed)

    def process_frame(self, address: FrameAddress) -> DetectionResult | None:
        frame = self.frame_buffer.read_slot(address.shm_slot)
        if frame is None:
            logger.warning("Missing frame for slot %s", address.shm_slot)
            return None

        started = time.perf_counter()
        detections = self.detect(frame)
        latency_ms = (time.perf_counter() - started) * 1000

        self.frame_buffer.release_slot(address.shm_slot)

        return DetectionResult(
            frame_id=address.frame_id,
            timestamp=address.timestamp,
            camera_name=address.camera_name,
            detections=detections,
            inference_latency_ms=latency_ms,
        )

    def detect(self, frame: np.ndarray) -> list[BoundingBox]:
        height, width = frame.shape[:2]
        count = random.randint(1, 3)
        detections: list[BoundingBox] = []

        for _ in range(count):
            box_w = random.randint(max(width // 8, 1), max(width // 3, 1))
            box_h = random.randint(max(height // 8, 1), max(height // 3, 1))
            x = random.randint(0, max(width - box_w, 0))
            y = random.randint(0, max(height - box_h, 0))
            detections.append(
                BoundingBox(
                    x=x,
                    y=y,
                    w=box_w,
                    h=box_h,
                    confidence=round(random.uniform(0.55, 0.99), 3),
                )
            )

        return detections
