import unittest

from small_stream_processor.config import StreamConfig
from small_stream_processor.detectors.object import (
    BoundingBox,
    DetectionResult,
    ObjectDetector,
)
from small_stream_processor.frame import FrameBufferManager, FrameQueue


class DetectionResultTest(unittest.TestCase):
    def test_roundtrip_dict(self) -> None:
        result = DetectionResult(
            frame_id=1,
            timestamp=123.4,
            camera_name="test",
            detections=[
                BoundingBox(x=1, y=2, w=3, h=4, confidence=0.9, label="object"),
            ],
            inference_latency_ms=1.5,
        )

        restored = DetectionResult.from_dict(result.to_dict())
        self.assertEqual(restored.frame_id, 1)
        self.assertEqual(len(restored.detections), 1)
        self.assertEqual(restored.detections[0].x, 1)


class DetectionQueueTest(unittest.TestCase):
    def test_put_get_detection_result(self) -> None:
        config = StreamConfig()
        queue = FrameQueue("player_test_roundtrip", config.redis_url)

        result = DetectionResult(
            frame_id=7,
            timestamp=99.0,
            camera_name="test",
            detections=[],
            inference_latency_ms=0.5,
        )
        queue.put_data(result.to_dict())
        data = queue.get_data(timeout=1.0)
        self.assertIsNotNone(data)
        restored = DetectionResult.from_dict(data)
        self.assertEqual(restored.frame_id, 7)


class ObjectDetectorTest(unittest.TestCase):
    def test_detect_returns_valid_boxes(self) -> None:
        config = StreamConfig()
        frame_buffer = FrameBufferManager(
            camera_name=config.camera_name,
            width=config.frame_width,
            height=config.frame_height,
            channels=config.channels,
            slot_count=config.shm_slot_count,
        )
        detector = ObjectDetector(
            frame_buffer=frame_buffer,
            input_queue=FrameQueue("in", config.redis_url),
            output_queue=FrameQueue("out", config.redis_url),
            stop_event=__import__("multiprocessing").Event(),
        )

        import numpy as np

        frame = np.zeros((config.frame_height, config.frame_width, config.channels), dtype=np.uint8)
        boxes = detector.detect(frame)

        self.assertGreaterEqual(len(boxes), 1)
        for box in boxes:
            self.assertGreaterEqual(box.w, 1)
            self.assertGreaterEqual(box.h, 1)
            self.assertGreaterEqual(box.confidence, 0.0)

        frame_buffer.cleanup()


if __name__ == "__main__":
    unittest.main()
