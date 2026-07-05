import unittest

import numpy as np

from small_stream_processor.config import StreamConfig
from small_stream_processor.detectors.motion import MotionDetector
from small_stream_processor.frame import FrameAddress, FrameBufferManager, FrameQueue


class MotionDetectorLogicTest(unittest.TestCase):
    def setUp(self) -> None:
        config = StreamConfig()
        self.detector = MotionDetector(
            frame_buffer=FrameBufferManager(
                camera_name=config.camera_name,
                width=config.frame_width,
                height=config.frame_height,
                channels=config.channels,
                slot_count=config.shm_slot_count,
            ),
            input_queue=FrameQueue("test_in", config.redis_url),
            output_queue=FrameQueue("test_out", config.redis_url),
            stop_event=__import__("multiprocessing").Event(),
            threshold=config.motion_threshold,
        )

    def test_first_frame_counts_as_motion(self) -> None:
        sample = np.zeros((60, 80), dtype=np.float32)
        self.assertTrue(self.detector.detect_motion(sample))

    def test_static_frame_is_not_motion(self) -> None:
        sample = np.zeros((60, 80), dtype=np.float32)
        self.detector._previous_sample = sample.copy()
        self.assertFalse(self.detector.detect_motion(sample))

    def test_changed_frame_is_motion(self) -> None:
        previous = np.zeros((60, 80), dtype=np.float32)
        current = previous.copy()
        current[10:20, 10:20] = 255
        self.detector._previous_sample = previous
        self.assertTrue(self.detector.detect_motion(current))


class MotionDetectorProcessTest(unittest.TestCase):
    def test_static_frame_is_dropped(self) -> None:
        config = StreamConfig()
        frame_buffer = FrameBufferManager(
            camera_name=config.camera_name,
            width=config.frame_width,
            height=config.frame_height,
            channels=config.channels,
            slot_count=config.shm_slot_count,
        )
        input_queue = FrameQueue("motion_in_test", config.redis_url)
        output_queue = FrameQueue("motion_out_test", config.redis_url)

        detector = MotionDetector(
            frame_buffer=frame_buffer,
            input_queue=input_queue,
            output_queue=output_queue,
            stop_event=__import__("multiprocessing").Event(),
            threshold=config.motion_threshold,
        )

        frame = np.zeros((config.frame_height, config.frame_width, config.channels), dtype=np.uint8)
        slot = frame_buffer.write_frame(frame.tobytes())
        address = FrameAddress(
            timestamp=0.0,
            frame_id=0,
            camera_name=config.camera_name,
            shm_slot=slot,
            width=config.frame_width,
            height=config.frame_height,
            channels=config.channels,
        )

        self.assertTrue(detector.process_frame(address))
        self.assertFalse(detector.process_frame(address))

        frame_buffer.cleanup()


if __name__ == "__main__":
    unittest.main()
