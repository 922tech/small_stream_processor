import pickle
import unittest

from small_stream_processor.config import StreamConfig
from small_stream_processor.frame import FrameAddress, FrameBufferManager, FrameQueue


class DependencyInjectionPickleTest(unittest.TestCase):
    def test_frame_queue_survives_pickle(self) -> None:
        config = StreamConfig()
        queue = FrameQueue("pickle_test", config.redis_url)
        restored = pickle.loads(pickle.dumps(queue))
        self.assertEqual(restored.name, queue.name)
        self.assertEqual(restored.redis_url, queue.redis_url)

    def test_frame_buffer_survives_pickle(self) -> None:
        config = StreamConfig()
        manager = FrameBufferManager(
            camera_name=config.camera_name,
            width=config.frame_width,
            height=config.frame_height,
            channels=config.channels,
            slot_count=config.shm_slot_count,
        )
        try:
            restored = pickle.loads(pickle.dumps(manager))
            self.assertEqual(restored.camera_name, manager.camera_name)
            self.assertEqual(restored.slot_count, manager.slot_count)
        finally:
            manager.cleanup()


if __name__ == "__main__":
    unittest.main()
