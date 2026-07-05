import unittest

from small_stream_processor.config import StreamConfig
from small_stream_processor.frame import FrameAddress, FrameBufferManager, FrameQueue


class FrameQueueRoundtripTest(unittest.TestCase):
    def test_put_get_roundtrip(self) -> None:
        config = StreamConfig()
        queue = FrameQueue("test_roundtrip", config.redis_url)

        address = FrameAddress(
            timestamp=1.0,
            frame_id=42,
            camera_name="test",
            shm_slot="test_frame0",
            width=640,
            height=480,
        )
        queue.put(address)
        restored = queue.get(timeout=1.0)

        self.assertIsNotNone(restored)
        self.assertEqual(restored.frame_id, 42)
        self.assertEqual(restored.shm_slot, "test_frame0")

    def test_get_latest_returns_newest_item(self) -> None:
        config = StreamConfig()
        queue = FrameQueue("test_latest", config.redis_url)

        first = FrameAddress(
            timestamp=1.0,
            frame_id=1,
            camera_name="test",
            shm_slot="test_frame0",
            width=640,
            height=480,
        )
        second = FrameAddress(
            timestamp=2.0,
            frame_id=2,
            camera_name="test",
            shm_slot="test_frame1",
            width=640,
            height=480,
        )
        queue.put(first)
        queue.put(second)

        latest = queue.get_latest_frame()
        self.assertIsNotNone(latest)
        self.assertEqual(latest.frame_id, 2)

        self.assertIsNone(queue.get_latest_frame())


class FrameBufferManagerTest(unittest.TestCase):
    def setUp(self) -> None:
        config = StreamConfig()
        self.manager = FrameBufferManager(
            camera_name=config.camera_name,
            width=config.frame_width,
            height=config.frame_height,
            channels=config.channels,
            slot_count=config.shm_slot_count,
        )
        self.frame_size = config.frame_size_bytes

    def tearDown(self) -> None:
        self.manager.cleanup()

    def test_write_and_read_slot(self) -> None:
        data = bytes([1] * self.frame_size)
        slot = self.manager.write_frame(data)
        frame = self.manager.read_slot(slot)
        self.assertIsNotNone(frame)
        self.assertEqual(frame[0, 0, 0], 1)

    def test_round_robin_wraps_slots(self) -> None:
        slots = []
        for index in range(self.manager.slot_count + 3):
            slots.append(self.manager.write_frame(bytes([index % 256] * self.frame_size)))

        self.assertEqual(slots[0], slots[self.manager.slot_count])
        self.assertEqual(slots[1], slots[self.manager.slot_count + 1])

    def test_write_index_stays_within_slot_count(self) -> None:
        for _ in range(self.manager.slot_count * 2):
            self.manager.write_frame(bytes([0] * self.frame_size))
        self.assertLess(self.manager.write_index, self.manager.slot_count)


if __name__ == "__main__":
    unittest.main()
