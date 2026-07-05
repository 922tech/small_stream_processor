import logging
from multiprocessing.shared_memory import SharedMemory

import numpy as np

logger = logging.getLogger(__name__)


class FrameBufferManager:
    """Pre-allocated circular shared memory slots with round-robin frame writes."""

    def __init__(
        self,
        camera_name: str,
        width: int,
        height: int,
        channels: int,
        slot_count: int,
        create: bool = True,
    ) -> None:
        self.camera_name = camera_name
        self.width = width
        self.height = height
        self.channels = channels
        self.slot_count = slot_count
        self.frame_size = width * height * channels
        self._shape = (height, width, channels)
        self._write_index = 0
        self._pending_release: set[str] = set()

        self._slots: dict[str, SharedMemory] = {}
        if create:
            for index in range(slot_count):
                name = self.slot_name(index)
                self._create_slot(name)
        else:
            self._attach_slots()

    def slot_name(self, index: int) -> str:
        return f"{self.camera_name}_frame{index}"

    def write_frame(self, data: bytes) -> str:
        """Write the next frame into the current slot and advance the round-robin index."""
        if len(data) != self.frame_size:
            raise ValueError(f"Expected {self.frame_size} bytes, got {len(data)}")

        slot_name = self.slot_name(self._write_index)
        if slot_name in self._pending_release:
            logger.debug("Overwriting slot %s before consumer release", slot_name)
            self._pending_release.discard(slot_name)

        self._slots[slot_name].buf[:] = data
        self._pending_release.add(slot_name)
        self._advance_write_index()
        return slot_name

    def _advance_write_index(self) -> None:
        self._write_index += 1
        if self._write_index >= self.slot_count:
            self._write_index = 0

    def read_slot(self, slot_name: str) -> np.ndarray | None:
        slot = self._slots.get(slot_name)
        if slot is None:
            logger.warning("Unknown shared memory slot: %s", slot_name)
            return None

        return np.ndarray(self._shape, dtype=np.uint8, buffer=slot.buf)

    def release_slot(self, slot_name: str) -> None:
        """Mark a slot as consumed so the writer knows the lifecycle for that frame is done."""
        self._pending_release.discard(slot_name)

    @property
    def pending_slot_count(self) -> int:
        return len(self._pending_release)

    @property
    def write_index(self) -> int:
        return self._write_index

    def close(self) -> None:
        for slot_name, slot in list(self._slots.items()):
            slot.close()
            del self._slots[slot_name]
        self._pending_release.clear()

    def cleanup(self) -> None:
        for slot_name, slot in list(self._slots.items()):
            slot.close()
            try:
                slot.unlink()
            except FileNotFoundError:
                pass
            del self._slots[slot_name]

        self._pending_release.clear()
        logger.debug("Released %s shared memory slots for %s", self.slot_count, self.camera_name)

    def _create_slot(self, name: str) -> None:
        try:
            slot = SharedMemory(name=name, create=True, size=self.frame_size, track=False)
        except FileExistsError:
            slot = SharedMemory(name=name, create=False, track=False)
            if slot.size < self.frame_size:
                slot.close()
                slot.unlink()
                slot = SharedMemory(name=name, create=True, size=self.frame_size, track=False)

        self._slots[name] = slot

    def _attach_slots(self) -> None:
        for index in range(self.slot_count):
            name = self.slot_name(index)
            self._slots[name] = SharedMemory(name=name, create=False, track=False)

    def __getstate__(self) -> dict:
        return {
            "camera_name": self.camera_name,
            "width": self.width,
            "height": self.height,
            "channels": self.channels,
            "slot_count": self.slot_count,
            "frame_size": self.frame_size,
            "shape": self._shape,
            "write_index": self._write_index,
            "pending_release": list(self._pending_release),
        }

    def __setstate__(self, state: dict) -> None:
        self.camera_name = state["camera_name"]
        self.width = state["width"]
        self.height = state["height"]
        self.channels = state["channels"]
        self.slot_count = state["slot_count"]
        self.frame_size = state["frame_size"]
        self._shape = state["shape"]
        self._write_index = state.get("write_index", 0) % self.slot_count
        self._pending_release = set(state.get("pending_release", []))
        self._slots = {}
        self._attach_slots()
