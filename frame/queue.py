import json
import logging
from dataclasses import asdict, dataclass

import redis

logger = logging.getLogger(__name__)


@dataclass
class FrameAddress:
    timestamp: float
    frame_id: int
    camera_name: str
    shm_slot: str
    width: int
    height: int
    channels: int = 3

    def to_dict(self) -> dict:
        return asdict(self)

    @classmethod
    def from_dict(cls, data: dict) -> "FrameAddress":
        return cls(
            timestamp=float(data["timestamp"]),
            frame_id=int(data["frame_id"]),
            camera_name=str(data["camera_name"]),
            shm_slot=str(data["shm_slot"]),
            width=int(data["width"]),
            height=int(data["height"]),
            channels=int(data.get("channels", 3)),
        )


class FrameQueue:
    """
    Abstraction over the stream. Current setup uses Redis streams as the source of streams
    This class is meant to just move around the frame metadata
    """

    def __init__(
        self,
        name: str,
        redis_url: str,
        max_len: int | None = None,
    ) -> None:
        self.name = name
        self.redis_url = redis_url
        self.max_len = max_len
        self._last_id = "0"
        self._client = redis.from_url(redis_url, decode_responses=True)

    def put(self, address: FrameAddress) -> str:
        message_id = self.put_data(address.to_dict())
        logger.debug("Queued frame %s on %s as %s", address.frame_id, self.name, message_id)
        return message_id

    def get(self, timeout: float = 1.0) -> FrameAddress | None:
        data = self.get_data(timeout)
        if data is None:
            return None
        return FrameAddress.from_dict(data)

    def put_data(self, data: dict) -> str:
        payload = json.dumps(data)
        kwargs: dict = {}
        if self.max_len is not None:
            kwargs["maxlen"] = self.max_len
            kwargs["approximate"] = True

        return self._client.xadd(self.name, {"payload": payload}, **kwargs)

    def get_data(self, timeout: float = 1.0) -> dict | None:
        block_ms = max(int(timeout * 1000), 1)
        result = self._client.xread({self.name: self._last_id}, count=1, block=block_ms)

        if not result:
            return None

        _, messages = result[0]
        message_id, fields = messages[0]
        self._last_id = message_id

        return json.loads(fields["payload"])

    def get_latest(self) -> dict | None:
        """Return the newest queue item, or None if nothing new since the last read."""
        latest = self._client.xrevrange(self.name, count=1)
        if not latest:
            return None

        message_id, fields = latest[0]
        if message_id == self._last_id:
            return None

        self._last_id = message_id
        return json.loads(fields["payload"])

    def get_latest_frame(self) -> FrameAddress | None:
        data = self.get_latest()
        if data is None:
            return None
        return FrameAddress.from_dict(data)

    def depth(self) -> int:
        return self._client.xlen(self.name)

    def seek_latest(self) -> None:
        """Skip any backlog so the next read only returns newly published items."""
        latest = self._client.xrevrange(self.name, count=1)
        if latest:
            self._last_id = latest[0][0]

    def ping(self) -> bool:
        return bool(self._client.ping())

    def __getstate__(self) -> dict:
        return {
            "name": self.name,
            "redis_url": self.redis_url,
            "max_len": self.max_len,
            "last_id": self._last_id,
        }

    def __setstate__(self, state: dict) -> None:
        self.name = state["name"]
        self.redis_url = state["redis_url"]
        self.max_len = state["max_len"]
        self._last_id = state.get("last_id", "0")
        self._client = redis.from_url(self.redis_url, decode_responses=True)
