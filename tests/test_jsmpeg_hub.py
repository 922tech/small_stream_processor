import asyncio
import unittest

from small_stream_processor.player.jsmpeg.hub import JsmpegBroadcastHub


class JsmpegBroadcastHubTest(unittest.IsolatedAsyncioTestCase):
    async def test_publish_reaches_subscriber(self) -> None:
        hub = JsmpegBroadcastHub("test")

        async def consume() -> bytes:
            async for chunk in hub.stream():
                return chunk
            raise AssertionError("no chunk received")

        chunk_task = asyncio.create_task(consume())
        await asyncio.sleep(0.05)
        hub.publish(b"abc")
        chunk = await asyncio.wait_for(chunk_task, timeout=1)
        self.assertEqual(chunk, b"abc")


if __name__ == "__main__":
    unittest.main()
