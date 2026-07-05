import unittest

import httpx
from websockets.sync.client import connect

from small_stream_processor.player.jsmpeg.hub import JsmpegBroadcastHub
from small_stream_processor.player.jsmpeg.server import JsmpegWebSocketServer


class JsmpegWebSocketServerTest(unittest.TestCase):
    def setUp(self) -> None:
        self.hub = JsmpegBroadcastHub("test")
        self.server = JsmpegWebSocketServer(
            host="127.0.0.1",
            port=self._find_free_port(),
            camera_name="test",
            hub=self.hub,
        )
        self.server.start()

    def tearDown(self) -> None:
        self.hub.close()
        self.server.stop()

    def test_websocket_connects(self) -> None:
        url = f"ws://127.0.0.1:{self.server.port}/test"
        with connect(url) as websocket:
            self.hub.publish(b"\x00" * 188)

    def test_http_get_returns_help_text(self) -> None:
        response = httpx.get(f"http://127.0.0.1:{self.server.port}/test", timeout=2.0)
        self.assertEqual(response.status_code, 200)
        self.assertIn("JSMpeg websocket endpoint", response.text)

    @staticmethod
    def _find_free_port() -> int:
        import socket

        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
            sock.bind(("127.0.0.1", 0))
            return sock.getsockname()[1]


if __name__ == "__main__":
    unittest.main()
