import tempfile
import unittest
from pathlib import Path

import httpx

from small_stream_processor.player.static_server import StaticServer


class StaticServerTest(unittest.TestCase):
    def setUp(self) -> None:
        self.temp_dir = tempfile.TemporaryDirectory()
        client_dir = Path(self.temp_dir.name)
        (client_dir / "index.html").write_text("<html><body>Live Stream</body></html>", encoding="utf-8")

        self.server = StaticServer(
            client_dir=client_dir,
            host="127.0.0.1",
            port=0,
            api_host="127.0.0.1",
            api_port=8000,
            jsmpeg_ws_url="ws://127.0.0.1:8000/live/jsmpeg/test",
        )
        self.server.port = self._find_free_port()
        self.server.start()

    def tearDown(self) -> None:
        self.server.stop()
        self.temp_dir.cleanup()

    def test_serves_index_html(self) -> None:
        response = httpx.get(f"http://127.0.0.1:{self.server.port}/index.html", timeout=2.0)
        self.assertEqual(response.status_code, 200)
        self.assertIn("Live Stream", response.text)

    def test_writes_config_js(self) -> None:
        response = httpx.get(f"http://127.0.0.1:{self.server.port}/config.js", timeout=2.0)
        self.assertEqual(response.status_code, 200)
        self.assertIn("STREAM_API_HOST", response.text)
        self.assertIn("127.0.0.1:8000", response.text)
        self.assertIn("JSMPEG_WS_URL", response.text)
        self.assertIn("ws://127.0.0.1:8000/live/jsmpeg/test", response.text)

    @staticmethod
    def _find_free_port() -> int:
        import socket

        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
            sock.bind(("127.0.0.1", 0))
            return sock.getsockname()[1]


if __name__ == "__main__":
    unittest.main()
