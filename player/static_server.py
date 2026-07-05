import http.server
import logging
import socketserver
import threading
from functools import partial
from pathlib import Path

logger = logging.getLogger(__name__)

CLIENT_DIR = Path(__file__).resolve().parent.parent / "client"


class _StaticRequestHandler(http.server.SimpleHTTPRequestHandler):
    """Serve static files; never cache generated config.js."""

    def end_headers(self) -> None:
        if self.path.rstrip("/") == "/config.js":
            self.send_header("Cache-Control", "no-store, no-cache, must-revalidate")
            self.send_header("Pragma", "no-cache")
        super().end_headers()


class _ReuseAddrTCPServer(socketserver.ThreadingTCPServer):
    allow_reuse_address = True
    allow_reuse_port = True


class StaticServer:
    """Serves the browser UI from the client directory on a dedicated port."""

    def __init__(
        self,
        client_dir: Path,
        host: str,
        port: int,
        api_host: str,
        api_port: int,
        jsmpeg_ws_url: str,
    ) -> None:
        self.client_dir = client_dir
        self.host = host
        self.port = port
        self.api_host = api_host
        self.api_port = api_port
        self.jsmpeg_ws_url = jsmpeg_ws_url
        self._httpd: socketserver.TCPServer | None = None
        self._thread: threading.Thread | None = None

    def start(self) -> None:
        self._write_config()
        handler = partial(_StaticRequestHandler, directory=str(self.client_dir))
        self._httpd = _ReuseAddrTCPServer((self.host, self.port), handler)
        self._httpd.daemon_threads = True

        self._thread = threading.Thread(
            target=self._httpd.serve_forever,
            name="static-server",
            daemon=True,
        )
        self._thread.start()

        display_host = "localhost" if self.host in ("0.0.0.0", "::") else self.host
        logger.info("Static UI available at http://%s:%s", display_host, self.port)

    def stop(self) -> None:
        if self._httpd is None:
            return

        self._httpd.shutdown()
        self._httpd.server_close()
        self._httpd = None

        if self._thread is not None and self._thread.is_alive():
            self._thread.join(timeout=5)
        self._thread = None

    def _write_config(self) -> None:
        config_path = self.client_dir / "config.js"
        config_path.write_text(
            "\n".join(
                [
                    f'window.STREAM_API_HOST = "{self.api_host}:{self.api_port}";',
                    f'window.JSMPEG_WS_URL = "{self.jsmpeg_ws_url}";',
                    f'window.STREAM_HTTP_PROTOCOL = "{self._http_protocol()}";',
                ]
            )
            + "\n",
            encoding="utf-8",
        )

    def _http_protocol(self) -> str:
        return "https" if self.port == 443 else "http"
