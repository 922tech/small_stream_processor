import asyncio
import logging
import threading

from websockets.asyncio.server import Server, serve
from websockets.exceptions import ConnectionClosed

from small_stream_processor.player.jsmpeg.hub import JsmpegBroadcastHub

logger = logging.getLogger(__name__)


class JsmpegWebSocketServer:
    """Optional standalone WebSocket server for direct JSMpeg clients."""

    def __init__(
        self,
        host: str,
        port: int,
        camera_name: str,
        hub: JsmpegBroadcastHub,
    ) -> None:
        self.host = host
        self.port = port
        self.camera_path = f"/{camera_name}"
        self.hub = hub
        self._loop: asyncio.AbstractEventLoop | None = None
        self._thread: threading.Thread | None = None
        self._server: Server | None = None
        self._stop_waiter: asyncio.Future | None = None
        self._ready = threading.Event()

    def start(self) -> None:
        self._thread = threading.Thread(target=self._run, name="jsmpeg-websocket", daemon=True)
        self._thread.start()
        if not self._ready.wait(timeout=5):
            raise RuntimeError("JSMpeg websocket server failed to start")

        display_host = "localhost" if self.host in ("0.0.0.0", "::") else self.host
        logger.info(
            "JSMpeg websocket available at ws://%s:%s%s",
            display_host,
            self.port,
            self.camera_path,
        )

    def stop(self) -> None:
        if self._loop is None or self._stop_waiter is None:
            return

        self._loop.call_soon_threadsafe(self._finish, None)
        if self._thread is not None and self._thread.is_alive():
            self._thread.join(timeout=3)
        self._thread = None
        self._loop = None
        self._stop_waiter = None

    def _run(self) -> None:
        self._loop = asyncio.new_event_loop()
        asyncio.set_event_loop(self._loop)
        self._loop.run_until_complete(self._serve())

    async def _serve(self) -> None:
        self._stop_waiter = asyncio.get_running_loop().create_future()
        async with serve(
            self._handler,
            self.host,
            self.port,
            process_request=self._process_request,
            compression=None,
        ) as server:
            self._server = server
            self._ready.set()
            await self._stop_waiter

    async def _handler(self, websocket) -> None:
        if websocket.request.path != self.camera_path:
            await websocket.close(1008, "invalid path")
            return

        logger.info("JSMpeg client connected on %s", self.camera_path)
        try:
            async for chunk in self.hub.stream():
                await websocket.send(chunk)
        except ConnectionClosed:
            pass

    def _process_request(self, connection, request):
        if request.path != self.camera_path:
            return connection.respond(404, "Not Found\n")

        if request.headers.get("Upgrade", "").lower() == "websocket":
            return None

        body = (
            f"JSMpeg websocket endpoint.\n"
            f"Connect with: ws://127.0.0.1:{self.port}{self.camera_path}\n"
            f"Or via API: ws://127.0.0.1:8000/live/jsmpeg/{self.hub.camera_name}\n"
            f"Open the UI at: http://127.0.0.1:8080\n"
        )
        return connection.respond(200, body)

    def _finish(self, _result) -> None:
        if self._stop_waiter is not None and not self._stop_waiter.done():
            self._stop_waiter.set_result(None)
