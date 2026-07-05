import asyncio
import logging
from pathlib import Path

from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import Response
from fastapi.staticfiles import StaticFiles
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest

from small_stream_processor.frame import FrameQueue
from small_stream_processor.metrics import StreamMetrics
from small_stream_processor.pipeline import PipelineResources
from small_stream_processor.player import DetectionBroadcaster
from small_stream_processor.player.jsmpeg.hub import JsmpegBroadcastHub

logger = logging.getLogger(__name__)


class ApiServer:
    """HTTP and WebSocket surface for live detections and observability."""

    def __init__(
        self,
        detection_broadcaster: DetectionBroadcaster,
        metrics: StreamMetrics,
        pipeline: PipelineResources,
        queue_monitors: list[FrameQueue],
        jsmpeg_hub: JsmpegBroadcastHub | None = None,
        client_dir: Path | None = None,
        api_client_host: str | None = None,
        api_port: int | None = None,
        jsmpeg_ws_url: str | None = None,
    ) -> None:
        self.detection_broadcaster = detection_broadcaster
        self.metrics = metrics
        self.pipeline = pipeline
        self.queue_monitors = queue_monitors
        self.jsmpeg_hub = jsmpeg_hub
        self.client_dir = client_dir
        self.api_client_host = api_client_host
        self.api_port = api_port
        self.jsmpeg_ws_url = jsmpeg_ws_url

    def create_app(self, lifespan) -> FastAPI:
        app = FastAPI(lifespan=lifespan)
        self._register_routes(app)
        if self.client_dir is not None:
            self._register_client(app)
        return app

    def _register_routes(self, app: FastAPI) -> None:
        @app.get("/health")
        def health() -> dict[str, str]:
            capture_alive = self.pipeline.capture.is_alive()
            motion_alive = self.pipeline.motion.is_alive()
            detector_alive = self.pipeline.detector.is_alive()
            workers_alive = capture_alive and motion_alive and detector_alive

            return {
                "status": "ready" if workers_alive else "starting",
                "capture": "alive" if capture_alive else "stopped",
                "motion": "alive" if motion_alive else "stopped",
                "detector": "alive" if detector_alive else "stopped",
            }

        @app.get("/metrics")
        def metrics() -> Response:
            return Response(
                content=generate_latest(self.metrics.registry),
                media_type=CONTENT_TYPE_LATEST,
            )

        @app.websocket("/ws/detections")
        async def detections(websocket: WebSocket) -> None:
            await websocket.accept()
            try:
                async for payload in self.detection_broadcaster.stream():
                    await websocket.send_json(payload)
            except WebSocketDisconnect:
                logger.debug("WebSocket client disconnected")

        if self.jsmpeg_hub is not None:

            @app.websocket("/live/jsmpeg/{camera_name}")
            async def jsmpeg_live(websocket: WebSocket, camera_name: str) -> None:
                if camera_name != self.jsmpeg_hub.camera_name:
                    await websocket.close(code=1008, reason="unknown camera")
                    return

                await websocket.accept()
                logger.info("JSMpeg client connected via API for %s", camera_name)
                try:
                    async for chunk in self.jsmpeg_hub.stream():
                        await websocket.send_bytes(chunk)
                except WebSocketDisconnect:
                    logger.debug("JSMpeg client disconnected")

    def _register_client(self, app: FastAPI) -> None:
        api_host = self.api_client_host or "127.0.0.1"
        api_port = self.api_port or 8000
        jsmpeg_ws_url = self.jsmpeg_ws_url or (
            f"ws://{api_host}:{api_port}/live/jsmpeg/test"
        )

        @app.get("/config.js")
        def config_js() -> Response:
            body = "\n".join(
                [
                    f'window.STREAM_API_HOST = "{api_host}:{api_port}";',
                    f'window.JSMPEG_WS_URL = "{jsmpeg_ws_url}";',
                    'window.STREAM_HTTP_PROTOCOL = "http";',
                ]
            )
            return Response(
                content=body + "\n",
                media_type="application/javascript",
                headers={
                    "Cache-Control": "no-store, no-cache, must-revalidate",
                    "Pragma": "no-cache",
                },
            )

        app.mount(
            "/",
            StaticFiles(directory=str(self.client_dir), html=True),
            name="client",
        )

    async def run_queue_monitor(self, stop_event: asyncio.Event, interval: float = 2.0) -> None:
        while not stop_event.is_set():
            for queue in self.queue_monitors:
                depth = await asyncio.to_thread(queue.depth)
                self.metrics.update_queue_depth(queue.name, depth)
            await asyncio.sleep(interval)
