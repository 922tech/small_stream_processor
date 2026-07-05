import asyncio
import logging
import signal
from contextlib import asynccontextmanager
from multiprocessing import Event

import uvicorn
from fastapi import FastAPI

from small_stream_processor.api import ApiServer
from small_stream_processor.config import StreamConfig
from small_stream_processor.metrics import StreamMetrics
from small_stream_processor.pipeline import PipelineResources, build_pipeline
from small_stream_processor.player import (
    CLIENT_DIR,
    JsmpegBroadcastHub,
    JsmpegCamera,
    JsmpegWebSocketServer,
    Player,
    StaticServer,
)

logger = logging.getLogger(__name__)


class Supervisor:
    """Wires pipeline workers, live player, and the API server."""

    def __init__(self, config: StreamConfig) -> None:
        self.config = config
        self.stop_event = Event()
        self._stopped = False
        self.metrics = StreamMetrics()
        self.pipeline: PipelineResources = build_pipeline(config, self.stop_event)
        self.player = Player(
            input_queue=self.pipeline.player_queue,
            metrics=self.metrics,
            stop_event=self.stop_event,
        )
        self.jsmpeg_hub = JsmpegBroadcastHub(config.camera_name)
        self.jsmpeg_server = JsmpegWebSocketServer(
            host=config.jsmpeg_host,
            port=config.jsmpeg_port,
            camera_name=config.camera_name,
            hub=self.jsmpeg_hub,
        )
        self.jsmpeg_camera = JsmpegCamera(
            config=config,
            frame_queue=self.pipeline.preview_queue,
            hub=self.jsmpeg_hub,
            stop_event=self.stop_event,
        )
        self.api = ApiServer(
            player=self.player,
            metrics=self.metrics,
            pipeline=self.pipeline,
            queue_monitors=[
                self.pipeline.motion_queue,
                self.pipeline.detection_queue,
                self.pipeline.player_queue,
            ],
            jsmpeg_hub=self.jsmpeg_hub,
        )
        self.static_server = StaticServer(
            client_dir=CLIENT_DIR,
            host=config.static_host,
            port=config.static_port,
            api_host=config.api_client_host,
            api_port=config.api_port,
            jsmpeg_ws_url=config.jsmpeg_ws_url,
        )

    def start_workers(self) -> None:
        self.pipeline.capture.start()
        self.pipeline.motion.start()
        self.pipeline.detector.start()
        self.jsmpeg_server.start()
        self.jsmpeg_camera.start()
        logger.info("Capture, motion, detector, and JSMpeg output started")

    def stop(self) -> None:
        if self._stopped:
            return
        self._stopped = True
        self.stop_event.set()

        self.player.stop()
        self.jsmpeg_camera.stop()
        self.jsmpeg_hub.close()
        self.jsmpeg_server.stop()
        self.static_server.stop()

        for process in (self.pipeline.capture, self.pipeline.motion, self.pipeline.detector):
            process.join(timeout=3)
            if process.is_alive():
                logger.warning("Terminating %s", process.name)
                process.terminate()
                process.join(timeout=2)
            if process.is_alive():
                logger.warning("Killing %s", process.name)
                process.kill()
                process.join(timeout=1)

        self.pipeline.frame_buffer.cleanup()
        logger.info("Pipeline stopped")

    def build_app(self) -> FastAPI:
        supervisor = self

        @asynccontextmanager
        async def lifespan(_app: FastAPI):
            loop = asyncio.get_running_loop()
            supervisor.player.start(loop)
            monitor_stop = asyncio.Event()
            monitor_task = asyncio.create_task(
                supervisor.api.run_queue_monitor(monitor_stop, interval=2.0)
            )
            yield
            monitor_stop.set()
            monitor_task.cancel()
            try:
                await monitor_task
            except asyncio.CancelledError:
                pass
            supervisor.stop()

        return self.api.create_app(lifespan)

    def run(self) -> None:
        self.start_workers()
        self.static_server.start()

        config = uvicorn.Config(
            self.build_app(),
            host=self.config.api_host,
            port=self.config.api_port,
            log_level="info",
            ws="websockets",
        )
        server = uvicorn.Server(config)

        def handle_signal(_signum, _frame) -> None:
            logger.info("Shutdown requested")
            server.should_exit = True

        signal.signal(signal.SIGINT, handle_signal)
        signal.signal(signal.SIGTERM, handle_signal)

        try:
            server.run()
        finally:
            self.stop()


def main() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    )
    Supervisor(StreamConfig()).run()


if __name__ == "__main__":
    main()
