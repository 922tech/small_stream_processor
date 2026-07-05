import asyncio
import atexit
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
from small_stream_processor.process_utils import stop_processes
from small_stream_processor.player import (
    CLIENT_DIR,
    DetectionBroadcaster,
    JsmpegBroadcastHub,
    JsmpegCamera,
    JsmpegWebSocketServer,
    StaticServer,
)

logger = logging.getLogger(__name__)


class Supervisor:
    """Wires pipeline workers, live streaming, and the API server."""

    def __init__(self, config: StreamConfig) -> None:
        self.config = config
        self.stop_event = Event()
        self._stopped = False
        self.metrics = StreamMetrics()
        self.pipeline: PipelineResources = build_pipeline(config, self.stop_event)
        self.detection_broadcaster = DetectionBroadcaster(
            input_queue=self.pipeline.detection_results_queue,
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
            frame_buffer=self.pipeline.frame_buffer,
            hub=self.jsmpeg_hub,
            stop_event=self.stop_event,
        )
        self.api = ApiServer(
            detection_broadcaster=self.detection_broadcaster,
            metrics=self.metrics,
            pipeline=self.pipeline,
            queue_monitors=[
                self.pipeline.motion_queue,
                self.pipeline.detection_queue,
                self.pipeline.detection_results_queue,
                self.pipeline.preview_queue,
            ],
            jsmpeg_hub=self.jsmpeg_hub,
            client_dir=CLIENT_DIR,
            api_client_host=config.api_client_host,
            api_port=config.api_port,
            jsmpeg_ws_url=config.jsmpeg_ws_url,
        )
        self.static_server = StaticServer(
            client_dir=CLIENT_DIR,
            host=config.static_host,
            port=config.static_port,
            api_host=config.api_client_host,
            api_port=config.api_port,
            jsmpeg_ws_url=config.jsmpeg_ws_url,
        )

    def start_network(self) -> None:
        self.jsmpeg_server.start()
        self.static_server.start()

    def start_workers(self) -> None:
        self.pipeline.capture.start()
        self.pipeline.motion.start()
        self.pipeline.detector.start()
        self.jsmpeg_camera.start()
        logger.info("Capture, motion, detector, and JSMpeg output started")

    def stop(self) -> None:
        if self._stopped:
            return
        self._stopped = True
        self.stop_event.set()

        self.detection_broadcaster.stop()
        self.jsmpeg_hub.close()
        self.jsmpeg_camera.stop()
        self.jsmpeg_server.stop()
        self.static_server.stop()

        stop_processes(
            (self.pipeline.capture, self.pipeline.motion, self.pipeline.detector),
        )

        self.pipeline.frame_buffer.cleanup()
        logger.info("Pipeline stopped")

    async def shutdown_live_streams(self) -> None:
        """Unblock WebSocket handlers so uvicorn can finish shutting down."""
        self.detection_broadcaster.stop()
        self.jsmpeg_hub.close()
        await asyncio.sleep(0.05)

    def build_app(self) -> FastAPI:
        supervisor = self

        @asynccontextmanager
        async def lifespan(_app: FastAPI):
            loop = asyncio.get_running_loop()
            supervisor.detection_broadcaster.start(loop)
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
            await supervisor.shutdown_live_streams()
            supervisor.stop()

        return self.api.create_app(lifespan)

    def run(self) -> None:
        atexit.register(self.stop)
        try:
            self.start_network()
            self.start_workers()
            logger.info(
                "UI available at http://localhost:%s and http://localhost:%s",
                self.config.static_port,
                self.config.api_port,
            )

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
                self.detection_broadcaster.stop()
                self.jsmpeg_hub.close()
                server.should_exit = True

            signal.signal(signal.SIGINT, handle_signal)
            signal.signal(signal.SIGTERM, handle_signal)

            server.run()
        except OSError as exc:
            logger.error(
                "Server failed to start (%s). Check that ports %s, %s, and %s are free.",
                exc,
                self.config.static_port,
                self.config.api_port,
                self.config.jsmpeg_port,
            )
            raise
        finally:
            self.stop()


def main() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    )
    Supervisor(StreamConfig.from_env()).run()


if __name__ == "__main__":
    main()
