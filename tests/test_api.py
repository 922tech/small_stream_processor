import unittest
from contextlib import asynccontextmanager
from multiprocessing import Event
from unittest.mock import MagicMock

from fastapi import FastAPI
from fastapi.testclient import TestClient
from prometheus_client import CollectorRegistry

from small_stream_processor.api import ApiServer
from small_stream_processor.metrics import StreamMetrics
from small_stream_processor.player import DetectionBroadcaster
from small_stream_processor.player.jsmpeg.hub import JsmpegBroadcastHub


class ApiServerTest(unittest.TestCase):
    def setUp(self) -> None:
        self.registry = CollectorRegistry()
        self.metrics = StreamMetrics(registry=self.registry)
        self.pipeline = MagicMock()
        self.pipeline.capture.is_alive.return_value = True
        self.pipeline.motion.is_alive.return_value = True
        self.pipeline.detector.is_alive.return_value = True
        self.jsmpeg_hub = JsmpegBroadcastHub("test")

        self.detection_broadcaster = DetectionBroadcaster(
            input_queue=MagicMock(),
            metrics=self.metrics,
            stop_event=Event(),
        )
        self.api = ApiServer(
            detection_broadcaster=self.detection_broadcaster,
            metrics=self.metrics,
            pipeline=self.pipeline,
            queue_monitors=[],
            jsmpeg_hub=self.jsmpeg_hub,
        )

        @asynccontextmanager
        async def lifespan(_app: FastAPI):
            yield

        self.client = TestClient(self.api.create_app(lifespan))

    def test_health_ready(self) -> None:
        response = self.client.get("/health")
        self.assertEqual(response.status_code, 200)
        body = response.json()
        self.assertEqual(body["status"], "ready")
        self.assertEqual(body["capture"], "alive")
        self.assertEqual(body["motion"], "alive")
        self.assertEqual(body["detector"], "alive")

    def test_metrics_endpoint(self) -> None:
        self.metrics.record_detection(12.5)
        self.metrics.update_queue_depth("object_detection_test", 3)

        response = self.client.get("/metrics")
        self.assertEqual(response.status_code, 200)
        body = response.text

        self.assertIn("frames_processed_total", body)
        self.assertIn("queue_depth", body)
        self.assertIn("inference_latency_seconds", body)

    def test_jsmpeg_websocket_accepts(self) -> None:
        with self.client.websocket_connect("/live/jsmpeg/test"):
            self.jsmpeg_hub.publish(b"\x00" * 188)


if __name__ == "__main__":
    unittest.main()
