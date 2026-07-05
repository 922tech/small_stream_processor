import logging
import signal
import time
from multiprocessing import Event

from small_stream_processor.config import StreamConfig
from small_stream_processor.detectors import DetectionResult
from small_stream_processor.pipeline import build_pipeline

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger(__name__)


def main() -> None:
    config = StreamConfig()
    stop_event = Event()

    def handle_signal(_signum, _frame) -> None:
        logger.info("Shutdown requested")
        stop_event.set()

    signal.signal(signal.SIGINT, handle_signal)
    signal.signal(signal.SIGTERM, handle_signal)

    pipeline = build_pipeline(config, stop_event)

    pipeline.capture.start()
    pipeline.motion.start()
    pipeline.detector.start()
    logger.info("Pipeline running (capture + motion + detector). Press Ctrl+C to stop.")

    try:
        while not stop_event.is_set():
            if (
                not pipeline.capture.is_alive()
                or not pipeline.motion.is_alive()
                or not pipeline.detector.is_alive()
            ):
                logger.error("A pipeline process exited unexpectedly")
                stop_event.set()
                break

            result_data = pipeline.player_queue.get_data(timeout=1.0)
            if result_data is not None:
                result = DetectionResult.from_dict(result_data)
                logger.info(
                    "frame=%s detections=%s latency=%.1fms",
                    result.frame_id,
                    len(result.detections),
                    result.inference_latency_ms,
                )

            time.sleep(0.01)
    finally:
        stop_event.set()
        for process in (pipeline.capture, pipeline.motion, pipeline.detector):
            process.join(timeout=10)
            if process.is_alive():
                logger.warning("Process %s did not stop cleanly", process.name)
                process.terminate()
                process.join(timeout=5)
        pipeline.frame_buffer.cleanup()


if __name__ == "__main__":
    main()
