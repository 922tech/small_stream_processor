import logging
import signal
from multiprocessing import Event

from small_stream_processor.capture_process import CaptureProcess
from small_stream_processor.config import StreamConfig
from small_stream_processor.frame import FrameBufferManager, FrameQueue
from small_stream_processor.process_utils import stop_processes
from small_stream_processor.stream_reader import StreamReader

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

    frame_buffer = FrameBufferManager(
        camera_name=config.camera_name,
        width=config.frame_width,
        height=config.frame_height,
        channels=config.channels,
        slot_count=config.shm_slot_count,
    )
    output_queue = FrameQueue(
        name=config.motion_queue,
        redis_url=config.redis_url,
        max_len=config.shm_slot_count * 2,
    )
    stream_reader = StreamReader(
        rtsp_url=config.rtsp_url,
        width=config.frame_width,
        height=config.frame_height,
        frame_size_bytes=config.frame_size_bytes,
        target_fps=config.target_fps,
    )

    capture = CaptureProcess(
        stream_reader=stream_reader,
        frame_buffer=frame_buffer,
        output_queue=output_queue,
        stop_event=stop_event,
    )

    capture.start()
    logger.info("Capture running. Press Ctrl+C to stop.")

    try:
        capture.join()
    finally:
        stop_event.set()
        stop_processes((capture,))
        frame_buffer.cleanup()


if __name__ == "__main__":
    main()
