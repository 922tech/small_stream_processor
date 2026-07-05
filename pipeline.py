from dataclasses import dataclass
from multiprocessing import Event

from small_stream_processor.capture_process import CaptureProcess
from small_stream_processor.config import StreamConfig
from small_stream_processor.detectors import MotionDetector, ObjectDetector
from small_stream_processor.frame import FrameBufferManager, FrameQueue
from small_stream_processor.stream_reader import StreamReader


@dataclass
class PipelineResources:
    capture: CaptureProcess
    motion: MotionDetector
    detector: ObjectDetector
    frame_buffer: FrameBufferManager
    motion_queue: FrameQueue
    detection_queue: FrameQueue
    detection_results_queue: FrameQueue
    preview_queue: FrameQueue


def build_pipeline(config: StreamConfig, stop_event: Event) -> PipelineResources:
    frame_buffer = FrameBufferManager(
        camera_name=config.camera_name,
        width=config.frame_width,
        height=config.frame_height,
        channels=config.channels,
        slot_count=config.shm_slot_count,
    )
    motion_queue = FrameQueue(
        name=config.motion_queue,
        redis_url=config.redis_url,
        max_len=config.shm_slot_count * 2,
    )
    detection_queue = FrameQueue(
        name=config.detection_queue,
        redis_url=config.redis_url,
        max_len=config.shm_slot_count * 2,
    )
    detection_results_queue = FrameQueue(
        name=config.detection_results_queue,
        redis_url=config.redis_url,
        max_len=config.shm_slot_count * 2,
    )
    preview_queue = FrameQueue(
        name=config.preview_queue,
        redis_url=config.redis_url,
        max_len=2,
    )
    stream_reader = StreamReader(
        rtsp_url=config.rtsp_url,
        width=config.frame_width,
        height=config.frame_height,
        frame_size_bytes=config.frame_size_bytes,
        target_fps=config.target_fps,
    )

    if not motion_queue.ping():
        frame_buffer.cleanup()
        raise RuntimeError(f"Could not connect to Redis at {config.redis_url}")

    capture = CaptureProcess(
        stream_reader=stream_reader,
        frame_buffer=frame_buffer,
        output_queue=motion_queue,
        stop_event=stop_event,
        preview_queue=preview_queue,
    )
    motion = MotionDetector(
        frame_buffer=frame_buffer,
        input_queue=motion_queue,
        output_queue=detection_queue,
        stop_event=stop_event,
        threshold=config.motion_threshold,
    )
    detector = ObjectDetector(
        frame_buffer=frame_buffer,
        input_queue=detection_queue,
        output_queue=detection_results_queue,
        stop_event=stop_event,
    )
    return PipelineResources(
        capture=capture,
        motion=motion,
        detector=detector,
        frame_buffer=frame_buffer,
        motion_queue=motion_queue,
        detection_queue=detection_queue,
        detection_results_queue=detection_results_queue,
        preview_queue=preview_queue,
    )
