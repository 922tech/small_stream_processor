from __future__ import annotations

import logging
import select
import subprocess as sp
import threading
import time

from multiprocessing.synchronize import Event as MpEvent

from small_stream_processor.config import StreamConfig
from small_stream_processor.frame import FrameBufferManager, FrameQueue
from small_stream_processor.player.jsmpeg.hub import JsmpegBroadcastHub
from small_stream_processor.process_utils import popen_child_process, terminate_subprocess

logger = logging.getLogger(__name__)


class PipeMpegConverter:
    """Encodes raw RGB frames from stdin into MPEG-TS chunks for JSMpeg."""

    def __init__(
        self,
        width: int,
        height: int,
        output_fps: int,
        quality: int,
        ffmpeg_path: str = "ffmpeg",
        read_timeout: float = 0.5,
    ) -> None:
        self.width = width
        self.height = height
        self.output_fps = output_fps
        self.quality = quality
        self.ffmpeg_path = ffmpeg_path
        self.read_timeout = read_timeout
        self.process: sp.Popen[bytes] | None = None

    def start(self) -> None:
        if self.process is not None and self.process.poll() is None:
            return

        command = self.build_command()
        logger.info(
            "Starting JSMpeg pipe encoder (%sx%s @ %sfps)",
            self.width,
            self.height,
            self.output_fps,
        )
        self.process = popen_child_process(
            command,
            stdout=sp.PIPE,
            stderr=sp.DEVNULL,
            stdin=sp.PIPE,
        )

    def build_command(self) -> list[str]:
        return [
            self.ffmpeg_path,
            "-hide_banner",
            "-loglevel",
            "warning",
            "-threads",
            "1",
            "-f",
            "rawvideo",
            "-pix_fmt",
            "rgb24",
            "-video_size",
            f"{self.width}x{self.height}",
            "-framerate",
            str(self.output_fps),
            "-i",
            "pipe:",
            "-threads",
            "1",
            "-f",
            "mpegts",
            "-s",
            f"{self.width}x{self.height}",
            "-codec:v",
            "mpeg1video",
            "-bf",
            "0",
            "-q",
            str(self.quality),
            "-r",
            str(self.output_fps),
            "-flush_packets",
            "1",
            "pipe:",
        ]

    def write(self, frame: bytes) -> None:
        if self.process is None or self.process.stdin is None:
            return

        try:
            self.process.stdin.write(frame)
        except (BrokenPipeError, ValueError):
            logger.warning("JSMpeg encoder stdin closed")

    def read(self, length: int = 65536) -> bytes | bool:
        if self.process is None or self.process.stdout is None:
            return False

        readable, _, _ = select.select([self.process.stdout], [], [], self.read_timeout)
        if not readable:
            return False

        try:
            chunk = self.process.stdout.read1(length)
        except ValueError:
            return False

        if not chunk:
            return False
        return chunk

    def poll(self) -> int | None:
        if self.process is None:
            return 0
        return self.process.poll()

    def stop(self) -> None:
        if self.process is None:
            return

        if self.process.stdin is not None:
            try:
                self.process.stdin.close()
            except OSError:
                pass
        if self.process.stdout is not None:
            self.process.stdout.close()
        terminate_subprocess(self.process, name="JSMpeg ffmpeg")
        self.process = None


class PreviewFeedThread(threading.Thread):
    """Reads preview frame addresses and feeds the pipe encoder at a steady rate."""

    def __init__(
        self,
        camera_name: str,
        frame_queue: FrameQueue,
        frame_buffer: FrameBufferManager,
        converter: PipeMpegConverter,
        stop_event: MpEvent,
    ) -> None:
        super().__init__(name=f"jsmpeg-feed:{camera_name}", daemon=True)
        self.camera_name = camera_name
        self.frame_queue = frame_queue
        self.frame_buffer = frame_buffer
        self.converter = converter
        self.stop_event = stop_event

    def run(self) -> None:
        output_fps = max(self.converter.output_fps, 1)
        frame_interval = 1.0 / output_fps
        next_frame_at = time.monotonic()
        last_frame: bytes | None = None

        while not self.stop_event.is_set():
            if self.converter.poll() is not None:
                logger.warning("JSMpeg encoder exited for %s; restarting", self.camera_name)
                self.converter.stop()
                self.converter.start()
                next_frame_at = time.monotonic()
                last_frame = None

            address = self.frame_queue.get_latest_frame()
            if address is not None:
                frame = self.frame_buffer.read_slot(address.shm_slot)
                if frame is not None:
                    last_frame = frame.tobytes()

            if last_frame is None:
                time.sleep(min(frame_interval, 0.05))
                continue

            now = time.monotonic()
            if now < next_frame_at:
                time.sleep(next_frame_at - now)
            elif now - next_frame_at > frame_interval:
                next_frame_at = now

            self.converter.write(last_frame)
            next_frame_at += frame_interval


class MpegPublishThread(threading.Thread):
    """Reads encoded MPEG-TS chunks and publishes them to websocket clients."""

    def __init__(
        self,
        camera_name: str,
        converter: PipeMpegConverter,
        hub: JsmpegBroadcastHub,
        stop_event: MpEvent,
    ) -> None:
        super().__init__(name=f"jsmpeg-publish:{camera_name}", daemon=True)
        self.camera_name = camera_name
        self.converter = converter
        self.hub = hub
        self.stop_event = stop_event

    def run(self) -> None:
        while not self.stop_event.is_set():
            if self.converter.poll() is not None:
                logger.warning(
                    "JSMpeg encoder exited for %s; restarting",
                    self.camera_name,
                )
                self.converter.stop()
                self.converter.start()

            buffer = self.converter.read(65536)
            if buffer:
                self.hub.publish(buffer)


class JsmpegCamera:
    """Live JSMpeg output fed from captured frames."""

    def __init__(
        self,
        config: StreamConfig,
        frame_queue: FrameQueue,
        frame_buffer: FrameBufferManager,
        hub: JsmpegBroadcastHub,
        stop_event: MpEvent,
    ) -> None:
        self.config = config
        self.converter = PipeMpegConverter(
            width=config.frame_width,
            height=config.frame_height,
            output_fps=config.jsmpeg_output_fps,
            quality=config.jsmpeg_quality,
        )
        self.feeder = PreviewFeedThread(
            config.camera_name,
            frame_queue,
            frame_buffer,
            self.converter,
            stop_event,
        )
        self.publisher = MpegPublishThread(
            config.camera_name,
            self.converter,
            hub,
            stop_event,
        )

    def start(self) -> None:
        self.converter.start()
        self.feeder.start()
        self.publisher.start()
        logger.info("JSMpeg camera started for %s", self.config.camera_name)

    def stop(self) -> None:
        self.converter.stop()
        for thread in (self.feeder, self.publisher):
            if thread.is_alive():
                thread.join(timeout=3)
