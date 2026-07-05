from __future__ import annotations

import logging
import queue
import select
import subprocess as sp
import threading

from multiprocessing import Queue
from multiprocessing.synchronize import Event as MpEvent

from small_stream_processor.config import StreamConfig
from small_stream_processor.player.jsmpeg.hub import JsmpegBroadcastHub

logger = logging.getLogger(__name__)


class PipeMpegConverter:
    """Encodes raw RGB frames from stdin into MPEG-TS chunks for JSMpeg."""

    def __init__(
        self,
        width: int,
        height: int,
        target_fps: int,
        quality: int,
        ffmpeg_path: str = "ffmpeg",
        read_timeout: float = 0.5,
    ) -> None:
        self.width = width
        self.height = height
        self.target_fps = target_fps
        self.quality = quality
        self.ffmpeg_path = ffmpeg_path
        self.read_timeout = read_timeout
        self.process: sp.Popen[bytes] | None = None

    def start(self) -> None:
        if self.process is not None and self.process.poll() is None:
            return

        command = self.build_command()
        logger.info("Starting JSMpeg pipe encoder (%sx%s @ %sfps)", self.width, self.height, self.target_fps)
        self.process = sp.Popen(
            command,
            stdout=sp.PIPE,
            stderr=sp.DEVNULL,
            stdin=sp.PIPE,
            start_new_session=True,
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
            str(self.target_fps),
            "-i",
            "pipe:",
            "-threads",
            "1",
            "-f",
            "mpegts",
            "-codec:v",
            "mpeg1video",
            "-bf",
            "0",
            "-q",
            str(self.quality),
            "-r",
            "25",
            "pipe:",
        ]

    def write(self, frame: bytes) -> None:
        if self.process is None or self.process.stdin is None:
            return

        try:
            self.process.stdin.write(frame)
            self.process.stdin.flush()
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

        if self.process.poll() is None:
            if self.process.stdin is not None:
                try:
                    self.process.stdin.close()
                except OSError:
                    pass
            if self.process.stdout is not None:
                self.process.stdout.close()
            self.process.terminate()
            try:
                self.process.wait(timeout=2)
            except sp.TimeoutExpired:
                logger.warning("JSMpeg ffmpeg did not exit gracefully; killing")
                self.process.kill()
                self.process.wait(timeout=1)

        self.process = None


class FeedThread(threading.Thread):
    """Pulls captured frames and feeds the pipe encoder."""

    def __init__(
        self,
        camera_name: str,
        frame_queue: Queue,
        converter: PipeMpegConverter,
        stop_event: MpEvent,
    ) -> None:
        super().__init__(name=f"jsmpeg-feed:{camera_name}", daemon=True)
        self.camera_name = camera_name
        self.frame_queue = frame_queue
        self.converter = converter
        self.stop_event = stop_event

    def run(self) -> None:
        while not self.stop_event.is_set():
            if self.converter.poll() is not None:
                logger.warning("JSMpeg encoder exited for %s; restarting", self.camera_name)
                self.converter.stop()
                self.converter.start()

            try:
                frame = self.frame_queue.get(timeout=0.5)
            except queue.Empty:
                continue

            self.converter.write(frame)


class BroadcastThread(threading.Thread):
    """Reads encoded MPEG-TS chunks and pushes them to websocket clients."""

    def __init__(
        self,
        camera_name: str,
        converter: PipeMpegConverter,
        hub: JsmpegBroadcastHub,
        stop_event: MpEvent,
    ) -> None:
        super().__init__(name=f"jsmpeg-broadcast:{camera_name}", daemon=True)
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
        frame_queue: Queue,
        hub: JsmpegBroadcastHub,
        stop_event: MpEvent,
    ) -> None:
        self.config = config
        self.converter = PipeMpegConverter(
            width=config.frame_width,
            height=config.frame_height,
            target_fps=config.target_fps,
            quality=config.jsmpeg_quality,
        )
        self.feeder = FeedThread(
            config.camera_name,
            frame_queue,
            self.converter,
            stop_event,
        )
        self.broadcaster = BroadcastThread(
            config.camera_name,
            self.converter,
            hub,
            stop_event,
        )

    def start(self) -> None:
        self.converter.start()
        self.feeder.start()
        self.broadcaster.start()
        logger.info("JSMpeg camera started for %s", self.config.camera_name)

    def stop(self) -> None:
        self.converter.stop()
        for thread in (self.feeder, self.broadcaster):
            if thread.is_alive():
                thread.join(timeout=3)
