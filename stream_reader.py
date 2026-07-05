import logging
import select
import subprocess
from typing import IO

logger = logging.getLogger(__name__)


class StreamReader:
    """Reads fixed-size RGB frames from an RTSP stream via ffmpeg."""

    def __init__(
        self,
        rtsp_url: str,
        width: int,
        height: int,
        frame_size_bytes: int,
        target_fps: int = 8,
        ffmpeg_path: str = "ffmpeg",
        read_timeout: float = 0.5,
    ) -> None:
        self.rtsp_url = rtsp_url
        self.width = width
        self.height = height
        self.frame_size = frame_size_bytes
        self.target_fps = target_fps
        self.ffmpeg_path = ffmpeg_path
        self.read_timeout = read_timeout
        self._process: subprocess.Popen[bytes] | None = None

    def start(self) -> None:
        if self._process is not None and self._process.poll() is None:
            return

        command = self.build_command()
        logger.info("Starting ffmpeg for %s", self.rtsp_url)
        self._process = subprocess.Popen(
            command,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            stdin=subprocess.DEVNULL,
            bufsize=self.frame_size * 10,
            start_new_session=True,
        )

    def build_command(self) -> list[str]:
        return [
            self.ffmpeg_path,
            "-hide_banner",
            "-loglevel",
            "warning",
            "-rtsp_transport",
            "tcp",
            "-i",
            self.rtsp_url,
            "-an",
            "-vf",
            f"scale={self.width}:{self.height},fps={self.target_fps}",
            "-f",
            "rawvideo",
            "-pix_fmt",
            "rgb24",
            "-",
        ]

    def read_frame(self) -> bytes | None:
        stdout = self._stdout
        if stdout is None:
            return None

        readable, _, _ = select.select([stdout], [], [], self.read_timeout)
        if not readable:
            return None

        buffer = bytearray()
        while len(buffer) < self.frame_size:
            chunk = stdout.read(self.frame_size - len(buffer))
            if not chunk:
                return None
            buffer.extend(chunk)

        return bytes(buffer)

    def poll_exited(self) -> bool:
        return self._process is not None and self._process.poll() is not None

    def read_stderr(self) -> str:
        if self._process is None or self._process.stderr is None:
            return ""

        return self._process.stderr.read().decode("utf-8", errors="replace")

    def stop(self) -> None:
        if self._process is None:
            return

        if self._process.poll() is None:
            if self._process.stdout is not None:
                self._process.stdout.close()
            if self._process.stderr is not None:
                self._process.stderr.close()
            self._process.terminate()
            try:
                self._process.wait(timeout=2)
            except subprocess.TimeoutExpired:
                logger.warning("ffmpeg did not exit gracefully; killing")
                self._process.kill()
                self._process.wait(timeout=1)

        self._process = None

    @property
    def _stdout(self) -> IO[bytes] | None:
        if self._process is None:
            return None
        return self._process.stdout

    def __getstate__(self) -> dict:
        return {
            "rtsp_url": self.rtsp_url,
            "width": self.width,
            "height": self.height,
            "frame_size": self.frame_size,
            "target_fps": self.target_fps,
            "ffmpeg_path": self.ffmpeg_path,
            "read_timeout": self.read_timeout,
        }

    def __setstate__(self, state: dict) -> None:
        self.rtsp_url = state["rtsp_url"]
        self.width = state["width"]
        self.height = state["height"]
        self.frame_size = state["frame_size"]
        self.target_fps = state["target_fps"]
        self.ffmpeg_path = state["ffmpeg_path"]
        self.read_timeout = state.get("read_timeout", 0.5)
        self._process = None
