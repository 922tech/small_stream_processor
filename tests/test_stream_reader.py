import unittest

from small_stream_processor.config import StreamConfig
from small_stream_processor.stream_reader import StreamReader


class StreamReaderTest(unittest.TestCase):
    def test_build_command(self) -> None:
        config = StreamConfig()
        reader = StreamReader(
            rtsp_url=config.rtsp_url,
            width=config.frame_width,
            height=config.frame_height,
            frame_size_bytes=config.frame_size_bytes,
            target_fps=config.target_fps,
        )

        command = reader.build_command()

        self.assertEqual(command[0], "ffmpeg")
        self.assertIn("-rtsp_transport", command)
        self.assertIn("tcp", command)
        self.assertIn(config.rtsp_url, command)
        self.assertIn(
            f"scale={config.frame_width}:{config.frame_height},fps={config.target_fps}",
            command,
        )
        self.assertIn("rgb24", command)


if __name__ == "__main__":
    unittest.main()
