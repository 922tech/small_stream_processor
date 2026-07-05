import unittest

from small_stream_processor.config import StreamConfig
from small_stream_processor.player.jsmpeg.camera import PipeMpegConverter


class PipeMpegConverterTest(unittest.TestCase):
    def test_build_command(self) -> None:
        config = StreamConfig()
        converter = PipeMpegConverter(
            width=config.frame_width,
            height=config.frame_height,
            output_fps=config.jsmpeg_output_fps,
            quality=config.jsmpeg_quality,
        )

        command = converter.build_command()

        self.assertEqual(command[0], "ffmpeg")
        self.assertIn("rawvideo", command)
        self.assertIn("rgb24", command)
        self.assertIn(f"{config.frame_width}x{config.frame_height}", command)
        self.assertIn(str(config.jsmpeg_output_fps), command)
        self.assertIn("mpegts", command)
        self.assertIn("mpeg1video", command)
        self.assertIn("-flush_packets", command)


if __name__ == "__main__":
    unittest.main()
