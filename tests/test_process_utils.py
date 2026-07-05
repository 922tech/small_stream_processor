import signal
import subprocess
import unittest
from multiprocessing import Event
from unittest.mock import MagicMock, patch

from small_stream_processor.process_utils import (
    bootstrap_worker_process,
    install_parent_death_signal,
    stop_processes,
    terminate_subprocess,
)


class ProcessUtilsTest(unittest.TestCase):
    def test_install_parent_death_signal_is_noop_off_linux(self) -> None:
        with patch("small_stream_processor.process_utils.sys.platform", "darwin"):
            install_parent_death_signal()

    @patch("small_stream_processor.process_utils.sys.platform", "linux")
    @patch("small_stream_processor.process_utils.ctypes.CDLL")
    def test_install_parent_death_signal_calls_prctl(self, mock_cdll) -> None:
        install_parent_death_signal(signal.SIGTERM)
        mock_cdll.return_value.prctl.assert_called_once()

    def test_bootstrap_worker_process_sets_stop_event_on_sigterm(self) -> None:
        stop_event = Event()
        bootstrap_worker_process(stop_event)
        handler = signal.getsignal(signal.SIGTERM)
        handler(signal.SIGTERM, None)
        self.assertTrue(stop_event.is_set())

    def test_terminate_subprocess_exits_cleanly(self) -> None:
        process = MagicMock()
        process.poll.return_value = None
        process.wait.return_value = 0

        terminate_subprocess(process, name="test")

        process.terminate.assert_called_once()
        process.kill.assert_not_called()

    def test_terminate_subprocess_kills_on_timeout(self) -> None:
        process = MagicMock()
        process.poll.return_value = None
        process.wait.side_effect = [subprocess.TimeoutExpired("ffmpeg", 2), 0]

        terminate_subprocess(process, name="test")

        process.terminate.assert_called_once()
        process.kill.assert_called_once()

    def test_stop_processes_terminates_alive_workers(self) -> None:
        process = MagicMock()
        process.is_alive.return_value = True

        stop_processes((process,), join_timeout=0)

        process.terminate.assert_called_once()
        process.kill.assert_called_once()


if __name__ == "__main__":
    unittest.main()
