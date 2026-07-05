from __future__ import annotations

import ctypes
import logging
import signal
import subprocess
import sys
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from multiprocessing.synchronize import Event as MpEvent

logger = logging.getLogger(__name__)

_PR_SET_PDEATHSIG = 1


def install_parent_death_signal(signum: signal.Signals = signal.SIGTERM) -> None:
    """Exit when the parent process dies (Linux only)."""
    if sys.platform != "linux":
        return

    try:
        libc = ctypes.CDLL("libc.so.6", use_errno=True)
    except OSError:
        return

    result = libc.prctl(_PR_SET_PDEATHSIG, signum)
    if result != 0:
        logger.debug("prctl(PR_SET_PDEATHSIG) failed with errno %s", ctypes.get_errno())


def bootstrap_worker_process(stop_event: MpEvent) -> None:
    """Prepare a multiprocessing worker to shut down when its parent exits."""
    install_parent_death_signal()

    def _handle_shutdown(_signum, _frame) -> None:
        stop_event.set()

    signal.signal(signal.SIGTERM, _handle_shutdown)
    signal.signal(signal.SIGINT, _handle_shutdown)


def popen_child_process(*args, **kwargs) -> subprocess.Popen:
    """Start a subprocess that also exits when its immediate parent dies."""
    preexec = kwargs.pop("preexec_fn", None)

    def _preexec() -> None:
        install_parent_death_signal()
        if preexec is not None:
            preexec()

    kwargs["preexec_fn"] = _preexec
    kwargs.setdefault("start_new_session", False)
    return subprocess.Popen(*args, **kwargs)


def terminate_subprocess(
    process: subprocess.Popen | None,
    *,
    name: str = "subprocess",
    timeout: float = 2.0,
) -> None:
    if process is None or process.poll() is not None:
        return

    process.terminate()
    try:
        process.wait(timeout=timeout)
    except subprocess.TimeoutExpired:
        logger.warning("%s did not exit gracefully; killing", name)
        process.kill()
        process.wait(timeout=1)


def stop_processes(processes, *, join_timeout: float = 3.0) -> None:
    """Terminate and kill multiprocessing workers."""
    for process in processes:
        if not process.is_alive():
            continue
        process.join(timeout=join_timeout)
        if process.is_alive():
            logger.warning("Terminating %s", process.name)
            process.terminate()
            process.join(timeout=2)
        if process.is_alive():
            logger.warning("Killing %s", process.name)
            process.kill()
            process.join(timeout=1)
