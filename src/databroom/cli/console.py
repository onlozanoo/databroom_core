"""The rich console of the CLI."""

import sys
from typing import Any

from rich.console import Console


def _is_windows_console(stream: Any) -> bool:
    """Whether ``stream`` is a real Windows console. The NUL device says it is a terminal (``isatty``), but it has no
    console mode, and the console API rich uses for old consoles fails on it."""
    try:
        import ctypes
        import msvcrt

        mode = ctypes.c_uint32()
        handle = msvcrt.get_osfhandle(stream.fileno())
        return bool(ctypes.windll.kernel32.GetConsoleMode(handle, ctypes.byref(mode)))
    except Exception:  # no file descriptor (a test's capture), or no Windows API
        return False


def make_console() -> Console:
    """A rich console for standard output. On Windows, when the output is not a real console (``> NUL``, a pipe), it
    writes plain text instead of using the console API, which failed there and stopped the command."""
    console = Console()
    if sys.platform == "win32" and console.legacy_windows and not _is_windows_console(sys.stdout):
        return Console(legacy_windows=False, force_terminal=False)
    return console
