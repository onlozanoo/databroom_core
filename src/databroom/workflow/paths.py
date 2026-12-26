"""The names of files that a workflow gives, which can be of a disk or a computer that is not there now."""

import os
from typing import Any


def real_path(path: Any) -> str:
    """The full path without links nor ``..``. When it is of a computer of the network that does not answer it is given
    as it is written: before Python 3.12 that was an error on Windows, and a file that is not there has a name too."""
    try:
        return os.path.realpath(path)
    except (OSError, ValueError):  # the second: it cannot be a name
        return os.path.abspath(path)
