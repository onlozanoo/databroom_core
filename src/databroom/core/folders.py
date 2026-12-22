# databroom/core/folders.py
"""
The data files of a folder: find them, and read them together.

:func:`scan_folder` lists the files Databroom can read without opening any of
them, so an interface can show them and let the user choose.
:func:`read_folder` reads the ones found, or the ones chosen, each into its own
:class:`~databroom.core.broom.Broom`. Files of the same type share one
configuration (``options``) and any file can have its own (``file_options``)::

    found = scan_folder("sales", recursive=True)
    [file.relative_path for file in found.files]          # ['clients.xlsx', '2025/january.csv', ...]

    load = read_folder("sales", recursive=True,
                       options={"csv": {"sep": ";"}, "excel": {"sheet_name": "Data"}},
                       file_options={"2025/march.csv": {"sep": ",", "encoding": "latin-1"}})
    load.brooms["2025/march.csv"].clean_columns()
"""

import fnmatch
import os
from collections import deque
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable, Dict, Iterable, List, Optional, Union

from databroom.core import engine as eng
from databroom.core.broom import Broom
from databroom.core.debug_logger import debug_log
from databroom.core.file_io import EXTENSION_TO_TYPE, SUPPORTED_FILE_TYPES, UntrustedPickleError, detect_file_type

_HIDDEN_NAMES = (".", "~$")  # hidden files, and the lock files of workbooks open in Excel
_HIDDEN_ATTRIBUTE = 0x2  # FILE_ATTRIBUTE_HIDDEN on Windows


@dataclass(frozen=True)
class DataFile:
    """A file of a folder that Databroom can read."""

    path: str
    relative_path: str  # from the folder, with "/" in every system: what read_folder calls the file
    file_type: str  # csv, excel, json, parquet or pickle
    size_bytes: int
    modified: float  # seconds since 1970, as os.stat gives it

    @property
    def name(self) -> str:
        """The file name, without its folder."""
        return self.relative_path.rsplit("/", 1)[-1]


@dataclass
class FolderScan:
    """What :func:`scan_folder` found."""

    folder: str
    files: List[DataFile] = field(default_factory=list)
    truncated: bool = False  # it ended before going through everything (limit, stop)
    unreadable: List[str] = field(default_factory=list)  # subfolders without permission to list them


@dataclass
class FolderLoad:
    """What :func:`read_folder` read. Both dictionaries go by the relative path of the file."""

    folder: str
    brooms: Dict[str, Broom] = field(default_factory=dict)
    errors: Dict[str, Exception] = field(default_factory=dict)  # only with errors="collect"


def _existing_folder(folder: Any) -> Path:
    path = Path(folder).expanduser()
    if not path.exists():
        raise FileNotFoundError(f"Folder not found: {path}")
    if not path.is_dir():
        raise NotADirectoryError(f"Not a folder: {path}")
    return path.resolve()


def _wanted_types(file_types: Union[str, Iterable[str], None]) -> frozenset:
    if file_types is None:
        return frozenset(SUPPORTED_FILE_TYPES)
    wanted = frozenset([file_types] if isinstance(file_types, str) else file_types)
    unknown = sorted(wanted - set(SUPPORTED_FILE_TYPES))
    if unknown:
        raise ValueError(f"Unknown file types: {', '.join(unknown)}. Use: {', '.join(SUPPORTED_FILE_TYPES)}")
    return wanted


def _is_hidden(entry: os.DirEntry) -> bool:
    if entry.name.startswith(_HIDDEN_NAMES):
        return True
    return bool(getattr(entry.stat(follow_symlinks=False), "st_file_attributes", 0) & _HIDDEN_ATTRIBUTE)


def scan_folder(
    folder: Any,
    recursive: bool = False,
    file_types: Union[str, Iterable[str], None] = None,
    pattern: Optional[str] = None,
    limit: Optional[int] = None,
    stop: Optional[Callable[[], bool]] = None,
) -> FolderScan:
    """
    The files of a folder that Databroom can read, by their extension. No file is opened.

    ``recursive`` also looks in its subfolders (links to folders are not followed).
    ``file_types`` keeps only some types (``"csv"``, ``["csv", "excel"]``: csv is every
    delimited text) and ``pattern`` only some names (``"sales_*.csv"``, upper or lower
    case). Hidden files and folders are left out, and so are the lock files of workbooks
    open in Excel. The files of the folder come first, then those of each subfolder.

    A large tree can take long: the scan ends, with ``truncated``, after ``limit`` files
    or as soon as ``stop()`` is true. The folders nearest to the top are visited first.
    Subfolders that cannot be listed are in ``unreadable``.
    """
    root = _existing_folder(folder)
    wanted = _wanted_types(file_types)
    if limit is not None and limit < 0:
        raise ValueError("limit must be 0 or more")
    scan = FolderScan(folder=str(root))
    pending = deque([(root, "")])
    visited = set()  # a junction can lead back to a folder that contains it
    while pending and not scan.truncated:
        current, prefix = pending.popleft()
        real = os.path.normcase(os.path.realpath(current))
        if real in visited:
            continue
        visited.add(real)
        try:
            with os.scandir(current) as iterator:
                entries = sorted(iterator, key=lambda entry: entry.name.casefold())
        except OSError:
            if current == root:
                raise
            scan.unreadable.append(prefix.rstrip("/"))
            continue
        for entry in entries:
            if stop is not None and stop():
                scan.truncated = True
                break
            try:
                if _is_hidden(entry):
                    continue
                if entry.is_dir(follow_symlinks=False):
                    if recursive:
                        pending.append((Path(entry.path), f"{prefix}{entry.name}/"))
                    continue
                file_type = EXTENSION_TO_TYPE.get(os.path.splitext(entry.name)[1].lower())
                if file_type not in wanted or not entry.is_file():
                    continue
                if pattern and not fnmatch.fnmatchcase(entry.name.casefold(), pattern.casefold()):
                    continue
                stat = entry.stat()
            except OSError:  # deleted meanwhile, or a broken link
                continue
            if limit is not None and len(scan.files) >= limit:
                scan.truncated = True
                break
            scan.files.append(DataFile(entry.path, prefix + entry.name, file_type, stat.st_size, stat.st_mtime))
    scan.files.sort(key=lambda file: (file.relative_path.casefold().rpartition("/")[0], file.name.casefold()))
    debug_log(f"{len(scan.files)} data files in {root} (truncated: {scan.truncated})", "IO")
    return scan


def _chosen_file(root: Path, file: Any) -> DataFile:
    """A file the caller chose: a DataFile, or a path relative to the folder (or inside it)."""
    path = Path(file.path if isinstance(file, DataFile) else file)
    path = Path(os.path.normpath(path if path.is_absolute() else root / path))
    try:
        relative = path.relative_to(root).as_posix()
    except ValueError:
        raise ValueError(f"{path} is not in the folder {root}") from None
    if not path.is_file():
        raise FileNotFoundError(f"File not found: {path}")
    stat = path.stat()
    return DataFile(str(path), relative, detect_file_type(str(path)), stat.st_size, stat.st_mtime)


def _own_options(file_options: Optional[Dict[Any, Dict[str, Any]]], files: List[DataFile]) -> Dict[str, Dict[str, Any]]:
    own = {Path(name).as_posix(): dict(given) for name, given in (file_options or {}).items()}
    unknown = sorted(set(own) - {file.relative_path for file in files})
    if unknown:
        raise ValueError(f"file_options names files that are not being read: {', '.join(unknown)}")
    return own


def read_folder(
    folder: Any,
    files: Optional[Iterable[Any]] = None,
    recursive: bool = False,
    file_types: Union[str, Iterable[str], None] = None,
    pattern: Optional[str] = None,
    options: Optional[Dict[str, Dict[str, Any]]] = None,
    file_options: Optional[Dict[str, Dict[str, Any]]] = None,
    engine: Optional[str] = eng.AUTO,
    errors: str = "raise",
) -> FolderLoad:
    """
    Read the data files of a folder, each one into its own Broom.

    Without ``files``, every file :func:`scan_folder` finds with ``recursive``,
    ``file_types`` and ``pattern``. With ``files`` (relative paths, or files of a scan),
    only those.

    ``options`` is the configuration of all the files of a type:
    ``{"csv": {"sep": ";"}, "excel": {"sheet_name": "Data"}}``. ``file_options`` adds to it,
    or replaces, for one file: ``{"2025/march.csv": {"sep": ","}}``. They take what
    ``Broom.from_file`` takes: the reader's options, ``nrows``, ``take``, ``seed`` and
    ``engine`` (otherwise ``engine``). Pickle files need
    ``options={"pickle": {"trust_pickle": True}}``.

    A file that cannot be read stops the reading with an error that names it. With
    ``errors="collect"`` the others are read and the error is kept in ``errors``.
    """
    if errors not in ("raise", "collect"):
        raise ValueError("errors must be 'raise' or 'collect'")
    root = _existing_folder(folder)
    shared = dict(options or {})
    _wanted_types(shared)
    load = FolderLoad(folder=str(root))
    if files is None:
        scan = scan_folder(root, recursive, file_types, pattern)
        chosen = scan.files
        for name in scan.unreadable:
            error = PermissionError(f"The subfolder {name} cannot be listed")
            if errors == "raise":
                raise error
            load.errors[name] = error
    else:
        if recursive or file_types is not None or pattern is not None:
            raise ValueError("Give the files, or how to find them (recursive, file_types, pattern), not both")
        chosen = [_chosen_file(root, file) for file in ([files] if isinstance(files, (str, os.PathLike)) else files)]
    own = _own_options(file_options, chosen)

    for file in chosen:
        given = {"engine": engine, **shared.get(file.file_type, {}), **own.get(file.relative_path, {})}
        try:
            load.brooms[file.relative_path] = Broom.from_file(file.path, file_type=file.file_type, **given)
        except Exception as exc:  # readers fail with many exception types
            if errors == "collect":
                load.errors[file.relative_path] = exc
            elif isinstance(exc, UntrustedPickleError):  # it names the file and says what to do
                raise
            else:
                raise ValueError(f"{file.relative_path}: {exc}") from exc
    return load


# The public API (docs/public-api.md): kept through 1.x, see docs/compatibility.md
__all__ = ["DataFile", "FolderScan", "FolderLoad", "scan_folder", "read_folder"]
