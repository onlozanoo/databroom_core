"""The file a bundle is: a ZIP that says what it holds, and that is not trusted when it comes from somewhere else.

``manifest.json`` lists every other file with its size and its SHA-256::

    {"format": "databroom-bundle", "version": 1, "kind": "workflow", "name": "…", "created_at": "…",
     "written_by": {"databroom": "…"}, "main": "workflow.json",
     "files": [{"path": "workflow.json", "role": "workflow", "bytes": 5120, "sha256": "…"}],
     "requires": [{"kind": "data", "name": "clients", "file": "clients.csv"}],
     "functions": [{"name": "clean_phone", "sha256": "…"}],
     "python": "3.11.1", "packages": [{"name": "scikit-learn", "module": "sklearn", "version": "1.5.0"}]}

What the files are is up to who writes them (``kind``): :mod:`databroom.workflow.bundles` has those of a workflow.

Nothing in a bundle is run or installed. One is refused whole when a name could end up out of its folder or hides
something, when it has anything that is not listed, when it is far larger than its file says, or when a file is not the
one that was listed. It is always taken out to a new folder, and nothing is left there when something is wrong.
"""

import errno
import hashlib
import json
import os
import re
import shutil
import stat
import struct
import time
import unicodedata
import uuid
import zipfile
import zlib
from contextlib import contextmanager
from dataclasses import asdict, dataclass, field, replace
from importlib import metadata
from pathlib import Path
from typing import Any, Callable, Collection, Dict, Iterator, List, Mapping, Optional, Sequence, Tuple, Union

from databroom.workflow.model import WorkflowError
from databroom.workflow.sources import utc

FORMAT_NAME = "databroom-bundle"
FORMAT_VERSION = 1
BUNDLE_SUFFIX = ".broomflow"
MANIFEST = "manifest.json"
MAX_MANIFEST_BYTES = 20_000_000
MAX_FILES = 20_000
MAX_PATH = 240  # characters of a name, with its folders
# A bundle that unpacks to more than this many times its size is refused, unless it is small anyway. Data does not get
# there; one that would is written without compressing it.
MAX_RATIO = 200
SMALL_BYTES = 100_000_000
_CHUNK = 1 << 20
_LEVEL = 3  # of deflate: tables take half the time of the usual one, for a few percent more
_COMPRESSED = (".parquet", ".pq", ".xlsx")  # already: doing it again only takes time
_FORBIDDEN = re.compile(r'[<>:"\\|?*\x00-\x1f\x7f]')
_RESERVED = {"con", "prn", "aux", "nul", "conin$", "conout$",
             *(f"{name}{digit}" for name in ("com", "lpt") for digit in "0123456789¹²³")}
_SHA256 = re.compile(r"[0-9a-f]{64}")
_PACKAGE = re.compile(r"[A-Za-z0-9](?:[A-Za-z0-9._-]{0,98}[A-Za-z0-9])?")
# What the standard library raises for a file that is not a ZIP, or that is damaged
_BROKEN = (zipfile.BadZipFile, zlib.error, struct.error, EOFError, ValueError, OverflowError, RuntimeError, LookupError)


@dataclass(frozen=True)
class BundleFile:
    """A file of a bundle. ``path``: its name inside, with ``/``. ``role``: what it is (``workflow``, ``data``,
    ``snapshot``, …)."""

    path: str
    role: str
    bytes: int
    sha256: str


@dataclass(frozen=True)
class BundleItem:
    """A file to put in a bundle. ``content``: its bytes, or the path of the file they are read from. ``sha256``: what
    they have to be, when it is known."""

    path: str
    role: str
    content: Union[bytes, str, "os.PathLike[str]"]
    sha256: Optional[str] = None


@dataclass(frozen=True)
class Bundle:
    """What a bundle says it holds. ``requires``: what it needs and does not have (``kind``: ``data``, ``snapshot``,
    ``component`` or ``parameter``, and its ``name``). ``functions``: the code of users it carries, by ``name`` and
    ``sha256``. ``python`` and ``packages``: what that code was used with."""

    source: str
    kind: str
    name: str
    main: str
    files: Tuple[BundleFile, ...]
    created_at: str = ""
    written_by: Dict[str, str] = field(default_factory=dict)
    requires: Tuple[Dict[str, Any], ...] = ()
    functions: Tuple[Dict[str, Any], ...] = ()
    python: Optional[str] = None
    packages: Tuple[Dict[str, Any], ...] = ()

    @property
    def size_bytes(self) -> int:
        """What its files take once they are taken out."""
        return sum(item.bytes for item in self.files)

    def read(self, path: str, max_bytes: int = MAX_MANIFEST_BYTES) -> bytes:
        """One of its files, checked, without taking it out."""
        found = next((item for item in self.files if item.path == path), None)
        if found is None:
            raise invalid(f"It has no '{path}'")
        if found.bytes > max_bytes:
            raise invalid(f"'{path}' is too large to be read at once")
        with _opened(self.source) as archive:
            return b"".join(_content(archive, found, None))

    def missing_packages(self) -> List[Dict[str, Any]]:
        """The ``packages`` that are not installed here. Nothing is imported."""
        return [item for item in self.packages if installed_version(item["name"]) is None]

    def to_dict(self) -> Dict[str, Any]:
        """The bundle as JSON data."""
        return {**asdict(self), "size_bytes": self.size_bytes}


def invalid(message: str) -> WorkflowError:
    """The bundle is damaged, or is not what its manifest says."""
    return WorkflowError("invalid_bundle", f"The bundle cannot be used: {message}")


def unsafe(message: str) -> WorkflowError:
    """The bundle has something that should not be in one."""
    return WorkflowError("unsafe_bundle", f"The bundle is refused, and nothing was taken out of it: {message}")


def installed_version(name: str) -> Optional[str]:
    """The version of a package that is installed here."""
    try:
        return metadata.version(name)
    except (metadata.PackageNotFoundError, ValueError):
        return None


# ---------------------------------------------------------------------------
# Names
# ---------------------------------------------------------------------------

def _same(path: str) -> str:
    """What a name is on a disk that does not tell capitals, or two ways to write an accent, apart."""
    return unicodedata.normalize("NFC", path).casefold()


def name_problem(path: Any) -> Optional[str]:
    """Why a name cannot be that of a file in a bundle (``None``: it can): it has to be one inside a folder on every
    system."""
    if not isinstance(path, str) or not path or len(path) > MAX_PATH:
        return f"a name has up to {MAX_PATH} characters"
    if _FORBIDDEN.search(path):
        return "it has characters that a file name cannot have"
    for part in path.split("/"):
        if part in ("", ".", ".."):
            return "it leads out of its folder"
        if part.startswith("."):
            return "it is a hidden file or folder"
        if part != part.strip() or part.endswith("."):
            return "it begins or ends with a space, or ends with a point"
        if part.split(".")[0].rstrip().casefold() in _RESERVED:
            return "it is a name that Windows keeps for itself"
    try:
        path.encode("utf-8")
    except UnicodeEncodeError:
        return "it is not a text"
    return None


def _check_names(paths: Sequence[str], error: Callable[[str], WorkflowError]) -> None:
    files, folders = set(), set()
    for path in paths:
        problem = name_problem(path)
        if problem is not None:
            raise error(f"{str(path)[:200]!r}: {problem}")
        known = _same(path)
        if known in files or known == MANIFEST:
            raise error(f"'{path}' is there twice")
        files.add(known)
        while "/" in known:
            known = known.rpartition("/")[0]
            folders.add(known)
    both = files & folders
    if both:
        raise error(f"'{sorted(both)[0]}' is both a file and a folder")


def bundle_path(folder: str, name: str, taken: Collection[str] = ()) -> str:
    """A name in ``folder`` for a file called ``name`` that is not in ``taken`` and is right on every system."""
    clean = _FORBIDDEN.sub("_", name.replace("/", "_")).strip().lstrip(".").rstrip(". ")
    stem, dot, suffix = clean.rpartition(".")
    if not dot or len(suffix) > 10:
        stem, suffix = clean, ""
    stem = stem[:100].rstrip(". ") or "file"
    if stem.split(".")[0].rstrip().casefold() in _RESERVED:
        stem = f"_{stem}"
    used, counter = {_same(path) for path in taken}, 1
    while True:
        number = f" ({counter})" if counter > 1 else ""
        path = f"{folder}/{stem}{number}{'.' if suffix else ''}{suffix}"
        if _same(path) not in used:
            return path
        counter += 1


# ---------------------------------------------------------------------------
# Writing
# ---------------------------------------------------------------------------

def _stop(cancel: Optional[Callable[[], bool]]) -> None:
    if cancel is not None and cancel():
        raise WorkflowError("cancelled", "It was cancelled")


def _add(archive: zipfile.ZipFile, item: BundleItem, compress: bool, cancel: Optional[Callable[[], bool]]
         ) -> BundleFile:
    entry = zipfile.ZipInfo(item.path, time.localtime()[:6])
    entry.compress_type = zipfile.ZIP_DEFLATED if compress and not item.path.lower().endswith(
        _COMPRESSED) else zipfile.ZIP_STORED
    entry._compresslevel = _LEVEL  # type: ignore[attr-defined]  # of an entry there is no public way to say it
    digest, size = hashlib.sha256(), 0
    if isinstance(item.content, bytes):
        chunks: Iterator[bytes] = iter([item.content])
        entry.file_size = len(item.content)
        handle = None
    else:
        handle = open(item.content, "rb")
        entry.file_size = os.fstat(handle.fileno()).st_size
        chunks = iter(lambda: handle.read(_CHUNK), b"")
    try:
        with archive.open(entry, "w") as target:
            for chunk in chunks:
                _stop(cancel)
                digest.update(chunk)
                size += len(chunk)
                target.write(chunk)
    finally:
        if handle is not None:
            handle.close()
    if item.sha256 is not None and digest.hexdigest() != item.sha256:
        origin = item.path if isinstance(item.content, bytes) else os.fspath(item.content)
        raise WorkflowError("changed", f"'{origin}' is not the file that was recorded: it was replaced or changed")
    return BundleFile(item.path, item.role, size, digest.hexdigest())


def _too_much(unpacked: int, packed: int) -> bool:
    return unpacked > max(SMALL_BYTES, MAX_RATIO * packed)


def write_bundle(path: Any, items: Sequence[BundleItem], *, kind: str, name: str, main: str,
                 requires: Sequence[Mapping[str, Any]] = (), functions: Sequence[Mapping[str, Any]] = (),
                 python: Optional[str] = None, packages: Sequence[Mapping[str, Any]] = (),
                 written_by: Optional[Mapping[str, str]] = None, overwrite: bool = False,
                 cancel: Optional[Callable[[], bool]] = None) -> Bundle:
    """
    Write a bundle of any kind (:func:`bundle_workflow` writes that of a workflow). It is written apart and then moved
    into place, so a failure leaves the file there was.

    Args:
        path: the file, which ends in ``.broomflow``.
        items: its files (:class:`BundleItem`).
        kind: what it holds, for who opens it. ``"workflow"`` is the one that Databroom reads by itself.
        main: the file to start with.
        requires, functions, python, packages: what is noted in it (see :class:`Bundle`).
        written_by: versions of other programs, besides that of databroom.
        cancel: called now and then; true gives it up (``cancelled``).

    Raises:
        WorkflowError: ``invalid_target``, ``file_exists``, ``protected_path`` (it is one of the files that go in it),
            ``invalid_request`` (a wrong name), ``changed`` (a file is not the one its ``sha256`` says) or
            ``cancelled``.
        OSError: a file cannot be read, or the bundle cannot be written.
    """
    target = Path(path)
    if target.suffix.lower() != BUNDLE_SUFFIX or not target.parent.is_dir() or target.is_dir():
        raise WorkflowError("invalid_target", f"'{target}': give a {BUNDLE_SUFFIX} file in a folder that exists")
    if target.exists() and not overwrite:
        raise WorkflowError("file_exists", f"'{target}' already exists")
    if target.exists() and any(not isinstance(item.content, bytes) and os.path.exists(item.content)
                               and os.path.samefile(item.content, target) for item in items):
        raise WorkflowError("protected_path", f"The bundle cannot take the place of '{target}': it goes in it")
    _check_names([item.path for item in items], lambda message: WorkflowError("invalid_request", message))
    if main not in [item.path for item in items]:
        raise WorkflowError("invalid_request", f"'main' is one of the files of the bundle, and '{main}' is not")
    about = {"created_at": utc(time.time()),
             "written_by": {"databroom": installed_version("databroom") or "", **(written_by or {})},
             "requires": [dict(item) for item in requires], "functions": [dict(item) for item in functions],
             "python": python, "packages": [dict(item) for item in packages]}
    temporary = target.with_name(f".{uuid.uuid4().hex}.tmp")
    try:
        for compress in (True, False):  # what would look like a trap when it is opened is not compressed
            with zipfile.ZipFile(temporary, "w", allowZip64=True) as archive:
                files = [_add(archive, item, compress, cancel) for item in items]
                manifest = {"format": FORMAT_NAME, "version": FORMAT_VERSION, "kind": kind, "name": name, "main": main,
                            **about, "files": [asdict(item) for item in files]}
                text = json.dumps(manifest, indent=2, ensure_ascii=False, allow_nan=False) + "\n"
                archive.writestr(MANIFEST, text.encode("utf-8"), zipfile.ZIP_DEFLATED)
            if not _too_much(sum(item.bytes for item in files), temporary.stat().st_size):
                break
        found = _read(temporary)  # what cannot be opened is not left there
        os.replace(temporary, target)
    finally:
        temporary.unlink(missing_ok=True)
    return replace(found, source=str(target))


# ---------------------------------------------------------------------------
# Reading
# ---------------------------------------------------------------------------

def _is_damage(exc: BaseException) -> bool:
    """Whether an error is of what the file holds, and not of the disk: a ZIP can say that something is before its
    beginning, and looking there is an "invalid argument"."""
    return not isinstance(exc, OSError) or exc.errno == errno.EINVAL


@contextmanager
def _opened(path: Any) -> Iterator[zipfile.ZipFile]:
    """The ZIP of a bundle, with what the standard library says of a damaged one as an error of the bundle."""
    try:
        archive = zipfile.ZipFile(path)
    except (*_BROKEN, OSError) as exc:
        if not _is_damage(exc):
            raise
        raise WorkflowError("not_a_bundle", f"'{path}' is not a bundle, or it is damaged ({exc})") from exc
    with archive:
        try:
            yield archive
        except (*_BROKEN, OSError) as exc:
            if isinstance(exc, WorkflowError) or not _is_damage(exc):
                raise
            raise invalid(f"it is damaged ({exc})") from exc


def _check_entries(archive: zipfile.ZipFile, packed: int) -> Dict[str, zipfile.ZipInfo]:
    """The files of the ZIP, by name, once it is known that they are files and how much they take."""
    entries = archive.infolist()
    if len(entries) > MAX_FILES:
        raise unsafe(f"it has {len(entries)} files")
    for entry in entries:
        name = entry.orig_filename[:200]
        if entry.orig_filename != entry.filename:
            raise unsafe(f"{name!r}: it has characters that a file name cannot have")
        if entry.is_dir() or stat.S_IFMT(entry.external_attr >> 16) not in (0, stat.S_IFREG):
            raise unsafe(f"{name!r} is not a file")
        if entry.flag_bits & 0x1:
            raise unsafe(f"{name!r} is encrypted")
        if entry.compress_type not in (zipfile.ZIP_STORED, zipfile.ZIP_DEFLATED):
            raise unsafe(f"{name!r} is compressed in a way that is not used here")
    if _too_much(sum(entry.file_size for entry in entries), packed):
        raise unsafe(f"it would unpack to {sum(entry.file_size for entry in entries):,} bytes, far more than its "
                     f"{packed:,}")
    found = {entry.filename: entry for entry in entries}
    if len(found) != len(entries):
        raise unsafe("it has two files with the same name")
    return found


def _content(archive: zipfile.ZipFile, file: BundleFile, cancel: Optional[Callable[[], bool]]) -> Iterator[bytes]:
    """The bytes of a file, piece by piece. It fails at the end when they are not the ones listed."""
    digest, size = hashlib.sha256(), 0
    with archive.open(file.path) as handle:
        while True:
            _stop(cancel)
            chunk = handle.read(_CHUNK)
            if not chunk:
                break
            size += len(chunk)
            if size > file.bytes:
                break
            digest.update(chunk)
            yield chunk
    if size != file.bytes or digest.hexdigest() != file.sha256:
        raise invalid(f"'{file.path}' is not the file that its manifest lists")


def _text(value: Any) -> bool:
    return isinstance(value, str) and bool(value.strip())


def _noted(document: Mapping[str, Any], key: str) -> Tuple[Dict[str, Any], ...]:
    """A list of what the bundle notes: objects with a ``name``."""
    items = document.get(key, [])
    if not isinstance(items, list) or not all(isinstance(item, dict) and _text(item.get("name")) for item in items):
        raise invalid(f"'{key}' of its manifest is a list of objects with a 'name'")
    return tuple(items)


def _listed(files: Any) -> Tuple[BundleFile, ...]:
    if not isinstance(files, list):
        raise invalid("'files' of its manifest is a list")
    found = []
    for item in files:
        about = item if isinstance(item, dict) else {}
        path, role, size, sha256 = (about.get(key) for key in ("path", "role", "bytes", "sha256"))
        if not isinstance(path, str) or not isinstance(role, str) or not isinstance(size, int) \
                or isinstance(size, bool) or size < 0 or not isinstance(sha256, str) or not _SHA256.fullmatch(sha256):
            raise invalid("every file of its manifest has a 'path', a 'role', its 'bytes' and its 'sha256'")
        found.append(BundleFile(path, role, size, sha256))
    return tuple(found)


def _manifest(archive: zipfile.ZipFile, path: Any) -> Dict[str, Any]:
    try:
        entry = archive.getinfo(MANIFEST)
    except KeyError:
        raise WorkflowError("not_a_bundle", f"'{path}' is not a bundle: it has no {MANIFEST}") from None
    if entry.file_size > MAX_MANIFEST_BYTES:
        raise unsafe("its manifest is too large")
    try:
        document = json.loads(archive.read(entry).decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError, RecursionError) as exc:
        raise invalid(f"its manifest cannot be read ({exc})") from exc
    if not isinstance(document, dict) or document.get("format") != FORMAT_NAME:
        raise WorkflowError("not_a_bundle", f"'{path}' is not a bundle: its {MANIFEST} is not of the format "
                                            f"'{FORMAT_NAME}'")
    version = document.get("version")
    if not isinstance(version, int) or isinstance(version, bool) or version < 1:
        raise invalid("'version' of its manifest is a positive integer")
    if version > FORMAT_VERSION:
        raise WorkflowError("unsupported_version", f"The version {version} of the bundle is newer than this databroom "
                                                   f"reads ({FORMAT_VERSION}): update it to open the bundle")
    return document


def _read(path: Any) -> Bundle:
    with _opened(path) as archive:
        entries = _check_entries(archive, os.path.getsize(path))
        document = _manifest(archive, path)
        files = _listed(document.get("files"))
        _check_names([item.path for item in files], unsafe)
        there, listed = set(entries) - {MANIFEST}, {item.path for item in files}
        for extra in sorted(there - listed):
            raise unsafe(f"{extra[:200]!r} is not in its manifest")
        for lost in sorted(listed - there):
            raise invalid(f"'{lost}' is missing")
        for item in files:
            if entries[item.path].file_size != item.bytes:
                raise invalid(f"'{item.path}' does not have the size that its manifest says")
    if not all(_text(document.get(key)) for key in ("kind", "name", "main")) or document["main"] not in listed:
        raise invalid("its manifest has a 'kind', a 'name' and the 'main' of its files")
    written_by, python = document.get("written_by"), document.get("python")
    packages = tuple({"name": item["name"], **{key: item[key] if isinstance(item.get(key), str) else None
                                               for key in ("module", "version")}}
                     for item in _noted(document, "packages") if _PACKAGE.fullmatch(item["name"]))
    return Bundle(
        source=str(path), kind=document["kind"], name=document["name"], main=document["main"], files=files,
        created_at=document["created_at"] if isinstance(document.get("created_at"), str) else "",
        written_by={key: value for key, value in written_by.items() if isinstance(value, str)}
        if isinstance(written_by, dict) else {},
        requires=_noted(document, "requires"), functions=_noted(document, "functions"),
        python=python if isinstance(python, str) else None, packages=packages)


def _take_out(bundle: Bundle, folder: Any, cancel: Optional[Callable[[], bool]]) -> None:
    """Write the files of a bundle that was read into ``folder``, which is new or empty. ``main`` goes last."""
    target = Path(folder)
    if target.exists() and (not target.is_dir() or any(target.iterdir())):
        raise WorkflowError("file_exists", f"'{target}' is not empty: choose a new folder")
    made: List[Path] = []  # folders, to leave nothing behind
    written: List[Path] = []

    def make(directory: Path) -> None:
        missing = []
        while not directory.is_dir():
            missing.append(directory)
            directory = directory.parent
        for each in reversed(missing):
            each.mkdir()
            made.append(each)

    try:
        make(target)
        if bundle.size_bytes > shutil.disk_usage(target).free:
            raise OSError(errno.ENOSPC, f"There is no room for the {bundle.size_bytes:,} bytes of the bundle",
                          str(target))
        with _opened(bundle.source) as archive:
            _check_entries(archive, os.path.getsize(bundle.source))
            for file in sorted(bundle.files, key=lambda item: item.path == bundle.main):
                place = target.joinpath(*file.path.split("/"))
                make(place.parent)
                with open(place, "xb") as handle:
                    written.append(place)
                    for chunk in _content(archive, file, cancel):
                        handle.write(chunk)
    except BaseException:
        for place in written:
            try:
                place.unlink(missing_ok=True)
            except OSError:
                pass
        for directory in reversed(made):
            try:
                directory.rmdir()
            except OSError:  # someone else put something there
                pass
        raise
