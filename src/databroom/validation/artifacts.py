"""The details of a run on disk: which rows are missing, which values are different... They can be many more than what
fits in memory or in a JSON document, so they are written by blocks and read by pages.

A store is a folder of its own:

- ``cache/<run>/``: what a run wrote. It can be deleted at any time.
- ``evidence/<run>/``: what somebody asked to keep. Emptying the cache does not touch it.
- ``staging/``: what is being written, and the working files of a comparison. A detail gets its name only when it is
  whole, so a run that is cancelled or finds no room on the disk leaves nothing that looks finished.

Details hold values of the data that was compared, as Parquet; there is no pickle.
"""

import datetime as dt
import hashlib
import os
import re
import shutil
import threading
import time
import uuid
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Any, Callable, Dict, Iterable, Iterator, List, Mapping, Optional, Sequence, Tuple, Union

import numpy as np
import polars as pl
import pyarrow as pa
import pyarrow.parquet as pq

from databroom.validation import contracts as c
from databroom.validation import semantics
from databroom.validation.adapters import open_dataset

DEFAULT_PAGE_ROWS = 200
ROW_GROUP_ROWS = 65_536
#: What is always left free on the disk: a full one stops other programs too.
MIN_FREE_BYTES = 256 * 1024 ** 2
BUFFER_BYTES = 256 * 1024  # what waits in memory for each working file
ABANDONED_SECONDS = 24 * 3600  # working files of a program that ended
FILTER_OPERATORS = (*c.OPERATORS, "in", "contains", "is_null", "not_null")

_KIND = re.compile(r"[a-z0-9_]+(\.[a-z0-9_]+)*")
_LOCATOR = re.compile(r"(cache|evidence)/([0-9a-f]{16})/([a-z0-9_.]+-[0-9a-f]{12})\.parquet")
_ROW = "\0row"  # no column has this name

Table = Union[pa.RecordBatch, pa.Table, pl.DataFrame]


def _wrong(message: str, path: str = "") -> c.ValidationError:
    return c.ValidationError("invalid_spec", message, path)


def _arrow(table: Table) -> pa.Table:
    if isinstance(table, pl.DataFrame):
        return table.to_arrow(compat_level=pl.CompatLevel.oldest())  # its texts are a copy with nothing else
    return pa.Table.from_batches([table]) if isinstance(table, pa.RecordBatch) else table


# ---------------------------------------------------------------------------
# Writing
# ---------------------------------------------------------------------------

class _Charge:
    """The bytes that one file or folder takes from the store."""

    def __init__(self, store: "ArtifactStore", limit: Optional[int]):
        self._store, self._limit = store, limit
        self.size = 0

    def expect(self, size: int) -> None:
        """Refuse to write what the disk has no room for."""
        self._store._check_room(size, self._limit)

    def grow(self, size: int) -> None:
        """What is on the disk is counted even when it goes over the limit: who asked deletes it."""
        self._store._add(size)
        self.size += size
        self._store._check_room(0, self._limit)

    def release(self, size: int) -> None:
        self._store._add(-size)
        self.size -= size

    def drop(self) -> None:
        self.release(self.size)


class ArtifactWriter:
    """Writes a detail block by block. ``finish`` gives its reference; leaving the ``with`` before deletes it."""

    def __init__(self, store: "ArtifactStore", kind: str, run_id: str, cancel: Optional[c.CancelToken],
                 disk_bytes: Optional[int]):
        self._store, self._kind, self._run = store, kind, _run_folder(run_id)
        self._cancel = cancel or c.CancelToken()
        self._charge = _Charge(store, disk_bytes)
        self._id = _new_id(kind)
        self._path = store._staging / f"{self._id}.part"
        self._writer: Optional[pq.ParquetWriter] = None
        self._sink: Any = None
        self._schema: Optional[pa.Schema] = None
        self._waiting: List[pa.Table] = []
        self._held = 0
        self._done = False
        self.rows = 0

    def __enter__(self) -> "ArtifactWriter":
        return self

    def __exit__(self, *_: Any) -> None:
        self.close()

    def close(self) -> None:
        """Delete what was written, unless it was finished."""
        if not self._done:
            self._abort()

    def write(self, table: Table) -> None:
        """More rows. All the blocks have the columns of the first one."""
        self._cancel.check()
        if self._done:
            raise _wrong("The detail is already finished")
        found = _arrow(table)
        if self._schema is None:
            self._schema = found.schema.remove_metadata()
        elif not found.schema.equals(self._schema):
            raise _wrong(f"The blocks of '{self._kind}' have different columns")
        self.rows += len(found)
        self._held += len(found)
        self._waiting.append(found)
        if self._held >= ROW_GROUP_ROWS:
            self._flush()

    def _flush(self) -> None:
        table = pa.concat_tables(self._waiting) if self._waiting else (self._schema or pa.schema([])).empty_table()
        self._waiting, self._held = [], 0
        self._charge.expect(table.nbytes)
        try:
            if self._writer is None:
                self._path.parent.mkdir(parents=True, exist_ok=True)
                self._sink = pa.OSFile(str(self._path), "wb")
                self._writer = pq.ParquetWriter(self._sink, table.schema, compression="zstd")
            self._writer.write_table(table, row_group_size=ROW_GROUP_ROWS)
            self._charge.grow(self._sink.tell() - self._charge.size)
        except OSError as exc:
            raise c.DiskFull(f"The details cannot be written: {exc}") from exc
        except (pa.ArrowException, NotImplementedError) as exc:
            raise c.ValidationError("unsupported_capability", f"The details cannot be written: {exc}") from exc

    def _close_file(self) -> None:
        writer, sink, self._writer, self._sink = self._writer, self._sink, None, None
        try:
            if writer is not None:
                writer.close()
        finally:
            if sink is not None:
                sink.close()

    def finish(self) -> c.ArtifactRef:
        """Give the detail its name, once it is whole."""
        self._cancel.check()
        if self._waiting or self._writer is None:
            self._flush()
        target = self._store._root / "cache" / self._run / f"{self._id}.parquet"
        try:
            self._close_file()
            self._charge.grow(self._path.stat().st_size - self._charge.size)
            target.parent.mkdir(parents=True, exist_ok=True)
            os.replace(self._path, target)
        except OSError as exc:
            raise c.DiskFull(f"The details cannot be written: {exc}") from exc
        self._done = True
        return c.ArtifactRef(self._id, self._kind, "parquet", self.rows, "temporary",
                             f"cache/{self._run}/{self._id}.parquet")

    def _abort(self) -> None:
        self._done = True
        self._waiting = []
        try:
            self._close_file()
        except (OSError, pa.ArrowException):  # it had no room for its end either
            pass
        _delete(self._path)
        self._charge.drop()


class Stream:
    """A working file of Arrow blocks, to write once and read as many times as needed. Small blocks wait in memory
    until they are worth writing; a few of them never get to the disk."""

    def __init__(self, path: Path, charge: _Charge, buffer_bytes: int):
        self._path, self._charge, self._buffer = path, charge, buffer_bytes
        self._writer: Any = None
        self._sink: Any = None
        self._told = 0
        self._waiting: List[pa.Table] = []
        self._held = 0
        self.rows = 0

    def write(self, table: Table) -> None:
        """More rows, that must not be a part of something larger: it would stay in memory with them."""
        found = _arrow(table)
        if len(found):
            self.rows += len(found)
            self._waiting.append(found)
            self._held += found.nbytes
            if self._held >= self._buffer:
                self._flush()

    def _flush(self) -> None:
        found = pa.concat_tables(self._waiting)
        self._waiting, self._held = [], 0
        self._charge.expect(found.nbytes)
        try:
            if self._writer is None:
                self._path.parent.mkdir(parents=True, exist_ok=True)
                self._sink = pa.OSFile(str(self._path), "wb")
                self._writer = pa.ipc.new_stream(self._sink, found.schema,
                                                 options=pa.ipc.IpcWriteOptions(compression="lz4"))
            for batch in _in_one(found).to_batches():
                self._writer.write_batch(batch)
            size = self._sink.tell()
        except OSError as exc:
            raise c.DiskFull(f"The working files cannot be written: {exc}") from exc
        self._told, grown = size, size - self._told
        self._charge.grow(grown)

    def close(self) -> None:
        """No more is written. A stream closed twice, or never written, is fine."""
        if self._writer is not None and self._waiting:
            self._flush()
        self._close_file()

    def _close_file(self) -> None:
        writer, sink, self._writer, self._sink = self._writer, self._sink, None, None
        try:
            if writer is not None:
                writer.close()
        except OSError as exc:
            raise c.DiskFull(f"The working files cannot be written: {exc}") from exc
        finally:
            if sink is not None:
                sink.close()

    def __iter__(self) -> Iterator[pa.RecordBatch]:
        self.close()
        if self._told:
            with pa.OSFile(str(self._path)) as source, pa.ipc.open_stream(source) as reader:
                yield from reader
        elif self._waiting:
            yield from _in_one(pa.concat_tables(self._waiting)).to_batches()

    def delete(self) -> None:
        self._waiting, self._held = [], 0
        try:
            self._close_file()
        except c.DiskFull:  # there was no room for its end either
            pass
        _delete(self._path)
        self._charge.release(self._told)
        self._told = self.rows = 0


def _in_one(table: pa.Table) -> pa.Table:
    """The blocks of a table as a single one, when Arrow can: not with the categories that lists hold."""
    try:
        return table.combine_chunks()
    except (pa.ArrowException, NotImplementedError):
        return table


class Scratch:
    """The working files of a comparison, that are deleted when it ends, however it does."""

    def __init__(self, store: "ArtifactStore", disk_bytes: Optional[int], buffer_bytes: int):
        self._buffer = buffer_bytes
        self._charge = _Charge(store, disk_bytes)
        self._folder = store._staging / uuid.uuid4().hex
        self._streams: List[Stream] = []
        self._arrays: List[np.memmap] = []
        self._count = 0

    def __enter__(self) -> "Scratch":
        return self

    def __exit__(self, *_: Any) -> None:
        self.close()

    def _path(self) -> Path:
        self._count += 1
        return self._folder / str(self._count)

    def stream(self) -> Stream:
        found = Stream(self._path(), self._charge, self._buffer)
        self._streams.append(found)
        return found

    def array(self, length: int, dtype: Any, fill: int) -> np.ndarray:
        """Numbers by row that live on the disk. Nothing can use them once this is closed."""
        if not length:
            return np.empty(0, dtype=dtype)
        size = length * np.dtype(dtype).itemsize
        self._charge.expect(size)
        try:
            self._folder.mkdir(parents=True, exist_ok=True)
            found = np.memmap(self._path(), dtype=dtype, mode="w+", shape=(length,))
        except OSError as exc:
            raise c.DiskFull(f"The working files cannot be written: {exc}") from exc
        self._arrays.append(found)
        self._charge.grow(size)
        found[:] = fill
        return found

    def close(self) -> None:
        for stream in self._streams:
            stream.delete()
        for array in self._arrays:
            array._mmap.close()  # type: ignore[attr-defined]
        self._streams, self._arrays = [], []
        shutil.rmtree(self._folder, ignore_errors=True)
        self._charge.drop()


# ---------------------------------------------------------------------------
# Asking for a page
# ---------------------------------------------------------------------------

def _temporal(kind: Any, value: Any) -> Any:
    """A date, a moment, an hour or a duration (in seconds), from what JSON has."""
    if kind == pl.Duration:
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            raise ValueError("a duration is a number of seconds")
        return dt.timedelta(seconds=value)
    if not isinstance(value, str):
        raise ValueError("it must be a text")
    if kind == pl.Date:
        return dt.date.fromisoformat(value)
    if kind == pl.Time:
        return dt.time.fromisoformat(value)
    found = dt.datetime.fromisoformat(value[:-1] + "+00:00" if value.endswith("Z") else value)
    if kind.time_zone is None:
        if found.tzinfo is not None:
            raise ValueError("the column has no time zone")
        return found
    return found.replace(tzinfo=found.tzinfo or dt.timezone.utc).astimezone(dt.timezone.utc)


def _literal(kind: Any, value: Any) -> Any:
    """``value`` as one of a column of type ``kind``, or a ``ValueError``."""
    if kind == pl.String:
        fine = isinstance(value, str)
    elif kind == pl.Boolean:
        fine = isinstance(value, bool)
    elif kind.is_decimal():
        fine = isinstance(value, (int, float, str)) and not isinstance(value, bool)
        value = Decimal(str(value)) if fine else value
        fine = fine and value.is_finite()
    elif kind.is_numeric():
        fine = isinstance(value, (int, float)) and not isinstance(value, bool)
    elif kind.is_temporal():
        return _temporal(kind, value)
    else:
        raise ValueError(f"a column of type {kind} cannot be filtered by its values")
    if not fine:
        raise ValueError(f"it is not of type {kind}")
    return value


def _compared(name: str, kind: Any, operator: str, value: Any) -> pl.Expr:
    column = pl.col(name)
    if kind.is_integer() and isinstance(value, (int, float)):
        least, most = (0, 2 ** _bits(kind)) if kind.is_unsigned_integer() else \
            (-2 ** (_bits(kind) - 1), 2 ** (_bits(kind) - 1))
        if isinstance(value, float) and value.is_integer():
            value = int(value)
        if value != value or not least <= value < most:  # polars would not find it, or give nothing
            above = value >= most
            true = {"<": above, "<=": above, ">": value < least, ">=": value < least, "!=": True}.get(operator, False)
            return pl.lit(true) if operator == "!=" else column.is_not_null() & true
    if operator == "!=":  # a missing value is not equal to any
        return column.ne_missing(pl.lit(value))
    compare: Dict[str, Callable[[Any], pl.Expr]] = {
        "<": column.__lt__, "<=": column.__le__, ">": column.__gt__, ">=": column.__ge__, "==": column.__eq__}
    return compare[operator](pl.lit(value))


def _bits(kind: Any) -> int:
    return int(re.sub(r"\D", "", str(kind)))


def _filter(item: Any, kinds: Mapping[str, Any], path: str) -> Tuple[str, pl.Expr]:
    if not isinstance(item, Mapping) or set(item) - {"column", "operator", "value"} or not {"column", "operator"} <= \
            set(item):
        raise _wrong("A filter has 'column', 'operator' and 'value'", path)
    name, operator, value = item["column"], item["operator"], item.get("value")
    if not isinstance(name, str) or name not in kinds:
        raise _wrong(f"The detail has no column {name!r}", path)
    if operator not in FILTER_OPERATORS:
        raise _wrong(f"'operator' must be one of {', '.join(FILTER_OPERATORS)}", path)
    kind, column = kinds[name], pl.col(name)
    if operator in ("is_null", "not_null"):
        if value is not None:
            raise _wrong(f"'{operator}' has no value", path)
        return name, column.is_null() if operator == "is_null" else column.is_not_null()
    try:
        if operator == "contains":
            if kind != pl.String or not isinstance(value, str):
                raise ValueError("'contains' looks for a text in a column of texts")
            return name, column.str.contains(value, literal=True)
        if operator == "in":
            if isinstance(value, str) or not isinstance(value, Sequence) or len(value) > c.MAX_PAGE_ROWS:
                raise ValueError(f"'in' needs a list of up to {c.MAX_PAGE_ROWS} values")
            return name, pl.any_horizontal(pl.lit(False), *(_compared(name, kind, "==", _literal(kind, one))
                                                            for one in value))
        return name, _compared(name, kind, operator, _literal(kind, value))
    except (ValueError, OverflowError, InvalidOperation) as exc:
        raise _wrong(f"The filter of '{name}' cannot be used: {exc}", path) from exc


def _order(order: Any, kinds: Mapping[str, Any]) -> List[Tuple[str, bool]]:
    found: List[Tuple[str, bool]] = []
    for at, item in enumerate(_list(order, "order")):
        if not isinstance(item, Mapping) or set(item) - {"column", "descending"} or "column" not in item \
                or not isinstance(item.get("descending", False), bool):
            raise _wrong("An order has 'column' and 'descending'", f"order[{at}]")
        name = item["column"]
        if not isinstance(name, str) or name not in kinds:
            raise _wrong(f"The detail has no column {name!r}", f"order[{at}]")
        if name in [other for other, _ in found]:
            raise _wrong(f"The column '{name}' is twice in the order", f"order[{at}]")
        found.append((name, item.get("descending", False)))
    return found


def _list(value: Any, name: str) -> Sequence[Any]:
    if isinstance(value, (str, Mapping)) or not isinstance(value, Sequence):
        raise _wrong(f"'{name}' must be a list", name)
    return value


def _cells(array: Any) -> List[Any]:
    """The values of a column as JSON has them: what it does not have is written as a text."""
    array = semantics.canonical(array)
    if pa.types.is_nested(array.type):
        return semantics.written_nested(array).to_list()
    values = semantics.values_of(array)
    kind = values.dtype
    plain = kind in (pl.String, pl.Boolean, pl.Null) or (kind.is_numeric() and not kind.is_decimal())
    return values.to_list() if plain else semantics.written(values).to_list()


# ---------------------------------------------------------------------------
# The store
# ---------------------------------------------------------------------------

def _run_folder(run_id: str) -> str:
    """The folder of a run: its id can have anything."""
    if not isinstance(run_id, str) or not run_id.strip():
        raise _wrong("'run_id' must be a text", "run_id")
    return hashlib.sha256(run_id.encode("utf-8", "surrogatepass")).hexdigest()[:16]


def _new_id(kind: str) -> str:
    """Never the one of another detail: a run that answers late does not write over a newer one."""
    if not isinstance(kind, str) or not _KIND.fullmatch(kind):
        raise _wrong("'kind' must be made of small letters, numbers, '_' and '.'", "kind")
    return f"{kind}-{uuid.uuid4().hex[:12]}"


def _delete(path: Path) -> bool:
    """Whether the file is not there any more. One that is being read stays, in Windows."""
    try:
        path.unlink()
    except FileNotFoundError:
        return True
    except OSError:
        return False
    return True


class ArtifactStore:
    """A folder where runs write their details. ``disk_bytes`` limits what all of it takes, working files included;
    ``min_free_bytes`` is always left free. Several threads can use it at once."""

    def __init__(self, root: Any, *, disk_bytes: Optional[int] = None, min_free_bytes: int = MIN_FREE_BYTES):
        c.ResourceBudget(disk_bytes=disk_bytes)  # refuses what is not a limit
        self._root = Path(root).absolute()
        if self._root.exists() and not self._root.is_dir():
            raise _wrong(f"'{self._root}' is not a folder")
        self._staging = self._root / "staging"
        self._limit, self._min_free = disk_bytes, min_free_bytes
        self._lock = threading.Lock()
        self._used = sum(path.stat().st_size for _, path in self._files())
        self._clean()

    def _files(self) -> Iterator[Tuple[str, Path]]:
        """``(locator, path)`` of every detail. Files that are not of a store are never looked at, nor deleted."""
        for area in ("cache", "evidence"):
            for path in sorted((self._root / area).glob("*/*.parquet")):
                locator = path.relative_to(self._root).as_posix()
                if _LOCATOR.fullmatch(locator):
                    yield locator, path

    def _clean(self) -> None:
        """Working files that nobody is going to delete."""
        if not self._staging.is_dir():
            return
        for path in self._staging.iterdir():
            try:
                old = time.time() - path.stat().st_mtime > ABANDONED_SECONDS
            except OSError:
                continue
            if old and path.is_dir() and re.fullmatch(r"[0-9a-f]{32}", path.name):
                shutil.rmtree(path, ignore_errors=True)
            elif old and path.suffix == ".part":
                _delete(path)

    @property
    def used_bytes(self) -> int:
        """What the store takes on the disk."""
        return self._used

    def _add(self, size: int) -> None:
        with self._lock:
            self._used += size

    def _check_room(self, size: int, limit: Optional[int]) -> None:
        limits = [one for one in (self._limit, limit) if one is not None]
        if limits and self._used + size > min(limits):
            raise c.DiskFull("The details and the working files do not fit in the disk that the run may use")
        folder = next(path for path in (self._root, *self._root.parents) if path.exists())
        if shutil.disk_usage(folder).free - size < self._min_free:
            raise c.DiskFull("There is not enough free space on the disk for the details and the working files")

    def writer(self, kind: str, *, run_id: str, cancel: Optional[c.CancelToken] = None,
               disk_bytes: Optional[int] = None) -> ArtifactWriter:
        """Something to write a detail with, block by block, inside a ``with``."""
        return ArtifactWriter(self, kind, run_id, cancel, disk_bytes)

    def write_batches(self, kind: str, batches: Iterable[Table], *, run_id: str,
                      cancel: Optional[c.CancelToken] = None) -> c.ArtifactRef:
        """Write the blocks of a detail as they come. Nothing of it is left when they fail, the run is cancelled or
        there is no room (``resource_exhausted``); what was there before is not touched."""
        with self.writer(kind, run_id=run_id, cancel=cancel) as writer:
            for batch in batches:
                writer.write(batch)
            return writer.finish()

    def write_file(self, kind: str, write: Callable[[Path], None], *, run_id: str, size: int,
                   disk_bytes: Optional[int] = None) -> Path:
        """A Parquet file of the cache that something else writes, of about ``size`` bytes."""
        charge = _Charge(self, disk_bytes)
        charge.expect(size)
        name = f"{_new_id(kind)}.parquet"
        path, target = self._staging / f"{name}.part", self._root / "cache" / _run_folder(run_id) / name
        try:
            path.parent.mkdir(parents=True, exist_ok=True)
            target.parent.mkdir(parents=True, exist_ok=True)
            write(path)
            charge.grow(path.stat().st_size)
            os.replace(path, target)
        except BaseException as exc:
            _delete(path)
            charge.drop()
            if isinstance(exc, OSError):
                raise c.DiskFull(f"The file cannot be written: {exc}") from exc
            raise
        return target

    def omitted(self, kind: str, row_count: int) -> c.ArtifactRef:
        """The reference of a detail that could not be written."""
        return c.ArtifactRef(_new_id(kind), kind, "parquet", row_count, "omitted")

    def scratch(self, budget: Optional[c.ResourceBudget] = None) -> Scratch:
        """Room for working files, inside a ``with``."""
        budget = budget or c.ResourceBudget()
        # there are up to 64 of them at once: all together, a quarter of the memory
        buffer = BUFFER_BYTES if budget.memory_bytes is None else min(budget.memory_bytes // 256, BUFFER_BYTES)
        return Scratch(self, budget.disk_bytes, buffer)

    def _find(self, ref: c.ArtifactRef) -> Optional[Tuple[str, Path]]:
        c._is(ref, c.ArtifactRef, "ref")
        if ref.locator is None:
            return None
        parts = _LOCATOR.fullmatch(ref.locator)
        if parts is None or parts[3] != ref.id:  # a result can come from anywhere: it does not say what to open
            raise _wrong(f"The detail '{ref.id}' is not of a store")
        for area in dict.fromkeys((parts[1], "evidence", "cache")):  # it may have been kept since then
            locator = f"{area}/{parts[2]}/{parts[3]}.parquet"
            if (self._root / locator).is_file():
                return locator, self._root / locator
        return None

    def _path(self, ref: c.ArtifactRef) -> Path:
        found = self._find(ref)
        if found is None:
            why = "it was not written" if ref.detail_state == "omitted" else "it was deleted"
            raise c.ValidationError("missing_state", f"The detail '{ref.id}' is not there: {why}")
        return found[1]

    def refresh(self, ref: c.ArtifactRef) -> c.ArtifactRef:
        """The reference as it is now: ``evicted`` when its file was deleted, ``persisted`` when it was kept."""
        if ref.detail_state == "omitted":
            return ref
        found = self._find(ref)
        state = "evicted" if found is None else "persisted" if found[0].startswith("evidence/") else "temporary"
        return c.ArtifactRef(ref.id, ref.kind, ref.format, ref.row_count, state, found and found[0], extra=ref.extra)

    def persist(self, ref: c.ArtifactRef) -> c.ArtifactRef:
        """Keep a detail: it is not of the cache any more."""
        path = self._path(ref)
        if self.refresh(ref).detail_state != "persisted":
            target = self._root / "evidence" / path.parent.name / path.name
            try:
                target.parent.mkdir(parents=True, exist_ok=True)
                os.replace(path, target)
            except OSError as exc:
                raise c.DiskFull(f"The detail '{ref.id}' cannot be kept now: {exc}") from exc
        return self.refresh(ref)

    def evict(self, cache_only: bool = True, *, run_id: Optional[str] = None) -> Tuple[str, ...]:
        """Delete the details of the cache, of every run or of one, and give their ids. With ``cache_only=False``,
        also those that were kept. One that is being read can stay."""
        c._flag(cache_only, "cache_only")
        run = None if run_id is None else _run_folder(run_id)
        gone: List[str] = []
        for locator, path in list(self._files()):
            area, folder, name = locator.split("/")
            if (area == "evidence" and cache_only) or run not in (None, folder):
                continue
            size = path.stat().st_size
            if _delete(path):
                self._add(-size)
                gone.append(name[:-len(".parquet")])
                try:
                    path.parent.rmdir()  # only when it is empty
                except OSError:
                    pass
        self._clean()
        return tuple(gone)

    def dataset(self, ref: c.ArtifactRef) -> c.DatasetHandle:
        """A detail as a dataset, to read all of it by blocks."""
        return open_dataset(self._path(ref))

    def query(self, ref: c.ArtifactRef, *, filters: Sequence[Mapping[str, Any]] = (),
              order: Sequence[Mapping[str, Any]] = (), offset: int = 0, limit: int = DEFAULT_PAGE_ROWS
              ) -> c.QueryPage:
        """Some rows of a detail, and how many there are in all with those ``filters``.

        A filter is ``{"column", "operator", "value"}``, with one of :data:`FILTER_OPERATORS`, and a row has to pass
        all of them. Dates are ISO texts, and durations are in seconds. An order is ``{"column", "descending"}``;
        missing values go last, and rows that are equal in it stay as they were written. Only the rows of the page,
        and those before it when there is an order, are ever in memory.
        """
        c._whole(offset, "offset")
        c._whole(limit, "limit", 1)
        if limit > c.MAX_PAGE_ROWS:
            raise _wrong(f"'limit' must be {c.MAX_PAGE_ROWS} or less", "limit")
        path = self._path(ref)
        try:
            with pq.ParquetFile(str(path), pre_buffer=False) as file:
                return _page(file, _list(filters, "filters"), order, offset, limit)
        except (OSError, *semantics.ENGINE_FAILURES) as exc:
            raise c.ValidationError("unsupported_capability", f"The detail '{ref.id}' cannot be read: {exc}") from exc


def _kinds(schema: pa.Schema) -> Dict[str, Any]:
    empty = schema.empty_table()
    return {name: pl.List if pa.types.is_nested(schema.field(name).type) else
            semantics.values_of(empty.column(name)).dtype for name in schema.names}


def _page(file: Any, filters: Sequence[Any], order: Any, offset: int, limit: int) -> c.QueryPage:
    kinds = _kinds(file.schema_arrow)
    asked = [_filter(item, kinds, f"filters[{at}]") for at, item in enumerate(filters)]
    by = _order(order, kinds)
    for name, _ in by:
        if kinds[name] == pl.List:
            raise _wrong(f"The column '{name}' holds lists or objects: it has no order", "order")
    if asked or by:
        total, rows = _search(file, asked, by, offset, limit)
    else:
        total = int(file.metadata.num_rows)
        rows = np.arange(offset, min(offset + limit, total))
    return c.QueryPage(tuple(_rows(file, rows)), total, offset, limit)


def _to_search(column: Any) -> pl.Series:
    if not pa.types.is_nested(column.type):
        return semantics.values_of(column)
    return pl.Series([there or None for there in column.is_valid().to_pylist()], dtype=pl.Boolean)  # all that is asked


def _search(file: Any, filters: Sequence[Tuple[str, pl.Expr]], order: Sequence[Tuple[str, bool]], offset: int,
            limit: int) -> Tuple[int, np.ndarray]:
    """How many rows pass the filters, and which ones are of the page."""
    names = list(dict.fromkeys([name for name, _ in filters] + [name for name, _ in order]))
    total = start = 0
    found: List[pl.DataFrame] = []
    for group in range(file.metadata.num_row_groups):
        table = file.read_row_group(group, columns=names)
        frame = pl.DataFrame({name: _to_search(table.column(name)) for name in names})
        frame = frame.with_columns(pl.int_range(start, start + len(frame), dtype=pl.Int64, eager=True).alias(_ROW))
        start += len(frame)
        frame = frame.filter(pl.all_horizontal(pl.lit(True), *(test for _, test in filters)))
        before, total = total, total + len(frame)
        frame = frame.select(*(name for name, _ in order), _ROW)
        if order:
            found = [pl.concat([*found, frame]).sort(
                [*(name for name, _ in order), _ROW], descending=[*(down for _, down in order), False],
                nulls_last=True).head(offset + limit)]
        elif before < offset + limit and total > offset:
            found.append(frame.slice(max(offset - before, 0), offset + limit - max(before, offset)))
    rows = pl.concat(found)[_ROW] if found else pl.Series([], dtype=pl.Int64)
    return total, (rows.slice(offset, limit) if order else rows).to_numpy()


def _rows(file: Any, rows: np.ndarray) -> Iterator[Dict[str, Any]]:
    """Those rows, in that order, reading only the blocks where they are."""
    if not len(rows):
        return
    ends = np.cumsum([file.metadata.row_group(at).num_rows for at in range(file.metadata.num_row_groups)])
    groups = np.searchsorted(ends, rows, side="right")
    held: Dict[int, Dict[str, Any]] = {}
    for group in np.unique(groups):
        mine = np.flatnonzero(groups == group)
        first = int(ends[group - 1]) if group else 0
        table = file.read_row_group(int(group)).take(pa.array(rows[mine] - first))
        columns = {name: _cells(table.column(name)) for name in table.schema.names}
        for at, place in enumerate(mine):
            held[int(place)] = {name: values[at] for name, values in columns.items()}
    for at in range(len(rows)):
        yield held[at]
