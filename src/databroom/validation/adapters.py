"""Datasets to read and never to change: tables of pandas and polars, and files.

Batches are ``pyarrow.RecordBatch`` with the ids of the columns as names. Both engines give the same Arrow types, so
what reads a batch does not need to know where it comes from.
"""

import os
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Dict, FrozenSet, Iterator, List, Mapping, Optional, Sequence, Tuple

import numpy as np
import polars as pl
import pyarrow as pa
import pyarrow.parquet as pq

from databroom.core import engine as eng
from databroom.core import file_io
from databroom.core.snapshots import file_sha256
from databroom.validation import semantics
from databroom.validation.contracts import ColumnSpec, DatasetHandle, ExecutionContext, SampleConfig, ValidationError
from databroom.validation.schema import canonical_digest

#: What a handle can do: ``in_memory`` (its table is loaded), ``streaming`` (it is read from its file, block by block)
#: and ``identity`` (it can tell whether its data is the same as another time).
CAPABILITIES = ("in_memory", "streaming", "identity")
#: Options that read only some rows: what comes out would look like the whole file.
_PARTIAL = ("nrows", "n_rows", "take", "seed", "filters", "skipfooter", "chunksize", "iterator")


def _reads_part(options: Mapping[str, Any]) -> Optional[str]:
    """The option that leaves rows out, if there is one. A number of lines over the table is not data."""
    found = [name for name in _PARTIAL if name in options]
    if options.get("on_bad_lines", "error") != "error":
        found.append("on_bad_lines")
    if not isinstance(options.get("skiprows", 0), int):
        found.append("skiprows")
    return found[0] if found else None


def column_names(names: Sequence[Any]) -> List[Dict[str, Any]]:
    """``{"id", "name"}`` of each column. The id is the name, unless it is blank or another column has it."""
    texts = [str(name) for name in names]
    taken = set(texts)
    repeated = {text for text in taken if texts.count(text) > 1} if len(taken) < len(texts) else set()
    found: List[Dict[str, Any]] = []
    seen: Dict[str, int] = {}
    for text in texts:
        if text not in repeated and text.strip():
            found.append({"id": text, "name": text})
            continue
        seen[text] = seen.get(text, 0) + 1
        mark = "#"
        while f"{text}{mark}{seen[text]}" in taken:
            mark += "#"
        found.append({"id": f"{text}{mark}{seen[text]}", "name": text})
    return found


class _Dataset:
    """What every handle shares: the columns and the checks of a reading."""

    engine: str
    capabilities: FrozenSet[str]
    _columns: Tuple[ColumnSpec, ...]

    def schema(self) -> Tuple[ColumnSpec, ...]:
        return self._columns

    def check(self) -> None:
        """Refuse to go on when its file is not the one that was opened (``missing_state``). It reads no data."""

    def _positions(self, columns: Optional[Sequence[str]], batch_rows: int) -> List[int]:
        if not isinstance(batch_rows, int) or isinstance(batch_rows, bool) or batch_rows < 1:
            raise ValidationError("invalid_spec", "'batch_rows' must be a whole number, 1 or more")
        places = {column.id: place for place, column in enumerate(self._columns)}
        if isinstance(columns, str):
            raise ValidationError("invalid_spec", "'columns' must be a list of ids")
        ids = list(places) if columns is None else list(columns)
        if len(set(ids)) != len(ids) or (columns is not None and not ids):
            raise ValidationError("invalid_spec", "'columns' must have at least one id, and each one once")
        for name in ids:
            if name not in places:
                raise ValidationError("invalid_spec", f"There is no column '{name}'")
            reason = self._columns[places[name]].metadata.get(semantics.NOT_EVALUABLE)
            if reason is not None:
                raise ValidationError("unsupported_capability", f"The column '{name}' cannot be read: {reason}")
        return [places[name] for name in ids]


class _File:
    """The file behind a dataset, as it was when it was opened."""

    def __init__(self, path: Path, how: Mapping[str, Any]):
        self.path = path
        self._how = dict(how)
        self._stamp = self._now()
        self._identity: Optional[str] = None

    def read_with(self, engine: str) -> None:
        """The engine that was used, once it is known."""
        self._how["engine"] = engine

    def _now(self) -> Optional[Tuple[int, int]]:
        try:
            stat = self.path.stat()
        except OSError:
            return None
        return stat.st_mtime_ns, stat.st_size

    def check(self) -> None:
        """Refuse to go on with a file that is not the one opened."""
        if self._now() != self._stamp:
            raise ValidationError("missing_state", f"The file '{self.path.name}' changed after it was opened")

    def identity(self) -> Optional[str]:
        """SHA-256 of its contents and of how they are read; ``None`` when the options cannot be written."""
        self.check()
        if self._identity is None:
            try:
                canonical_digest(self._how)
            except ValidationError:
                return None
            content = file_sha256(str(self.path))
            self.check()  # not while it was being read either
            self._identity = "sha256:" + canonical_digest({**self._how, "content": content})
        return self._identity


class FrameDataset(_Dataset):
    """A table in memory. It is not copied: who opens it must not change it meanwhile."""

    def __init__(self, frame: Any, file: Optional[_File] = None):
        self._polars = eng.is_polars(frame)
        self._frame = frame if self._polars else file_io.index_to_columns(frame)
        self._file = file
        self.engine = eng.detect_backend(frame)
        self.capabilities = frozenset({"in_memory"} | ({"identity"} if file else set()))
        read = semantics.polars_column if self._polars else semantics.pandas_column
        found = [read(self._series(place), name) for place, name in enumerate(column_names(eng.columns(self._frame)))]
        self._columns = tuple(column for column, _ in found)
        self._kinds = [kind for _, kind in found]

    def _series(self, place: int) -> Any:
        return self._frame.to_series(place) if self._polars else self._frame.iloc[:, place]

    def row_count(self) -> Optional[int]:
        return int(eng.shape(self._frame)[0])

    def check(self) -> None:
        if self._file is not None:
            self._file.check()

    def identity(self) -> Optional[str]:
        return self._file.identity() if self._file else None

    def iter_batches(self, columns: Optional[Sequence[str]], batch_rows: int) -> Iterator[pa.RecordBatch]:
        return self._read(self._positions(columns, batch_rows), batch_rows)

    def _read(self, places: List[int], batch_rows: int) -> Iterator[pa.RecordBatch]:
        series = [self._series(place) for place in places]
        names = [self._columns[place].id for place in places]
        for start in range(0, self.row_count() or 0, batch_rows):
            arrays = [self._array(one, self._kinds[place], start, batch_rows) for one, place in zip(series, places)]
            yield pa.RecordBatch.from_arrays(arrays, names=names)

    def _array(self, series: Any, kind: Any, start: int, rows: int) -> pa.Array:
        try:
            if self._polars:
                return self._polars_array(series.slice(start, rows))
            return semantics.pandas_array(series.iloc[start:start + rows], kind)
        except (*semantics.ENGINE_FAILURES, UnicodeError, TypeError, ValueError) as exc:
            raise ValidationError("unsupported_capability", f"A column cannot be read: {exc}") from exc

    @staticmethod
    def _polars_array(part: pl.Series) -> pa.Array:
        if isinstance(part.dtype, (pl.Struct, pl.Array)):  # the oldest supported polars does not cut what they hold
            part = part.gather(np.arange(len(part)))
        return semantics.canonical(part.to_arrow())


class ParquetDataset(_Dataset):
    """A Parquet file, read block by block: it is never whole in memory."""

    engine = eng.POLARS
    capabilities = frozenset({"streaming", "identity"})

    def __init__(self, file: _File, origin: Optional[_File] = None):
        self._file, self._origin = file, origin or file
        with _parquet(file.path) as parquet:
            fields = list(parquet.schema_arrow)
            self._rows = int(parquet.metadata.num_rows)
            # a CSV that is loaded has the whole numbers of a column with missing values as floats, as pandas does
            self._floats = frozenset(place for place, field in enumerate(fields) if origin is not None
                                     and pa.types.is_integer(field.type) and _lacks_some(parquet, place))
        fields = [field.with_type(pa.float64()) if place in self._floats else field
                  for place, field in enumerate(fields)]
        names = column_names([field.name for field in fields])
        self._names = [field.name for field in fields]
        self._repeated = len(set(self._names)) < len(self._names)
        self._columns = tuple(semantics.arrow_column(field, name) for field, name in zip(fields, names))

    def row_count(self) -> Optional[int]:
        return self._rows

    def check(self) -> None:
        self._origin.check()
        self._file.check()

    def identity(self) -> Optional[str]:
        return self._origin.identity()

    def iter_batches(self, columns: Optional[Sequence[str]], batch_rows: int) -> Iterator[pa.RecordBatch]:
        return self._read(self._positions(columns, batch_rows), batch_rows)

    def _read(self, places: List[int], batch_rows: int) -> Iterator[pa.RecordBatch]:
        self._file.check()
        names = [self._names[place] for place in places]
        ids = [self._columns[place].id for place in places]
        with _parquet(self._file.path) as parquet:
            # Arrow cannot join the categories that lists of several groups of rows hold
            nested = any(self._columns[place].logical_dtype == "nested" for place in places)
            groups = [[at] for at in range(parquet.num_row_groups)] if nested else [None]
            try:
                for group in groups:
                    # a repeated name does not say which column: then all are read, and taken by their place
                    for batch in parquet.iter_batches(batch_size=batch_rows, row_groups=group,
                                                      columns=None if self._repeated else names):
                        at = places if self._repeated else [batch.schema.get_field_index(name) for name in names]
                        arrays = [semantics.as_polars(batch.column(place)) for place in at]
                        arrays = [array.cast(pa.float64(), safe=False) if place in self._floats else array
                                  for place, array in zip(places, arrays)]
                        yield pa.RecordBatch.from_arrays(arrays, names=ids)
            except (OSError, *semantics.ENGINE_FAILURES) as exc:
                raise ValidationError("unsupported_capability", f"The file '{self._file.path.name}' has columns that "
                                                                f"cannot be read: {exc}") from exc
        self._file.check()


def sample_rows(count: int, sample: SampleConfig) -> np.ndarray:
    """Which of ``count`` rows are in a sample, in order. The same seed gives the same ones, whatever the version of
    numpy: the numbers of ``RandomState`` and of ``SeedSequence`` do not change."""
    rows = min(sample.rows, count)
    if sample.take != "random":
        return np.arange(rows, dtype=np.int64) + (count - rows if sample.take == "last" else 0)
    random = np.random.RandomState(np.random.MT19937(np.random.SeedSequence(sample.seed)))
    fewer = min(rows, count - rows)  # those that are in, or those that are out
    found: np.ndarray = np.empty(0, dtype=np.int64)
    while len(found) < fewer:
        found = np.union1d(found, random.randint(0, count, size=fewer - len(found), dtype=np.int64))
    if fewer == rows:
        return found
    inside = np.ones(count, dtype=bool)
    inside[found] = False
    return np.flatnonzero(inside).astype(np.int64)


def check_file(handle: DatasetHandle) -> None:
    """:meth:`_Dataset.check`, for the datasets that have it."""
    if isinstance(handle, _Dataset):
        handle.check()


class RowsDataset(_Dataset):
    """Some rows of another dataset, that is read only as far as the last of them. ``rows`` are their numbers, in
    order."""

    capabilities: FrozenSet[str] = frozenset({"streaming"})

    def __init__(self, source: DatasetHandle, rows: np.ndarray):
        self._source, self._rows = source, rows
        self.engine, self._columns = source.engine, source.schema()

    def row_count(self) -> Optional[int]:
        return len(self._rows)

    def check(self) -> None:
        check_file(self._source)

    def identity(self) -> Optional[str]:
        return None

    def iter_batches(self, columns: Optional[Sequence[str]], batch_rows: int) -> Iterator[pa.RecordBatch]:
        self._positions(columns, batch_rows)
        return self._read(columns, batch_rows)

    def _read(self, columns: Optional[Sequence[str]], batch_rows: int) -> Iterator[pa.RecordBatch]:
        start = taken = 0
        if not len(self._rows):
            return
        for batch in self._source.iter_batches(columns, batch_rows):
            end = int(np.searchsorted(self._rows, start + batch.num_rows))
            if end > taken:
                yield batch.take(pa.array(self._rows[taken:end] - start))
            start, taken = start + batch.num_rows, end
            if taken == len(self._rows):
                self.check()  # the source does it when it is read to its end
                return


def _parquet(path: Path) -> pq.ParquetFile:
    try:
        return pq.ParquetFile(str(path), pre_buffer=False)  # else it keeps every block
    except (FileNotFoundError, PermissionError) as exc:  # it went since somebody looked
        raise ValidationError("missing_state", f"The file '{path.name}' cannot be opened: {exc}") from exc


def _lacks_some(parquet: pq.ParquetFile, place: int) -> bool:
    """Whether a column of a flat file has missing values."""
    for group in range(parquet.num_row_groups):
        known = parquet.metadata.row_group(group).column(place).statistics
        if known is None or not known.has_null_count:
            missing = parquet.read_row_group(group, columns=[parquet.schema_arrow.names[place]]).column(0).null_count
        else:
            missing = known.null_count
        if missing:
            return True
    return False


@contextmanager
def _reading(path: Path) -> Iterator[None]:
    try:
        yield
    except pa.ArrowException as exc:  # broken, or with something that the engine does not take
        raise ValidationError("unsupported_capability", f"The file '{path.name}' cannot be read: {exc}") from exc


def _streamable(path: Path, options: Mapping[str, Any]) -> bool:
    """Whether a file can be read in place."""
    kind = options.get("file_type") or file_io.detect_file_type(str(path))
    return kind == "parquet" and not set(options) - {"file_type"}


def _csv_by_blocks(path: Path, options: Mapping[str, Any], engine: str, context: Optional[ExecutionContext]
                   ) -> Optional[ParquetDataset]:
    """A delimited text as a Parquet file in the store of the run, written without loading it, or ``None`` when it has
    to be loaded. polars reads it either way, with the same options, so its types are the same."""
    if context is None or context.artifact_store is None or eng.select_engine(str(path), engine)[0] != eng.POLARS:
        return None
    file = _File(path, {"file_type": "csv", "engine": eng.POLARS, "read_options": options})
    try:
        translated = file_io.translate_csv_kwargs(file_io._with_default_separator(str(path), dict(options)))
        translated.setdefault("infer_schema_length", 10000)  # as when it is loaded
        copy = context.artifact_store.write_file(
            "source.table", lambda target: pl.scan_csv(str(path), **translated).sink_parquet(str(target)),
            run_id=context.run_id, size=path.stat().st_size, disk_bytes=context.budget.disk_bytes)
    except (TypeError, ValueError, pl.exceptions.PolarsError, pl.exceptions.PanicException) as exc:
        if isinstance(exc, ValidationError):  # no room on the disk
            raise
        return None  # an option or an encoding that only the other way has
    file.check()
    return ParquetDataset(_File(copy, {}), file)


def open_dataset(source: Any, *, read_options: Optional[Mapping[str, Any]] = None, engine: str = eng.AUTO,
                 context: Optional[ExecutionContext] = None) -> DatasetHandle:
    """A dataset to read, from a table of pandas or polars, a ``Broom`` or the path of a file.

    A Parquet file is read in place, by blocks, unless ``engine`` is ``pandas``; other files are loaded, as
    ``databroom.core.file_io.read_file`` does with the same ``read_options``. A large CSV is read by blocks too when
    the ``context`` has an ``artifact_store``, where it is written as Parquet. Options that can leave rows out are
    refused: the result would pass for the whole file. A table keeps its engine. A pickle needs
    ``trust_pickle``, as everywhere.
    """
    options = dict(read_options or {})
    if engine not in eng.VALID_ENGINES:
        raise ValidationError("invalid_spec", f"'engine' must be one of {', '.join(eng.VALID_ENGINES)}")
    partial = _reads_part(options)
    if partial is not None:
        raise ValidationError("invalid_spec", f"'{partial}' can leave rows out: a dataset is opened whole")
    if "engine" in options:
        raise ValidationError("invalid_spec", "The engine is given in 'engine', not in 'read_options'")
    if hasattr(source, "get_df"):
        source = source.get_df()
    if eng.is_dataframe(source):
        if options:
            raise ValidationError("invalid_spec", "'read_options' are for files")
        if engine not in (eng.AUTO, eng.detect_backend(source)):
            raise ValidationError("invalid_spec", f"The table is of {eng.detect_backend(source)}: converting it could "
                                                  "change what is validated")
        return FrameDataset(source)
    if not isinstance(source, (str, os.PathLike)):
        raise ValidationError("invalid_spec", f"A {type(source).__name__} is not a dataset: give a table or a path")
    path = Path(source)
    if not path.is_file():
        raise ValidationError("missing_state", f"There is no file '{path}'")
    if engine != eng.PANDAS and _streamable(path, options):
        file = _File(path, {"file_type": "parquet", "engine": eng.POLARS, "read_options": {}})
        with _reading(path):
            return ParquetDataset(file)
    kind = options.pop("file_type", None) or file_io.detect_file_type(str(path))
    if kind == "csv":
        with _reading(path):
            found = _csv_by_blocks(path, options, engine, context)
        if found is not None:
            return found
    file = _File(path, {"file_type": kind, "engine": engine, "read_options": options})
    with _reading(path):
        frame, _ = file_io.read_file(str(path), kind, engine=engine, **options)
    file.check()  # it was not written while it was read
    file.read_with(eng.detect_backend(frame))
    return FrameDataset(frame, file)
