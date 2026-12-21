# databroom/core/file_io.py
"""
File reading / writing for both engines, Parquet conversion, and the
"Parquet bridge" fallback.

Parquet bridge: when polars cannot read a file directly (unsupported option,
schema inference error, exotic JSON layout, ...), the file is read with pandas,
written to a temporary Parquet file, and that Parquet is loaded with polars.
The session keeps running on polars and the caller is told about it (see
LoadReport.fallback_used) so it can suggest saving the Parquet for next time.
"""

import atexit
import csv
import io
import json
import os
import shutil
import tempfile
import uuid
from dataclasses import dataclass
from numbers import Integral
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

import numpy as np
import pandas as pd
import polars as pl
import pyarrow as pa
import pyarrow.parquet as pq

from databroom.core import engine as eng
from databroom.core.debug_logger import debug_log
from databroom.core.memory import frame_buffers

SUPPORTED_FILE_TYPES = ("csv", "excel", "json", "parquet", "pickle")
EXTENSION_TO_TYPE = {
    ".csv": "csv",
    ".tsv": "csv",
    ".txt": "csv",
    ".xlsx": "excel",
    ".xls": "excel",
    ".json": "json",
    ".ndjson": "json",
    ".jsonl": "json",
    ".parquet": "parquet",
    ".pq": "parquet",
    ".pkl": "pickle",
    ".pickle": "pickle",
}
JSON_LINES_EXTENSIONS = (".ndjson", ".jsonl")  # one JSON object per line
PARQUET_COMPRESSIONS = ("zstd", "snappy", "gzip", "lz4", "brotli", "none")

# Delimited text: .csv keeps pandas' default (comma) unless a separator is given;
# .tsv defaults to tab; .txt has no convention, so its separator is detected.
SNIFF_DELIMITERS = ",;\t|"
TAKE = ("first", "last", "random")  # which rows read_file(nrows=...) gives
_SEPARATOR_KEYS = ("sep", "delimiter", "separator")

_TEMP_DIR = Path(tempfile.gettempdir()) / "databroom"
_temp_files: List[Path] = []


class DatabroomFallbackWarning(UserWarning):
    """Emitted when polars could not read a file and the Parquet bridge was used."""


class UntrustedPickleError(ValueError):
    """A pickle file was read without trust_pickle=True."""


PICKLE_WARNING = (
    "Pickle files can execute arbitrary code when they are loaded. Only open pickle files "
    "that you created yourself or that come from a source you trust."
)


def read_pickle_table(source: Any, trust_pickle: bool = False):
    """
    The pandas or polars table of a pickle file, of the library it was saved with (only with explicit trust).

    :func:`read_file` also converts it to the engine in use.
    """
    if trust_pickle is not True:
        raise UntrustedPickleError(
            f"{PICKLE_WARNING} Pass trust_pickle=True (CLI: --trust-pickle) to read "
            f"'{source_name(source) or 'the file'}'."
        )
    _rewind(source)
    obj = pd.read_pickle(source)
    if not eng.is_dataframe(obj):
        raise ValueError(f"The pickle file does not contain a DataFrame (found {type(obj).__name__})")
    return pickled_table(obj) if eng.is_pandas(obj) else obj


def index_to_columns(df: pd.DataFrame, stored: bool = False) -> pd.DataFrame:
    """
    The data kept in the index of a pandas table, as its last columns.

    Operations work with columns and files are written without the index, so what
    it holds would be lost. Row numbers are not data: a range, or whole numbers
    without a name (what a filter leaves). ``stored``: the index comes from a
    Parquet file, which keeps those numbers as a column: it is given the same
    name and place as when polars reads the file.
    """
    index = df.index
    unnamed = list(index.names) == [None]
    if unnamed and isinstance(index, pd.RangeIndex) and index.start == 0 and index.step == 1:
        return df
    data = df.reset_index(drop=True)
    if unnamed and (isinstance(index, pd.RangeIndex) or (not stored and pd.api.types.is_integer_dtype(index))):
        return data
    for level, name in enumerate(index.names):
        if name is None:
            name = f"__index_level_{level}__" if stored else "index" if index.nlevels == 1 else f"level_{level}"
        while name in data.columns:
            name = f"{name}_index"
        data[name] = index.get_level_values(level)
    return data


def pickled_table(df: pd.DataFrame) -> pd.DataFrame:
    """A pandas table read from a pickle file, as Databroom uses it: column names of several levels joined with
    ``_`` (``amount_sum``) and the data of the index as columns."""
    if isinstance(df.columns, pd.MultiIndex):
        df = df.set_axis(["_".join(str(part) for part in name if str(part)) for name in df.columns], axis=1)
    return index_to_columns(df)


@dataclass
class LoadReport:
    """Describes how a file was loaded."""

    engine: str
    reason: str
    file_type: str
    size_bytes: Optional[int] = None
    source_name: Optional[str] = None
    fallback_used: bool = False
    fallback_reason: Optional[str] = None
    temp_parquet_path: Optional[str] = None
    separator: Optional[str] = None  # delimited text only: the separator actually used

    @property
    def size_label(self) -> str:
        """The file size as text (``format_size``)."""
        return eng.format_size(self.size_bytes)

    def summary(self) -> str:
        """One line: source, size, engine and why that engine."""
        return f"{self.source_name or 'data'}: {self.size_label} -> {self.engine} ({self.reason})"

    def fallback_message(self) -> str:
        """What to tell the user when the Parquet bridge was used (empty text otherwise)."""
        if not self.fallback_used:
            return ""
        name = self.source_name or "the file"
        if self.temp_parquet_path is None:  # only some rows were read: no temporary file
            return (
                f"Polars could not read '{name}' directly ({self.fallback_reason}). "
                f"The rows were read with pandas; processing continues on polars. "
                f"A Parquet copy of the file is much faster to load."
            )
        return (
            f"Polars could not read '{name}' directly ({self.fallback_reason}). "
            f"It was read with pandas and converted to a temporary Parquet file "
            f"({self.temp_parquet_path}); processing continues on polars. "
            f"Save that Parquet and load it next time: it is much faster."
        )


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def source_name(source: Any) -> Optional[str]:
    name = getattr(source, "name", None)
    if isinstance(name, str):
        return name
    try:
        return os.fspath(source)
    except TypeError:
        return None


def detect_file_type(source: Any) -> str:
    """Detect the file type from the file name / path extension."""
    name = source_name(source)
    if not name:
        raise ValueError("Cannot detect file type: source has no name. Pass file_type explicitly.")
    ext = Path(name).suffix.lower()
    file_type = EXTENSION_TO_TYPE.get(ext)
    if file_type is None:
        raise ValueError(f"Unsupported file type: {name}")
    return file_type


def _rewind(source: Any) -> None:
    if hasattr(source, "seek"):
        try:
            source.seek(0)
        except Exception:
            pass


def _peek(source: Any, peek_bytes: int) -> bytes:
    """Read the first bytes of a path or file-like object (the object is rewound)."""
    if hasattr(source, "read"):
        _rewind(source)
        head = source.read(peek_bytes)
        _rewind(source)
    else:
        with open(os.fspath(source), "rb") as handle:
            head = handle.read(peek_bytes)
    return head.encode("utf-8") if isinstance(head, str) else head


def is_delimited(name: Optional[str]) -> bool:
    """True for delimited text files (.csv, .tsv, .txt)."""
    return bool(name) and EXTENSION_TO_TYPE.get(Path(name).suffix.lower()) == "csv"


def sniff_separator(source: Any, default: str = ",", peek_bytes: int = 64 * 1024) -> str:
    """
    Detect the separator of a delimited text file from its first lines.

    Only the common separators (comma, semicolon, tab, pipe) are considered;
    ``default`` is returned when none of them is consistent.
    """
    try:
        head = _peek(source, peek_bytes)
    except OSError:
        return default
    text = head.decode("utf-8", errors="ignore").lstrip("﻿")
    lines = text.splitlines()
    if len(head) >= peek_bytes and len(lines) > 1:
        lines = lines[:-1]  # the last line may be cut in the middle
    sample = "\n".join(line for line in lines[:50] if line.strip())
    if not sample:
        return default
    try:
        return csv.Sniffer().sniff(sample, delimiters=SNIFF_DELIMITERS).delimiter
    except csv.Error:
        # One line or irregular quoting: use the separator that appears most in the header
        counts = {sep: lines[0].count(sep) for sep in SNIFF_DELIMITERS}
        best = max(counts, key=counts.get)
        return best if counts[best] else default


def _given_separator(kwargs: Dict[str, Any]) -> Optional[str]:
    for key in _SEPARATOR_KEYS:
        if kwargs.get(key) is not None:
            return kwargs[key]
    return None


def default_separator(source: Any) -> Optional[str]:
    """Separator to use for a delimited file when none is given (None = pandas default, comma)."""
    ext = Path(source_name(source) or "").suffix.lower()
    if ext == ".tsv":
        return "\t"
    if ext == ".txt":
        return sniff_separator(source)
    return None


def _with_default_separator(source: Any, kwargs: Dict[str, Any]) -> Dict[str, Any]:
    """Add the separator of a .tsv / .txt file to CSV read kwargs when the caller gave none."""
    if _given_separator(kwargs) is not None:
        return kwargs
    sep = default_separator(source)
    if sep is None or sep == ",":
        return kwargs
    debug_log(f"Separator {sep!r} used for {source_name(source)}", "IO")
    return {**kwargs, "sep": sep}


def _cleanup_temp_files() -> None:
    for path in _temp_files:
        try:
            path.unlink(missing_ok=True)
        except OSError:
            pass


atexit.register(_cleanup_temp_files)


def _new_temp_parquet_path(source: Any) -> Path:
    _TEMP_DIR.mkdir(parents=True, exist_ok=True)
    stem = Path(source_name(source) or "data").stem or "data"
    path = _TEMP_DIR / f"{stem}_{uuid.uuid4().hex[:8]}.parquet"
    _temp_files.append(path)
    return path


def make_arrow_safe(df: pd.DataFrame) -> pd.DataFrame:
    """
    Return a pandas DataFrame that pyarrow can serialize: string column names and
    mixed-type object columns converted to strings (missing values preserved).
    """
    result = df
    if any(not isinstance(col, str) for col in df.columns):
        result = result.copy()
        result.columns = [str(col) for col in result.columns]

    for col in mixed_columns(result):
        if result is df:
            result = df.copy()
        result[col] = result[col].map(lambda v: v if v is None or (isinstance(v, float) and v != v) else str(v))
        debug_log(f"Column '{col}' has mixed types; stored as strings for Arrow/Parquet", "IO")
    return result


def mixed_columns(df: Any) -> List[Any]:
    """Columns of a pandas table with values that a Parquet column cannot hold together, such as numbers and text:
    :func:`make_arrow_safe` (so every Parquet file Databroom writes) stores them as text."""
    found = []
    if eng.is_polars(df):
        return found
    for position, name in enumerate(df.columns):
        series = df.iloc[:, position]
        if series.dtype != object:
            continue
        try:
            pa.array(series, from_pandas=True)
        except (pa.ArrowException, TypeError, ValueError):
            found.append(name)
    return found


def _parquet_compression(compression: Optional[str]) -> Optional[str]:
    if compression is None or str(compression).lower() in ("none", "uncompressed"):
        return None
    value = str(compression).lower()
    if value not in PARQUET_COMPRESSIONS:
        raise ValueError(f"Unsupported compression '{compression}'. Use one of: {', '.join(PARQUET_COMPRESSIONS)}")
    return value


# ---------------------------------------------------------------------------
# pandas readers
# ---------------------------------------------------------------------------

def _read_pandas(source: Any, file_type: str, **kwargs) -> pd.DataFrame:
    _rewind(source)
    if file_type == "csv":
        try:
            return pd.read_csv(source, **kwargs)
        except UnicodeDecodeError:
            debug_log("CSV is not valid UTF-8, retrying with latin-1", "IO")
            _rewind(source)
            return pd.read_csv(source, **{**kwargs, "encoding": "latin-1"})
    if file_type == "excel":
        return pd.read_excel(source, **kwargs)
    if file_type == "json":
        if "lines" not in kwargs and _peek_json_layout(source) == "ndjson":
            kwargs = {**kwargs, "lines": True}  # one object per line, as polars reads it
        _rewind(source)
        return pd.read_json(source, **kwargs)
    if file_type == "parquet":
        kwargs.pop("nrows", None)
        df = pd.read_parquet(source, **kwargs)
        return df if kwargs.get("columns") is not None else index_to_columns(df, stored=True)
    raise ValueError(f"Unsupported file type: {file_type}")


# ---------------------------------------------------------------------------
# polars readers (pandas-style kwargs are translated)
# ---------------------------------------------------------------------------

_CSV_KWARG_MAP = {
    "sep": "separator",
    "delimiter": "separator",
    "separator": "separator",
    "nrows": "n_rows",
    "n_rows": "n_rows",
    "skiprows": "skip_rows",
    "usecols": "columns",
    "na_values": "null_values",
    "quotechar": "quote_char",
    "comment": "comment_prefix",
    "encoding": "encoding",
}


def _polars_encoding(encoding: Optional[str]) -> Optional[str]:
    if encoding is None:
        return None
    value = str(encoding).lower().replace("-", "").replace("_", "")
    return "utf8" if value == "utf8" else encoding


def translate_csv_kwargs(kwargs: Dict[str, Any]) -> Dict[str, Any]:
    """Translate pandas read_csv kwargs to polars read_csv kwargs (TypeError if unsupported)."""
    translated: Dict[str, Any] = {}
    for key, value in kwargs.items():
        if key == "header":
            if value is None:
                translated["has_header"] = False
            elif isinstance(value, int) and not isinstance(value, bool):
                translated["has_header"] = True
                if value > 0:
                    translated["skip_rows"] = value
            else:
                raise TypeError(f"header={value!r} is not supported by polars")
        elif key in _CSV_KWARG_MAP:
            target = _CSV_KWARG_MAP[key]
            translated[target] = _polars_encoding(value) if target == "encoding" else value
        else:
            raise TypeError(f"Option '{key}' is not supported by the polars CSV reader")
    return translated


def _read_polars_csv(source: Any, **kwargs) -> pl.DataFrame:
    options = translate_csv_kwargs(kwargs)
    options.setdefault("infer_schema_length", 10000)
    _rewind(source)
    try:
        return pl.read_csv(source, **options)
    except pl.exceptions.ComputeError as exc:
        if "utf" not in str(exc).lower() or "encoding" in kwargs:
            raise
        debug_log("CSV is not valid UTF-8, retrying polars with latin-1", "IO")
        _rewind(source)
        return pl.read_csv(source, **{**options, "encoding": "latin-1"})


def _read_polars_excel(source: Any, **kwargs) -> pl.DataFrame:
    options: Dict[str, Any] = {}
    read_options: Dict[str, Any] = {}
    for key, value in kwargs.items():
        if key == "sheet_name":
            if isinstance(value, int):
                options["sheet_id"] = value + 1  # pandas is 0-based, polars 1-based (0 = all sheets)
            elif isinstance(value, str):
                options["sheet_name"] = value
            else:
                raise TypeError(f"sheet_name={value!r} is not supported by polars")
        elif key == "header":
            if value is None:
                options["has_header"] = False
            elif value == 0:
                options["has_header"] = True
            else:
                read_options["header_row"] = value
        elif key == "nrows":
            read_options["n_rows"] = value
        else:
            raise TypeError(f"Option '{key}' is not supported by the polars Excel reader")
    if read_options:
        options["read_options"] = read_options
    _rewind(source)
    return pl.read_excel(source, **options)


def _peek_json_layout(source: Any, peek_bytes: int = 1 << 20, by_name: bool = True) -> str:
    """
    Classify a JSON file without reading all of it.

    Returns 'array' (a list of records), 'ndjson' (one object per line) or
    'object' (a single top-level object: pandas 'columns' / 'index' / 'split'
    layouts). polars only reads the first two correctly; it parses a single
    object as one row of structs, so 'object' must go through pandas.
    A .ndjson / .jsonl file is 'ndjson' by its name (``by_name``), even with one line.
    """
    name = source_name(source)
    if by_name and name and Path(name).suffix.lower() in JSON_LINES_EXTENSIONS:
        return "ndjson"
    head = _peek(source, peek_bytes)
    text = head.decode("utf-8", errors="ignore").lstrip("﻿ \t\r\n")
    if text.startswith("["):
        return "array"
    if not text.startswith("{"):
        return "object"
    lines = [line.strip() for line in text.splitlines() if line.strip()]
    if len(lines) >= 2 and lines[0].startswith("{") and lines[0].endswith("}") and lines[1].startswith("{"):
        try:
            json.loads(lines[0])
            return "ndjson"
        except ValueError:
            pass
    return "object"


def _read_polars_json(source: Any, **kwargs) -> pl.DataFrame:
    nrows = kwargs.pop("nrows", None)
    lines = kwargs.pop("lines", None)
    if kwargs:
        raise TypeError(f"Options {sorted(kwargs)} are not supported by the polars JSON reader")

    layout = "ndjson" if lines else _peek_json_layout(source, by_name=lines is None)
    if layout == "object":
        raise TypeError(
            "JSON is a single top-level object (pandas 'columns'/'index'/'split' layout); "
            "polars only reads a list of records or NDJSON"
        )
    reader = pl.read_ndjson if layout == "ndjson" else pl.read_json
    _rewind(source)
    df = reader(source)
    return df.head(nrows) if nrows is not None else df


def _read_polars(source: Any, file_type: str, **kwargs) -> pl.DataFrame:
    if file_type == "csv":
        return _read_polars_csv(source, **kwargs)
    if file_type == "excel":
        return _read_polars_excel(source, **kwargs)
    if file_type == "json":
        return _read_polars_json(source, **kwargs)
    if file_type == "parquet":
        nrows = kwargs.pop("nrows", None)
        if kwargs:
            raise TypeError(f"Options {sorted(kwargs)} are not supported by the polars Parquet reader")
        _rewind(source)
        return pl.read_parquet(source, n_rows=nrows)
    raise ValueError(f"Unsupported file type: {file_type}")


def _short_error(exc: Exception, limit: int = 200) -> str:
    text = f"{type(exc).__name__}: {exc}".strip().splitlines()[0]
    return text if len(text) <= limit else text[: limit - 3] + "..."


# ---------------------------------------------------------------------------
# Public API
# ---------------------------------------------------------------------------

def count_rows(source: Any, file_type: Optional[str] = None, **read_options) -> Optional[int]:
    """
    Number of data rows of a file without loading it, or ``None`` when that is not possible.

    Parquet files store it, delimited text and line-delimited JSON are scanned, and Excel
    sheets declare their size. A JSON array has to be read whole: ``None``. ``read_options``
    are those of :func:`read_file` (separator, encoding, header, sheet...).

    Blank lines of a delimited file count as rows, as polars reads them; pandas skips them.
    An Excel sheet may declare empty rows at its end; one that declares the maximum height of
    the format only has formatting applied to the whole sheet: ``None``.
    """
    file_type = file_type or detect_file_type(source)
    options = {key: value for key, value in read_options.items() if key != "nrows"}
    try:
        _rewind(source)
        if file_type == "parquet":
            return int(pq.ParquetFile(source).metadata.num_rows)
        if file_type == "csv":
            return _count_csv_rows(source, _with_default_separator(source, options))
        if file_type == "excel":
            return _count_excel_rows(source, options)
        if file_type == "json" and (options.get("lines") or _peek_json_layout(source) == "ndjson"):
            return _count_lines(source)
    except Exception as exc:  # the reader will explain what is wrong with the file
        debug_log(f"Rows could not be counted: {_short_error(exc)}", "IO")
    finally:
        _rewind(source)
    return None


def _count_csv_rows(source: Any, options: Dict[str, Any]) -> Optional[int]:
    translated = translate_csv_kwargs(options)
    encoding = str(translated.pop("encoding", None) or "utf8").lower().replace("_", "-")
    if encoding.startswith(("utf-16", "utf16", "utf-32", "utf32")):
        return None  # more than one byte per character: a line break cannot be told in the raw file
    for key in ("columns", "null_values"):
        translated.pop(key, None)
    # every column as text and lossy decoding: only the line breaks outside quotes matter
    lazy = pl.scan_csv(source, encoding="utf8-lossy", infer_schema_length=0, truncate_ragged_lines=True, **translated)
    return int(lazy.select(pl.len()).collect().item())


def _count_excel_rows(source: Any, options: Dict[str, Any]) -> Optional[int]:
    if set(options) - {"sheet_name", "header"}:
        return None
    sheet, header = options.get("sheet_name") or 0, options.get("header", 0)
    if not isinstance(sheet, (int, str)) or not (header is None or isinstance(header, int)):
        return None
    if Path(source_name(source) or "").suffix.lower() == ".xls":
        import xlrd

        with xlrd.open_workbook(os.fspath(source), on_demand=True) as old_book:
            height = old_book.sheet_by_index(sheet).nrows if isinstance(sheet, int) else \
                old_book.sheet_by_name(sheet).nrows
        limit = 65_536
    else:
        import openpyxl

        book = openpyxl.load_workbook(source, read_only=True)
        try:
            found = book.worksheets[sheet] if isinstance(sheet, int) else book[sheet]
            height = found.max_row
        finally:
            book.close()
        limit = 1_048_576
    if height is None or height >= limit:
        return None
    return max(height - (0 if header is None else header + 1), 0)


def _count_lines(source: Any) -> int:
    if hasattr(source, "read"):
        return sum(1 for line in source if line.strip())
    with open(os.fspath(source), "rb") as handle:
        return sum(1 for line in handle if line.strip())


def row_positions(total: int, nrows: int, take: str = "first", seed: int = 0) -> np.ndarray:
    """Positions, in order, of the rows that ``read_file(nrows=, take=, seed=)`` gives of a file of ``total`` rows."""
    if nrows >= total:
        return np.arange(total)
    if take == "random":
        return np.sort(np.random.default_rng(seed).choice(total, nrows, replace=False, shuffle=False))
    return np.arange(nrows) if take == "first" else np.arange(total - nrows, total)


def _compact(df: pl.DataFrame) -> pl.DataFrame:
    """The same polars data without memory it does not use: in one piece, and with its texts copied out of the
    blocks where they were read, which would stay in memory whole for a few of their texts."""
    df = df.rechunk()
    try:
        oldest = pl.CompatLevel.oldest()  # text stored one after another: converting to it copies only what is used
        texts = [pl.Series(name, df[name].to_arrow(compat_level=oldest))
                 for name, dtype in df.schema.items() if dtype == pl.String]
    except (AttributeError, TypeError, pa.ArrowException):  # older polars: correct, with more memory
        return df
    return df.with_columns(texts) if texts else df


def _holds_more(df: pl.DataFrame) -> bool:
    """True when a polars table keeps in memory much more than its own data."""
    try:
        return sum(frame_buffers(df).values()) > 2 * df.estimated_size() + (1 << 16)
    except Exception:  # an unusual type: keep it as it is
        return False


def _take_rows(df: Any, nrows: int, take: str, seed: int) -> Any:
    """The chosen rows of a DataFrame, in memory of their own (a slice would keep all of it alive)."""
    total = eng.shape(df)[0]
    if total <= nrows:
        return df
    positions = row_positions(total, nrows, take, seed)
    return _compact(df[positions]) if eng.is_polars(df) else df.iloc[positions].reset_index(drop=True)


_ROW = "__databroom_row"


def _scan_rows(source: Any, file_type: str, nrows: int, take: str, seed: int, kwargs: Dict[str, Any]) -> pl.DataFrame:
    """The last rows or random rows of a file with polars, without holding the rest in memory.

    Raises when polars cannot do it for this file: the caller then reads it whole."""
    _rewind(source)
    if file_type == "csv":
        options = translate_csv_kwargs(kwargs)
        options.setdefault("infer_schema_length", 10000)  # the same types as _read_polars_csv
        lazy = pl.scan_csv(source, **options)
    elif file_type == "parquet" and not kwargs:
        lazy = pl.scan_parquet(source)
    elif file_type == "json" and set(kwargs) <= {"lines"} and (kwargs.get("lines") or
                                                               _peek_json_layout(source) == "ndjson"):
        lazy = pl.scan_ndjson(source)
    else:
        raise TypeError("this file can only be read whole")
    total = int(lazy.select(pl.len()).collect().item())
    if take == "last":
        lazy = lazy.slice(max(total - nrows, 0), nrows)
    elif total > nrows:
        positions = pl.Series(row_positions(total, nrows, take, seed)).cast(pl.get_index_type())
        lazy = lazy.with_row_index(_ROW).filter(pl.col(_ROW).is_in(positions.implode())).drop(_ROW)
    df = _compact(lazy.collect(engine="streaming"))
    if df.height != min(nrows, total):
        raise ValueError("unexpected number of rows")
    return df


def read_file(
    source: Any,
    file_type: Optional[str] = None,
    engine: Optional[str] = eng.AUTO,
    threshold_mb: Optional[float] = None,
    nrows: Optional[int] = None,
    take: str = "first",
    seed: int = 0,
    **kwargs,
) -> Tuple[Any, LoadReport]:
    """
    Read a CSV / Excel / JSON / Parquet file (path or file-like object).

    The engine is chosen from the file size when engine="auto". If polars fails
    to read the file, the Parquet bridge is used (see module docstring).

    ``nrows`` gives only some rows, for every file type and engine: the first
    ones, the ``"last"`` ones or ``"random"`` ones (``take``), always in the order
    of the file. ``seed`` chooses the random rows: the same seed gives the same
    rows of the same file. The first rows of CSV, Excel and (with polars) Parquet
    files are read without the rest; the last and random rows need to go through
    the whole file, which polars does without holding it in memory and pandas
    loading it first.

    With polars, integer columns with missing values are read as Float64, the type
    pandas gives them (docs/engines.md).

    Returns:
        (DataFrame, LoadReport)
    """
    df, report = _read_file(source, file_type, engine, threshold_mb, nrows, take, seed, **kwargs)
    return eng.missing_integers_as_float(df), report


def _read_file(source, file_type, engine, threshold_mb, nrows, take, seed, **kwargs):
    file_type = file_type or detect_file_type(source)
    if file_type not in SUPPORTED_FILE_TYPES:
        raise ValueError(f"Unsupported file type: {file_type}")
    trust_pickle = kwargs.pop("trust_pickle", False)
    if nrows is not None and (isinstance(nrows, bool) or not isinstance(nrows, Integral) or nrows < 0):
        raise ValueError("nrows must be a whole number, 0 or more")
    if take not in TAKE:
        raise ValueError(f"take must be one of {TAKE}")
    if take != "first" and nrows is None:
        raise ValueError(f"take='{take}' needs nrows, the number of rows")
    if file_type == "csv":
        kwargs = _with_default_separator(source, kwargs)

    selected, reason, size_bytes = eng.select_engine(source, engine, threshold_mb, file_type=file_type)
    report = LoadReport(
        engine=selected,
        reason=reason,
        file_type=file_type,
        size_bytes=size_bytes,
        source_name=source_name(source),
        separator=(_given_separator(kwargs) or ",") if file_type == "csv" else None,
    )

    def chosen(data):
        if nrows is None:
            return data
        if take == "first" and eng.is_polars(data) and _holds_more(data):
            return _compact(data)  # some polars versions return the first rows in the blocks of many more
        return _take_rows(data, nrows, take, seed)

    if nrows is not None and take == "first" and file_type != "json":  # these readers can stop there
        limited = {**kwargs, "nrows": nrows}
    else:
        limited = kwargs

    if file_type == "pickle":
        df = chosen(eng.convert(read_pickle_table(source, trust_pickle), selected))
        debug_log(f"Loaded pickle - shape {df.shape}", "IO")
        return df, report

    if selected == eng.PANDAS:
        df = chosen(_read_pandas(source, file_type, **limited))
        debug_log(f"Loaded with pandas - shape {df.shape}", "IO")
        return df, report

    if take != "first":
        try:
            df = _scan_rows(source, file_type, nrows, take, seed, kwargs)
            debug_log(f"Scanned with polars - shape {df.shape}", "IO")
            return df, report
        except Exception as exc:
            debug_log(f"The file has to be read whole: {_short_error(exc)}", "IO")

    try:
        df = chosen(_read_polars(source, file_type, **dict(limited)))
        debug_log(f"Loaded with polars - shape {df.shape}", "IO")
        return df, report
    except Exception as exc:
        polars_error = _short_error(exc)
        debug_log(f"Polars could not read the file: {polars_error}", "IO")

    # Parquet bridge: pandas -> temporary Parquet -> polars
    pdf = make_arrow_safe(chosen(_read_pandas(source, file_type, **limited)))

    report.fallback_used = True
    report.fallback_reason = polars_error
    if nrows is not None:
        # Previews never write temp files
        debug_log(f"Read with pandas - shape {pdf.shape}", "IO")
        return pl.from_pandas(pdf), report

    temp_path = _new_temp_parquet_path(source)
    pdf.to_parquet(temp_path, compression="zstd", index=False)
    del pdf
    df = pl.read_parquet(temp_path)

    report.temp_parquet_path = str(temp_path)
    debug_log(f"Parquet bridge used - temp file {temp_path}, shape {df.shape}", "IO")
    return df, report


def to_clipboard(df: Any, excel: bool = True) -> None:
    """Copy a DataFrame to the system clipboard (tab separated, ready to paste in Excel)."""
    try:
        if eng.is_polars(df):
            _polars_csv_dates(df).write_clipboard(separator="\t" if excel else ",")
        else:
            df.to_clipboard(index=False, excel=excel)
    except Exception as exc:  # pyperclip / platform errors
        raise ValueError(f"The clipboard is not available on this system: {exc}") from exc


# Dates, times, date-times and durations in text files. Both engines write the same text: in JSON, ISO 8601
# (what pandas 4 will write by default), and in CSV and the clipboard, the text pandas writes (pandas files stay as
# they were before 1.0; polars writes the same).

_OBJECT_TEMPORAL = frozenset({"date", "datetime", "datetime64", "time", "timedelta", "timedelta64"})
_SECOND = 1_000_000_000


def _fraction(nanoseconds: pl.Expr) -> pl.Expr:
    """The fraction of a second as ``.fff``, ``.ffffff`` or ``.fffffffff``: the fewest of 3, 6 or 9 digits that keep
    it exact, and nothing for a whole second."""
    digits = nanoseconds.cast(pl.String).str.zfill(9)
    return (pl.when(nanoseconds == 0).then(pl.lit(""))
            .when(nanoseconds % 1_000_000 == 0).then(pl.concat_str([pl.lit("."), digits.str.slice(0, 3)]))
            .when(nanoseconds % 1_000 == 0).then(pl.concat_str([pl.lit("."), digits.str.slice(0, 6)]))
            .otherwise(pl.concat_str([pl.lit("."), digits])))


def _iso_text(column: pl.Expr, dtype: Any) -> pl.Expr:
    """ISO 8601 text of a temporal column: ``2024-01-31``, ``10:30:05``, ``2024-01-31T10:30:05.500`` (with
    ``-05:00`` when the column has a time zone: the local time and its offset) and ``P1DT2H0M0S`` (``-P...`` when
    negative). A missing value stays missing."""
    if dtype == pl.Date:
        return column.dt.to_string("%Y-%m-%d")
    if dtype == pl.Time:
        return pl.concat_str([column.dt.to_string("%H:%M:%S"), _fraction(column.dt.nanosecond())])
    if isinstance(dtype, pl.Datetime):
        parts = [column.dt.to_string("%Y-%m-%dT%H:%M:%S"), _fraction(column.dt.nanosecond())]
        if dtype.time_zone:
            parts.append(column.dt.to_string("%:z"))
        return pl.concat_str(parts)
    total = column.dt.total_nanoseconds()  # a Duration
    size = total.abs()
    return pl.concat_str([
        pl.when(total < 0).then(pl.lit("-")).otherwise(pl.lit("")), pl.lit("P"),
        (size // (86_400 * _SECOND)).cast(pl.String), pl.lit("DT"),
        (size // (3_600 * _SECOND) % 24).cast(pl.String), pl.lit("H"),
        (size // (60 * _SECOND) % 60).cast(pl.String), pl.lit("M"),
        (size // _SECOND % 60).cast(pl.String), _fraction(size % _SECOND), pl.lit("S"),
    ])


def _polars_iso_dates(df: pl.DataFrame) -> pl.DataFrame:
    columns = [_iso_text(pl.col(name), dtype).alias(name) for name, dtype in df.schema.items() if dtype.is_temporal()]
    return df.with_columns(columns) if columns else df


def _is_temporal(series: pd.Series) -> bool:
    dtype = series.dtype
    if pd.api.types.is_datetime64_any_dtype(dtype) or pd.api.types.is_timedelta64_dtype(dtype):
        return True
    if isinstance(dtype, pd.ArrowDtype):
        return pa.types.is_temporal(dtype.pyarrow_dtype)
    return dtype == object and pd.api.types.infer_dtype(series, skipna=True) in _OBJECT_TEMPORAL


def _pandas_iso_dates(df: pd.DataFrame) -> pd.DataFrame:
    """The temporal columns of a pandas DataFrame as the ISO text polars columns get (the same code writes it).
    A column polars cannot hold (for instance date-times with several time zones) is left to pandas."""
    out = None
    for position in range(df.shape[1]):
        series = df.iloc[:, position]
        if not _is_temporal(series):
            continue
        try:
            text = _polars_iso_dates(pl.from_pandas(series.rename("v")).to_frame()).to_series()
        except Exception:  # pandas writes it, as ISO text too (date_format="iso")
            continue
        out = df.copy(deep=False) if out is None else out
        out.isetitem(position, pd.Series(text.to_list(), index=series.index, dtype=object))
    return df if out is None else out


def _polars_csv_dates(df: pl.DataFrame) -> pl.DataFrame:
    """The temporal columns of a polars DataFrame as the text pandas writes for them in a CSV file (pandas itself
    formats them: its rules depend on the whole column, for instance only the date when every time is midnight)."""
    columns = []
    for name, dtype in df.schema.items():
        if not dtype.is_temporal():
            continue
        lines = df.get_column(name).to_pandas().to_frame("v").to_csv(index=False, header=False, lineterminator="\n")
        # one value per line; a missing one is "" (pandas quotes an empty value when it is the whole line)
        values = [None if line in ("", '""') else line for line in lines.split("\n")[:-1]]
        columns.append(pl.Series(name, values, dtype=pl.String))
    return df.with_columns(columns) if columns else df


def write_file(df: Any, path: str, compression: Optional[str] = "zstd") -> str:
    """Write a pandas or polars DataFrame; the format is taken from the extension.

    Both engines write the same dates: ISO 8601 text in JSON (``2024-01-31T10:30:00``, ``2024-01-31``,
    ``P1DT2H0M0S`` for durations; a time zone keeps its local time and offset, ``-05:00``), and in CSV the text
    pandas writes (``2024-01-31 10:30:00``; only the date when every time in the column is midnight)."""
    ext = Path(path).suffix.lower()
    polars_df = eng.is_polars(df)

    if ext == ".csv":
        if polars_df:
            _polars_csv_dates(df).write_csv(path)
        else:
            df.to_csv(path, index=False)
    elif ext in (".xlsx", ".xls"):
        eng.to_pandas(df).to_excel(path, index=False)
    elif ext == ".json":
        if polars_df:
            _polars_iso_dates(df).write_json(path)
        else:
            _pandas_iso_dates(df).to_json(path, orient="records", indent=2, date_format="iso")
    elif ext in (".parquet", ".pq"):
        codec = _parquet_compression(compression)
        if polars_df:
            df.write_parquet(path, compression=codec or "uncompressed")
        else:
            make_arrow_safe(df).to_parquet(path, compression=codec, index=False)
    else:
        raise ValueError(f"Unsupported output format: {ext}")
    return str(path)


def to_parquet_bytes(df: Any, compression: Optional[str] = "zstd") -> bytes:
    """Serialize a pandas or polars DataFrame to Parquet bytes (for downloads)."""
    buffer = io.BytesIO()
    codec = _parquet_compression(compression)
    if eng.is_polars(df):
        df.write_parquet(buffer, compression=codec or "uncompressed")
    else:
        make_arrow_safe(df).to_parquet(buffer, compression=codec, index=False)
    return buffer.getvalue()


def to_csv_bytes(df: Any) -> bytes:
    """The table as UTF-8 CSV bytes, without the index (for downloads); dates as :func:`write_file` writes them."""
    if eng.is_polars(df):
        return _polars_csv_dates(df).write_csv().encode("utf-8")
    return df.to_csv(index=False).encode("utf-8")


def save_parquet_copy(temp_path: str, destination: str) -> str:
    """Copy a (temporary) Parquet file to a permanent destination."""
    destination_path = Path(destination)
    if destination_path.suffix.lower() not in (".parquet", ".pq"):
        destination_path = destination_path.with_suffix(".parquet")
    destination_path.parent.mkdir(parents=True, exist_ok=True)
    shutil.copyfile(temp_path, destination_path)
    return str(destination_path)


def default_parquet_path(input_path: str) -> str:
    """Where :func:`convert_to_parquet` writes by default: the same name with ``.parquet``
    (``_converted.parquet`` when the input already is one)."""
    path = Path(input_path)
    target = path.with_suffix(".parquet")
    if target == path:
        target = path.with_name(f"{path.stem}_converted.parquet")
    return str(target)


def convert_to_parquet(
    input_path: str,
    output_path: Optional[str] = None,
    engine: Optional[str] = eng.AUTO,
    compression: Optional[str] = "zstd",
    threshold_mb: Optional[float] = None,
    **read_kwargs,
) -> str:
    """
    Convert a CSV / Excel / JSON / Parquet / pickle file to Parquet and return the output path.

    Large CSV files on the polars engine are streamed (scan_csv -> sink_parquet),
    so they never need to fit in memory. Pickle files need ``trust_pickle=True``.
    """
    input_path = os.fspath(input_path)
    if not os.path.exists(input_path):
        raise FileNotFoundError(f"Input file not found: {input_path}")

    output_path = os.fspath(output_path) if output_path else default_parquet_path(input_path)
    if Path(output_path).suffix.lower() not in (".parquet", ".pq"):
        output_path = str(Path(output_path).with_suffix(".parquet"))
    if os.path.abspath(output_path) == os.path.abspath(input_path):
        raise ValueError("Output path must be different from the input path")
    Path(output_path).parent.mkdir(parents=True, exist_ok=True)

    file_type = detect_file_type(input_path)
    codec = _parquet_compression(compression)
    selected, reason, _ = eng.select_engine(input_path, engine, threshold_mb, file_type=file_type)
    debug_log(f"convert_to_parquet: {input_path} -> {output_path} using {selected} ({reason})", "IO")

    if file_type == "csv":
        read_kwargs = _with_default_separator(input_path, read_kwargs)

    if selected == eng.POLARS and file_type == "csv":
        try:
            options = translate_csv_kwargs(read_kwargs)
            options.pop("n_rows", None)
            options.setdefault("infer_schema_length", 10000)
            pl.scan_csv(input_path, **options).sink_parquet(output_path, compression=codec or "uncompressed")
            debug_log("CSV streamed to Parquet with polars", "IO")
            return output_path
        except Exception as exc:
            debug_log(f"Streaming conversion failed ({_short_error(exc)}); reading the file instead", "IO")

    if file_type == "pickle":  # written by the library it was made with, so no type changes on the way
        df = read_pickle_table(input_path, read_kwargs.get("trust_pickle", False))
    else:
        df, _ = read_file(input_path, file_type=file_type, engine=selected, **read_kwargs)
    write_file(df, output_path, compression=compression)
    return output_path


# The public API (docs/public-api.md): kept through 1.x, see docs/compatibility.md
__all__ = [
    "SUPPORTED_FILE_TYPES", "EXTENSION_TO_TYPE", "JSON_LINES_EXTENSIONS", "PARQUET_COMPRESSIONS", "TAKE",
    "PICKLE_WARNING", "DatabroomFallbackWarning", "UntrustedPickleError", "LoadReport", "read_file",
    "write_file", "count_rows", "row_positions", "detect_file_type", "is_delimited", "sniff_separator",
    "default_separator", "mixed_columns", "read_pickle_table", "convert_to_parquet", "save_parquet_copy",
    "default_parquet_path", "to_parquet_bytes", "to_csv_bytes", "to_clipboard",
]
