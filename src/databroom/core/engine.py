# databroom/core/engine.py
"""
Engine selection and backend-agnostic DataFrame helpers.

Databroom can run every operation on either pandas or polars. This module decides
which engine to use when loading a file (based on its size) and offers small
helpers that work the same way on both DataFrame types, so the rest of the code
base does not need to care which one it is holding.
"""

import os
from typing import Any, Dict, List, Optional, Tuple

import pandas as pd
import polars as pl

from databroom.core.debug_logger import debug_log

PANDAS = "pandas"
POLARS = "polars"
AUTO = "auto"
VALID_ENGINES = (AUTO, PANDAS, POLARS)

DEFAULT_POLARS_THRESHOLD_MB = 50.0
THRESHOLD_ENV_VAR = "DATABROOM_POLARS_THRESHOLD_MB"


# ---------------------------------------------------------------------------
# Engine selection
# ---------------------------------------------------------------------------

def get_threshold_mb(threshold_mb: Optional[float] = None) -> float:
    """Resolve the polars size threshold: explicit value > env var > default."""
    if threshold_mb is not None:
        return float(threshold_mb)
    env_value = os.environ.get(THRESHOLD_ENV_VAR)
    if env_value:
        try:
            return float(env_value)
        except ValueError:
            debug_log(f"Ignoring invalid {THRESHOLD_ENV_VAR}={env_value!r}", "ENGINE")
    return DEFAULT_POLARS_THRESHOLD_MB


def get_file_size_bytes(source: Any) -> Optional[int]:
    """Return the size in bytes of a file path or file-like object (None if unknown)."""
    # uploaded file objects (web frameworks) expose .size
    size = getattr(source, "size", None)
    if isinstance(size, int):
        return size

    if hasattr(source, "seek") and hasattr(source, "tell"):
        try:
            position = source.tell()
            source.seek(0, os.SEEK_END)
            end = source.tell()
            source.seek(position)
            return int(end)
        except Exception:
            return None

    try:
        return os.path.getsize(os.fspath(source))
    except (OSError, TypeError):
        return None


PARQUET_SAMPLE_ROWS = 10_000


def get_parquet_data_size_bytes(source: Any) -> Optional[int]:
    """
    Estimated in-memory size of a Parquet file's data.

    Parquet is compressed and dictionary-encoded, so its file size badly
    underestimates the data (a 66 MB CSV becomes a ~6 MB Parquet). The estimate
    reads the row count from the footer and extrapolates the in-memory size of
    the first rows, which keeps the engine choice consistent after converting a
    large CSV to Parquet.
    """
    name = getattr(source, "name", None) if not isinstance(source, (str, os.PathLike)) else os.fspath(source)
    if not isinstance(name, str) or not name.lower().endswith((".parquet", ".pq")):
        return None

    position = source.tell() if hasattr(source, "tell") else None
    try:
        import pyarrow.parquet as pq

        total_rows = pq.read_metadata(source).num_rows
        if position is not None:
            source.seek(0)
        sample = pl.read_parquet(source, n_rows=PARQUET_SAMPLE_ROWS)
        if total_rows == 0 or sample.height == 0:
            return int(sample.estimated_size())
        return int(sample.estimated_size() * total_rows / sample.height)
    except Exception as exc:
        debug_log(f"Could not estimate Parquet data size: {exc}", "ENGINE")
        return None
    finally:
        if position is not None:
            source.seek(position)


def normalize_engine(engine: Optional[str]) -> str:
    """Validate and normalize an engine name."""
    value = (engine or AUTO).lower().strip()
    if value not in VALID_ENGINES:
        raise ValueError(f"Unknown engine '{engine}'. Use one of: {', '.join(VALID_ENGINES)}")
    return value


def select_engine(
    source: Any,
    engine: Optional[str] = AUTO,
    threshold_mb: Optional[float] = None,
    file_type: Optional[str] = None,
) -> Tuple[str, str, Optional[int]]:
    """
    Decide which engine to use for a file.

    With ``engine="auto"``, Excel files open with polars whatever their size (polars reads them many times faster,
    docs/benchmarks.md); other files open with polars from the size threshold up, and with pandas below it.
    ``file_type`` is the type :mod:`databroom.core.file_io` gives the file; without it, it comes from the name.

    Returns:
        (engine, reason, size_bytes)
    """
    requested = normalize_engine(engine)
    size_bytes = get_file_size_bytes(source)

    if requested != AUTO:
        reason = f"engine forced to {requested}"
    elif (file_type or _file_type(source)) == "excel":
        requested = POLARS
        reason = "Excel files open with polars, much faster than pandas at every size"
    else:
        threshold = get_threshold_mb(threshold_mb)
        # Parquet: compare the uncompressed data size, not the (compressed) file size
        data_size = get_parquet_data_size_bytes(source)
        measured = data_size if data_size is not None else size_bytes
        label = f"~{format_size(measured)} in memory" if data_size is not None else format_size(measured)
        if measured is None:
            requested = PANDAS
            reason = "file size unknown, defaulting to pandas"
        elif measured >= threshold * 1024 ** 2:
            requested = POLARS
            reason = f"{label} >= {threshold:g} MB threshold"
        else:
            requested = PANDAS
            reason = f"{label} < {threshold:g} MB threshold"

    debug_log(f"Engine selected: {requested} ({reason})", "ENGINE")
    return requested, reason, size_bytes


def _file_type(source: Any) -> Optional[str]:
    from databroom.core.file_io import EXTENSION_TO_TYPE, source_name

    name = source_name(source)
    return EXTENSION_TO_TYPE.get(os.path.splitext(name)[1].lower()) if name else None


def format_size(size_bytes: Optional[float]) -> str:
    """Human readable file size."""
    if size_bytes is None:
        return "unknown size"
    size = float(size_bytes)
    for unit in ["B", "KB", "MB", "GB"]:
        if size < 1024.0:
            return f"{size:.1f} {unit}"
        size /= 1024.0
    return f"{size:.1f} TB"


# ---------------------------------------------------------------------------
# Backend detection
# ---------------------------------------------------------------------------

def is_pandas(df: Any) -> bool:
    """Whether ``df`` is a pandas DataFrame."""
    return isinstance(df, pd.DataFrame)


def is_polars(df: Any) -> bool:
    """Whether ``df`` is a polars DataFrame."""
    return isinstance(df, pl.DataFrame)


def is_dataframe(df: Any) -> bool:
    """Whether ``df`` is a pandas or a polars DataFrame."""
    return is_pandas(df) or is_polars(df)


def detect_backend(df: Any) -> str:
    """``"pandas"`` or ``"polars"`` (ValueError for anything else)."""
    if is_polars(df):
        return POLARS
    if is_pandas(df):
        return PANDAS
    raise ValueError("Input must be a pandas or polars DataFrame")


def ensure_dataframe(df: Any) -> None:
    if not is_dataframe(df):
        raise ValueError("Input must be a pandas or polars DataFrame")


# ---------------------------------------------------------------------------
# Backend-agnostic helpers
# ---------------------------------------------------------------------------

_PANDAS_COPY_ON_WRITE = int(pd.__version__.split(".")[0]) >= 3  # always on since pandas 3


def copy_df(df):
    """
    An independent copy of a DataFrame: changing one never changes the other.

    It takes no memory until one of them changes, except with pandas < 3, which
    has to copy everything.
    """
    if is_polars(df):
        return df.clone()
    return df.copy(deep=not _PANDAS_COPY_ON_WRITE)


def separate_view(df):
    """
    The same data in a DataFrame of its own, to read it in another thread at the same time. Nothing is copied.

    pandas builds tables to look up labels the first time they are needed and every copy of a DataFrame shares them,
    even while they are half built; this one has its own.
    """
    if is_polars(df):
        return df
    view = df.copy(deep=False)
    view.index, view.columns = _separate_index(df.index), _separate_index(df.columns)
    return view


def _separate_index(index: pd.Index) -> pd.Index:
    if isinstance(index, pd.RangeIndex):
        return pd.RangeIndex(index.start, index.stop, index.step, name=index.name)
    if isinstance(index, pd.MultiIndex):
        return index.copy(deep=True)
    return pd.Index(index.array, dtype=index.dtype, name=index.name, copy=False)


def shape(df) -> Tuple[int, int]:
    """(rows, columns)."""
    return tuple(df.shape)  # type: ignore[return-value]


def columns(df) -> list:
    """Column names, in order."""
    return list(df.columns)


def is_empty(df) -> bool:
    """Whether the table is empty (pandas ``DataFrame.empty``, polars ``is_empty()``)."""
    return df.is_empty() if is_polars(df) else df.empty


def _polars_missing_exprs(df: "pl.DataFrame"):
    """One boolean expression per column: null, or NaN for float columns (pandas semantics)."""
    exprs = []
    for name, dtype in df.schema.items():
        expr = pl.col(name).is_null()
        if dtype.is_float():
            expr = expr | pl.col(name).is_nan()
        exprs.append(expr.alias(name))
    return exprs


def missing_counts(df) -> Dict[str, int]:
    """Missing values per column (null + NaN, matching pandas isnull())."""
    if is_polars(df):
        if df.width == 0:
            return {}
        counts = df.select([e.sum() for e in _polars_missing_exprs(df)])
        return {k: int(v[0]) for k, v in counts.to_dict(as_series=False).items()}
    return {str(k): int(v) for k, v in df.isnull().sum().items()}


def total_missing(df) -> int:
    """Missing cells in the whole table (null + NaN)."""
    return int(sum(missing_counts(df).values()))


def percent_missing(df) -> float:
    """Average percentage of missing cells (same formula as df.isnull().mean().mean() * 100)."""
    rows, cols = shape(df)
    if rows == 0 or cols == 0:
        return float("nan") if is_pandas(df) else 0.0
    if is_pandas(df):
        return float(df.isnull().mean().mean() * 100)
    return total_missing(df) / (rows * cols) * 100


def memory_bytes(df) -> int:
    """Memory the data uses, in bytes (pandas ``memory_usage(deep=True)``, polars ``estimated_size()``)."""
    if is_polars(df):
        return int(df.estimated_size())
    return int(df.memory_usage(deep=True).sum())


def duplicate_count(df) -> int:
    """Rows that repeat an earlier row (as pandas ``duplicated().sum()``)."""
    if is_polars(df):
        if df.height == 0:
            return 0
        # Count rows that repeat an earlier row (same as pandas duplicated().sum())
        return int(df.height - df.unique(maintain_order=True).height)
    return int(df.duplicated().sum())


def dtype_summary(df) -> Dict[str, int]:
    """Number of columns of each dtype (engine-native names)."""
    summary: Dict[str, int] = {}
    dtypes = df.dtypes if is_polars(df) else list(df.dtypes)
    for dtype in dtypes:
        key = str(dtype)
        summary[key] = summary.get(key, 0) + 1
    return summary


def column_dtypes(df) -> List[str]:
    """One dtype string per column, in column order (engine-native names)."""
    return [str(dtype) for dtype in (df.dtypes if is_polars(df) else list(df.dtypes))]


def missing_integers_as_float(df):
    """Integer columns with missing values as float (polars Float64, pandas float64), the type pandas gives them
    with NumPy, so both engines give the same types (docs/engines.md). Databroom applies it on reading, to the data
    it is given and after every step. Other data is returned as is."""
    if is_polars(df):
        from databroom.core.backends.polars.table import missing_integers_as_float as _as_float

        return _as_float(df)
    if is_pandas(df):
        from databroom.core.backends.pandas.table import missing_integers_as_float as _as_float_pandas

        return _as_float_pandas(df)
    return df


def schema(df) -> Dict[str, str]:
    """Column name -> dtype string (engine-native names), in column order."""
    return dict(zip(columns(df), column_dtypes(df)))


def replace_columns(df, sub):
    """Return df with the columns of ``sub`` (same number of rows) replacing its own."""
    if is_polars(df):
        return df.with_columns(sub.get_columns())
    result = df.copy()
    for col in sub.columns:
        result[col] = sub[col].to_numpy()
    return result


def head(df, n: int = 5):
    """The first ``n`` rows."""
    return df.head(n)


def to_pandas(df) -> pd.DataFrame:
    """The table as a pandas DataFrame (a pandas one is returned as is)."""
    if is_polars(df):
        return df.to_pandas()
    return df


def to_polars(df) -> pl.DataFrame:
    """The table as a polars DataFrame (a polars one is returned as is)."""
    if is_pandas(df):
        return pl.from_pandas(df)
    return df


def convert(df, target: str):
    """Convert a DataFrame to the target engine ('pandas' or 'polars')."""
    if target == PANDAS:
        return to_pandas(df)
    if target == POLARS:
        return to_polars(df)
    raise ValueError(f"Unknown target engine '{target}'")


# The public API (docs/public-api.md): kept through 1.x, see docs/compatibility.md
__all__ = [
    "PANDAS", "POLARS", "AUTO", "VALID_ENGINES", "DEFAULT_POLARS_THRESHOLD_MB", "THRESHOLD_ENV_VAR",
    "get_threshold_mb", "get_file_size_bytes", "normalize_engine", "select_engine", "format_size",
    "is_pandas", "is_polars", "is_dataframe", "detect_backend", "copy_df", "shape", "columns",
    "column_dtypes", "schema", "is_empty", "missing_counts", "total_missing", "percent_missing",
    "memory_bytes", "duplicate_count", "dtype_summary", "head", "to_pandas", "to_polars", "convert",
]
