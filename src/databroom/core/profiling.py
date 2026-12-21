# databroom/core/profiling.py
"""
Profile: the schema of a DataFrame and basic statistics of each column.

Computed on every row (never on a sample), with the same results on pandas and
polars::

    from databroom.core.profiling import profile_data

    report = profile_data(broom)          # a Broom or a DataFrame
    report.duplicate_rows, report.missing_percent
    report.columns[0].unique, report.columns[0].top

``to_dict()`` returns plain JSON values, for interfaces. Distributions,
correlations and outliers are out of scope.
"""

from __future__ import annotations

import datetime as _dt
import math
from dataclasses import asdict, dataclass, field
from decimal import Decimal
from typing import Any, Dict, Iterable, List, Optional, Tuple

import numpy as np
import pandas as pd
import polars as pl

from databroom.core import engine as eng
from databroom.core.backends.common import dtype_category

#: Values of :attr:`ColumnProfile.category`.
CATEGORIES = ("integer", "float", "boolean", "datetime", "text", "category", "mixed", "other")

_NUMERIC = ("integer", "float")


@dataclass
class ColumnProfile:
    """One column. Values (``min``, ``max``, ``top``) are JSON scalars: numbers, booleans, or text (ISO for
    dates; ``"inf"`` / ``"-inf"`` for infinite numbers)."""

    name: str
    dtype: str  # engine-native name
    category: str  # one of CATEGORIES
    missing: int  # null and NaN
    missing_percent: float
    unique: Optional[int]  # distinct values without the missing ones; None when they cannot be compared
    min: Any = None  # numbers and dates
    max: Any = None
    mean: Any = None  # numbers
    #: Most frequent values of the other columns, as ``{"value", "count"}`` (ties: first to appear first).
    top: List[Dict[str, Any]] = field(default_factory=list)


@dataclass
class DataProfile:
    """What :func:`profile_data` returns."""

    engine: str
    rows: int
    total_columns: int
    missing: int  # missing cells
    missing_percent: float  # of all the cells
    duplicate_rows: Optional[int]  # rows equal to an earlier one; None when rows cannot be compared
    memory_bytes: int
    columns: List[ColumnProfile] = field(default_factory=list)

    def to_dict(self) -> Dict[str, Any]:
        """The profile as JSON data."""
        return asdict(self)


def _scalar(value: Any) -> Any:
    """A value as a JSON scalar (``None`` for missing ones)."""
    if hasattr(value, "item") and not isinstance(value, (str, bytes)):
        value = value.item()  # numpy scalar
    if value is None or value is pd.NaT or value is pd.NA:
        return None
    if isinstance(value, Decimal):
        value = float(value)
    if isinstance(value, float):
        if math.isnan(value):
            return None
        return value if math.isfinite(value) else str(value)
    if isinstance(value, _dt.datetime) and value.tzinfo is None and value.time() == _dt.time(0):
        return value.date().isoformat()
    if isinstance(value, (_dt.date, _dt.datetime)):
        return value.isoformat()
    if isinstance(value, (bool, int, str)):
        return value
    return str(value)


def _percent(part: int, total: int) -> float:
    return part / total * 100 if total else 0.0


def _top(values: Iterable[Any], counts: Iterable[Any]) -> List[Dict[str, Any]]:
    return [{"value": _scalar(value), "count": int(count)} for value, count in zip(values, counts)]


# ---------------------------------------------------------------------------
# pandas
# ---------------------------------------------------------------------------

def _pandas_category(series: pd.Series) -> str:
    category = dtype_category(series.dtype)
    if category != "text" or isinstance(series.dtype, pd.StringDtype):
        return category
    if series.dtype != object:
        return "other"  # timedelta, period, ...
    inferred = pd.api.types.infer_dtype(series, skipna=True)
    return "text" if inferred in ("string", "empty") else "mixed"


def _pandas_column(series: pd.Series, top: int) -> Tuple[str, Dict[str, Any]]:
    category = _pandas_category(series)
    stats: Dict[str, Any] = {"missing": int(series.isna().sum()), "unique": None}
    try:
        codes, uniques = pd.factorize(series)  # in order of appearance; -1 for missing values
    except TypeError:  # lists, dicts: values that cannot be compared
        return category, stats
    stats["unique"] = len(uniques)
    if len(uniques) == 0:
        return category, stats
    if category in _NUMERIC or category == "datetime":
        stats["min"], stats["max"] = _scalar(series.min()), _scalar(series.max())
        if category in _NUMERIC:
            stats["mean"] = _scalar(series.mean())
    elif top:
        counts = np.bincount(codes[codes >= 0])
        order = np.argsort(-counts, kind="stable")[:top]
        stats["top"] = _top([uniques[i] for i in order], counts[order])
    return category, stats


def _pandas_duplicates(df: pd.DataFrame) -> Optional[int]:
    try:
        return eng.duplicate_count(df)
    except TypeError:
        return None


# ---------------------------------------------------------------------------
# polars
# ---------------------------------------------------------------------------

def _comparable(dtype: pl.DataType) -> bool:
    return not (dtype.is_nested() or dtype == pl.Object)


def _polars_category(dtype: pl.DataType) -> str:
    category = dtype_category(dtype)
    if category == "text" and dtype not in (pl.String, pl.Null):
        return "other"  # time, duration, lists, ...
    return category


def _polars_column(series: pl.Series, top: int) -> Tuple[str, Dict[str, Any]]:
    """``series`` has null instead of NaN."""
    category = _polars_category(series.dtype)
    stats: Dict[str, Any] = {"missing": int(series.null_count()), "unique": None}
    if not _comparable(series.dtype):
        return category, stats
    values = series.drop_nulls()
    stats["unique"] = int(values.n_unique()) if len(values) else 0
    if len(values) == 0:
        return category, stats
    if category in _NUMERIC or category == "datetime":
        stats["min"], stats["max"] = _scalar(values.min()), _scalar(values.max())
        if category in _NUMERIC:
            stats["mean"] = _scalar(values.mean())
    elif top:
        counts = (
            values.alias("value").to_frame().group_by("value", maintain_order=True).agg(pl.len().alias("count"))
            .sort("count", descending=True, maintain_order=True).head(top)
        )
        stats["top"] = _top(counts["value"].to_list(), counts["count"].to_list())
    return category, stats


def _polars_duplicates(df: pl.DataFrame) -> Optional[int]:
    if any(dtype == pl.Object for dtype in df.dtypes):
        return None
    try:
        return eng.duplicate_count(df)
    except pl.exceptions.PolarsError:  # a nested type this polars cannot compare
        return None


# ---------------------------------------------------------------------------

def profile_data(data: Any, top: int = 5) -> DataProfile:
    """
    Schema and basic statistics of ``data`` (a Broom or a DataFrame), which is not changed.

    Every row is read. ``top`` is how many frequent values to list for the columns that are neither numbers
    nor dates (0: none). Null and NaN both count as missing, and a missing value equals another one when
    duplicate rows are counted.
    """
    if isinstance(top, bool) or not isinstance(top, int) or top < 0:
        raise ValueError("top must be a whole number, 0 or more")
    df = data.get_df() if hasattr(data, "get_df") else data
    eng.ensure_dataframe(df)
    rows, width = eng.shape(df)
    memory = eng.memory_bytes(df)
    dtypes = eng.column_dtypes(df)
    if eng.is_polars(df):
        floats = [name for name, dtype in df.schema.items() if dtype.is_float()]
        clean = df.with_columns(pl.col(floats).fill_nan(None)) if floats else df
        duplicates = _polars_duplicates(clean)
        results = [_polars_column(series, top) for series in clean.get_columns()]
    else:
        duplicates = _pandas_duplicates(df)
        results = [_pandas_column(df.iloc[:, position], top) for position in range(width)]
    columns = [
        ColumnProfile(name=str(name), dtype=dtype, category=category,
                      missing_percent=_percent(stats["missing"], rows), **stats)
        for name, dtype, (category, stats) in zip(eng.columns(df), dtypes, results)
    ]
    missing = sum(column.missing for column in columns)
    return DataProfile(engine=eng.detect_backend(df), rows=rows, total_columns=width, missing=missing,
                       missing_percent=_percent(missing, rows * width), duplicate_rows=duplicates,
                       memory_bytes=memory, columns=columns)


# The public API (docs/public-api.md): kept through 1.x, see docs/compatibility.md
__all__ = [
    "CATEGORIES", "ColumnProfile", "DataProfile", "profile_data",
]
