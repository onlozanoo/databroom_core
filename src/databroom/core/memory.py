# databroom/core/memory.py
"""
How much memory several DataFrames take together.

The states of a history share the columns a step did not change (always on
polars; on pandas since version 3, with copy-on-write), so adding up their
sizes would count the same memory many times. :func:`frame_buffers` gives the
memory blocks behind a DataFrame, each with its address: blocks with the same
address are the same memory.
"""

import sys
from functools import partial
from typing import Any, Callable, Dict, Hashable, Optional

import numpy as np
import pandas as pd
import polars as pl

from databroom.core import engine as eng


def available_memory() -> Optional[int]:
    """Memory this computer can still give without taking it from other programs, in bytes. ``None``: not known here."""
    if sys.platform == "win32":
        import ctypes

        class Status(ctypes.Structure):
            _fields_ = [("length", ctypes.c_ulong), ("load", ctypes.c_ulong)] + [
                (name, ctypes.c_ulonglong) for name in ("total", "available", "total_page", "available_page",
                                                        "total_virtual", "available_virtual", "extended")]

        status = Status(length=ctypes.sizeof(Status))
        found = ctypes.windll.kernel32.GlobalMemoryStatusEx(ctypes.byref(status))
        return int(status.available) if found else None
    try:
        with open("/proc/meminfo", encoding="ascii") as lines:
            return next((int(line.split()[1]) * 1024 for line in lines if line.startswith("MemAvailable:")), None)
    except (OSError, ValueError, IndexError):
        return None


def _add_array(blocks: Dict[Hashable, int], values: np.ndarray) -> None:
    """The whole block ``values`` is (a part of): it stays in memory while any part of it is used."""
    while isinstance(values.base, np.ndarray):
        values = values.base
    if values.nbytes:
        blocks[values.__array_interface__["data"][0]] = int(values.nbytes)


def _add_arrow(blocks: Dict[Hashable, int], export: Callable[[], Any]) -> None:
    """The buffers of an Arrow view of a column. Asked for twice: when the view is in fact a copy, its
    addresses change (they say nothing about the column), and the column counts as memory of its own."""
    views = [export(), export()]
    found = [{buffer.address: int(buffer.size) for chunk in getattr(view, "chunks", [view])
              for buffer in chunk.buffers() if buffer is not None and buffer.size} for view in views]
    if found[0].keys() != found[1].keys():
        raise TypeError("the column cannot be read without copying it")
    blocks.update(found[0])


def _add_pandas_column(blocks: Dict[Hashable, int], series: pd.Series) -> None:
    array: Any = series.array
    if isinstance(series.dtype, np.dtype):
        values = array.asi8 if hasattr(array, "asi8") else series.to_numpy()
        _add_array(blocks, values)
        if series.dtype == object and len(values):  # the Python objects it points to
            objects = int(series.memory_usage(index=False, deep=True)) - int(values.nbytes)
            blocks[("objects", values.__array_interface__["data"][0])] = objects
    elif hasattr(array, "asi8"):  # dates with a time zone
        _add_array(blocks, array.asi8)
    elif isinstance(array, pd.Categorical):
        _add_array(blocks, array.codes)
    elif hasattr(array, "_data") and hasattr(array, "_mask"):  # nullable numbers and booleans
        _add_array(blocks, array._data)
        _add_array(blocks, array._mask)
    elif hasattr(array, "__arrow_array__"):
        _add_arrow(blocks, array.__arrow_array__)
    else:
        raise TypeError(f"unknown array {type(array).__name__}")


def _add_polars_column(blocks: Dict[Hashable, int], series: pl.Series) -> None:
    newest = pl.CompatLevel.newest()
    for chunk in series.to_physical().get_chunks():  # several chunks together would be copied into one
        _add_arrow(blocks, partial(chunk.to_arrow, compat_level=newest))


def frame_buffers(df: Any) -> Dict[Hashable, int]:
    """Memory blocks of ``df`` as ``{address: bytes}`` (valid while ``df`` exists). A column whose blocks
    cannot be told counts in full, as memory of its own."""
    blocks: Dict[Hashable, int] = {}
    polars = eng.is_polars(df)
    for position in range(eng.shape(df)[1]):
        series = df.to_series(position) if polars else df.iloc[:, position]
        column: Dict[Hashable, int] = {}
        try:
            (_add_polars_column if polars else _add_pandas_column)(column, series)
        except Exception:  # an unusual type, or an old version of pandas / polars / pyarrow
            size = series.estimated_size() if polars else series.memory_usage(index=False, deep=True)
            column = {object(): int(size)}
        blocks.update(column)
    return blocks
