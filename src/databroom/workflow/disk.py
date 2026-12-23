"""Results on disk, so that what took long is not computed again when it left the memory or in another session.

Each result is two files named after its identity and the versions that made it: the table as Parquet, and a small JSON
file with what is known of it, which is written last and is there also for the results whose table was not worth
writing. They can be deleted at any time: nothing else depends on them.

- A table comes back exactly as it was or it is not written: Parquet changes some types of pandas (dates in seconds,
  numbers kept as objects), so each table is checked first. There is no pickle.
- A file that was cut or changed counts as if it was not there. With a ``secret``, so does one it did not sign: results
  that come with a folder from another computer are not believed.
"""

import functools
import hashlib
import hmac
import io
import json
import math
import os
import re
import threading
import time
import uuid
from dataclasses import asdict
from importlib import metadata
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

import numpy as np
import pandas as pd
import polars as pl
import pyarrow as pa
import pyarrow.parquet as pq

from databroom.core import engine as eng
from databroom.core.snapshots import file_sha256
from databroom.workflow.cache import Known, digest
from databroom.workflow.limits import MB

DEFAULT_DISK_BYTES = 2048 * MB
FORMAT_NAME = "databroom-result"
FORMAT_VERSION = 1
MAX_RESULTS = 5000        # the small files count too
ABANDONED_SECONDS = 3600  # a file half written by a program that ended
_NAME = re.compile(r"[0-9a-f]{40}")


@functools.lru_cache(maxsize=None)
def _own_version() -> str:
    try:
        return metadata.version("databroom")
    except metadata.PackageNotFoundError:
        return ""


def _made_with() -> Dict[str, Any]:
    """What can make the same steps give something else: a result is only used with the same ones."""
    return {"databroom": _own_version(), "pandas": pd.__version__, "polars": pl.__version__, "pyarrow": pa.__version__,
            "polars_from_mb": eng.get_threshold_mb()}


# ---------------------------------------------------------------------------
# The same table, or nothing
# ---------------------------------------------------------------------------

class _NotTheSame(Exception):
    """Parquet would not give this table back as it is."""


def _missing_kind(values: np.ndarray) -> Optional[str]:
    """How a column of text says that a value is missing: ``nan``, ``none`` or ``None`` when it has none."""
    kinds = {"none" if value is None else "nan" if type(value) is float else "other"
             for value in values[pd.isna(values)]}
    if len(kinds) > 1 or "other" in kinds:
        raise _NotTheSame
    return kinds.pop() if kinds else None


def _checked_pandas(df: pd.DataFrame) -> Dict[str, Optional[str]]:
    """The columns of text kept as objects, with how each one says "missing"."""
    names = list(df.columns)
    plain_index = isinstance(df.index, pd.RangeIndex) or df.index.dtype == np.int64
    if (not names or not df.columns.is_unique or not all(type(name) is str for name in names) or df.attrs
            or df.columns.name is not None or df.index.name is not None or not plain_index):
        raise _NotTheSame
    texts: Dict[str, Optional[str]] = {}
    for name in names:
        column = df[name]
        if column.dtype == object:
            if pd.api.types.infer_dtype(column, skipna=True) not in ("string", "empty"):
                raise _NotTheSame
            texts[name] = _missing_kind(column.to_numpy())
        elif isinstance(column.array, pd.arrays.FloatingArray):
            if np.isnan(column.array._data[~column.array._mask]).any():  # told apart from missing only by pandas
                raise _NotTheSame
    empty = df.iloc[:0].drop(columns=list(texts) + _categorical(df))  # a file without rows has no categories
    again = _pandas_from(io.BytesIO(_pandas_bytes(empty)), {})
    if list(again.dtypes) != list(empty.dtypes) or again.columns.dtype != empty.columns.dtype:
        raise _NotTheSame
    return texts


def _categorical(df: pd.DataFrame) -> List[str]:
    return [name for name, dtype in zip(df.columns, df.dtypes) if isinstance(dtype, pd.CategoricalDtype)]


def _pandas_bytes(df: pd.DataFrame) -> bytes:
    buffer = io.BytesIO()
    pq.write_table(pa.Table.from_pandas(df), buffer)
    return buffer.getvalue()


def _pandas_from(source: Any, texts: Dict[str, Optional[str]]) -> pd.DataFrame:
    df = pq.read_table(source).to_pandas()
    for name, missing in texts.items():
        values = df[name].to_numpy(dtype=object, copy=True)
        values[pd.isna(values)] = None if missing == "none" else np.nan
        df[name] = pd.Series(values, index=df.index, dtype=object)
    return df


def _write(data: Any, path: Path) -> Dict[str, Optional[str]]:
    """Write ``data``. Returns what :func:`_read` needs besides the file."""
    if eng.is_polars(data):
        if not data.width:
            raise _NotTheSame
        buffer = io.BytesIO()
        data.head(0).write_parquet(buffer)
        buffer.seek(0)
        if pl.read_parquet(buffer).schema != data.schema:
            raise _NotTheSame
        data.write_parquet(path, compression="zstd")
        return {}
    texts = _checked_pandas(data)
    pq.write_table(pa.Table.from_pandas(data), path, compression="zstd")
    names = _categorical(data)
    if names and list(pq.read_table(path, columns=names).to_pandas().dtypes) != list(data[names].dtypes):
        raise _NotTheSame
    return texts


def _read(content: bytes, about: Dict[str, Any]) -> Any:
    if about["engine"] == eng.POLARS:
        return pl.read_parquet(io.BytesIO(content))
    return _pandas_from(io.BytesIO(content), about["texts"])


# ---------------------------------------------------------------------------
# The folder
# ---------------------------------------------------------------------------

class DiskCache:
    """Results kept as files in ``folder``, up to ``max_bytes``; the least recently used go first. Give it to a
    :class:`MemoryCache`. ``secret``: signs what it writes, and then only what it signed is used."""

    def __init__(self, folder: Any, max_bytes: int = DEFAULT_DISK_BYTES, secret: Optional[bytes] = None):
        self.folder = Path(folder)
        self.max_bytes = max_bytes
        self._secret = secret
        self._limit: Optional[int] = None  # of the run under way, in place of max_bytes
        self._total: Optional[Tuple[int, int]] = None  # (files, bytes), once counted
        self._lock = threading.RLock()

    def usage(self) -> Dict[str, int]:
        """``results`` (tables on disk) and ``bytes`` (all its files)."""
        found = self._listed()
        return {"results": sum(1 for item in found.values() if item[2]),
                "bytes": sum(item[1] for item in found.values())}

    def clear(self) -> None:
        """Delete its files, and only them."""
        with self._lock:
            for name in self._listed():
                self._delete(name)
            self._total = None

    def shrink(self) -> None:
        """Delete the least recently used results until they are within ``max_bytes``."""
        self._shrink(self.max_bytes)

    # -- names and files ---------------------------------------------------------------------------
    @staticmethod
    def _name(key: str) -> str:
        return digest({"key": key, "made_with": _made_with()})[:40]

    def _files(self, key: str) -> List[Path]:
        name = self._name(key)
        return [path for path in (self.folder / f"{name}.json", self.folder / f"{name}.parquet") if path.exists()]

    def _delete(self, name: str) -> None:
        for suffix in (".json", ".parquet"):
            try:
                (self.folder / f"{name}{suffix}").unlink(missing_ok=True)
            except OSError:  # in use, or not ours to delete: it is tried again the next time there is no room
                pass

    def _listed(self) -> Dict[str, Tuple[float, int, bool]]:
        """name -> (last use, bytes, has a table) of every result; what was left half written is deleted."""
        found: Dict[str, Tuple[float, int, bool]] = {}
        tables: Dict[str, Tuple[float, int]] = {}
        try:
            with os.scandir(self.folder) as files:
                for file in files:
                    name, suffix = os.path.splitext(file.name)
                    own = _NAME.fullmatch(name.split(".")[0])
                    if not own or suffix not in (".json", ".parquet", ".tmp"):
                        continue
                    stat = file.stat()
                    if suffix == ".json":
                        found[name] = (stat.st_mtime, stat.st_size, False)
                    elif suffix == ".parquet":
                        tables[name] = (stat.st_mtime, stat.st_size)
                    elif time.time() - stat.st_mtime > ABANDONED_SECONDS:
                        os.unlink(file.path)
        except OSError:
            return found
        for name, (used, size) in tables.items():
            if name in found:
                found[name] = (found[name][0], found[name][1] + size, True)
            elif time.time() - used > ABANDONED_SECONDS:
                self._delete(name)
        return found

    def _seal(self, name: str, about: Dict[str, Any]) -> str:
        own = {key: value for key, value in about.items() if key != "seal"}
        return hmac.new(self._secret or b"", digest([name, own]).encode("ascii"), hashlib.sha256).hexdigest()

    def _about(self, name: str) -> Optional[Dict[str, Any]]:
        """What the small file says, when it can be believed. Otherwise the result is deleted."""
        try:
            text = (self.folder / f"{name}.json").read_text(encoding="utf-8")
        except (OSError, UnicodeDecodeError):
            return None
        try:
            about = json.loads(text)
            good = about["format"] == FORMAT_NAME and about["version"] == FORMAT_VERSION and (
                self._secret is None or hmac.compare_digest(self._seal(name, about), about["seal"] or ""))
            Known(**about["known"])
        except (ValueError, KeyError, TypeError):
            good = False
        if not good:
            self._delete(name)
            return None
        return about

    # -- results -----------------------------------------------------------------------------------
    def _known(self, key: str) -> Optional[Known]:
        about = self._about(self._name(key))
        return None if about is None else Known(**about["known"])

    def _has(self, key: str) -> bool:
        """Whether the table is there."""
        about = self._about(self._name(key))
        return about is not None and about["table"] is not None

    def _get(self, key: str) -> Any:
        """The table, or ``None``."""
        name = self._name(key)
        about = self._about(name)
        if about is None or about["table"] is None:
            return None
        try:
            content = (self.folder / f"{name}.parquet").read_bytes()
            if hashlib.sha256(content).hexdigest() != about["table"]["sha256"]:
                raise ValueError("it is not the file that was written")
            data = _read(content, about["table"])
            known = Known(**about["known"])
            if (eng.shape(data)[0], [str(dtype) for dtype in eng.column_dtypes(data)]) != (
                    known.rows, [column["dtype"] for column in known.columns]):
                raise ValueError("it is not the table that was written")
        except Exception:  # damaged in any way: readers raise many types
            self._delete(name)
            return None
        try:
            os.utime(self.folder / f"{name}.json")
        except OSError:
            pass
        return data

    def _drop(self, key: str) -> None:
        if self._files(key):
            with self._lock:
                self._delete(self._name(key))
                self._total = None

    def _note(self, key: str, known: Known) -> None:
        """Write what is known of a result whose table is not worth writing."""
        name = self._name(key)
        if not (self.folder / f"{name}.json").exists():
            self._keep(name, known, None)

    def _put(self, key: str, data: Any, known: Known) -> bool:
        """Write a table, unless Parquet would change it, it does not fit or the disk fails: ``False``."""
        name = self._name(key)
        temporary = self.folder / f"{name}.{uuid.uuid4().hex[:8]}.tmp"
        table = None
        try:
            self.folder.mkdir(parents=True, exist_ok=True)
            texts = _write(data, temporary)
            if temporary.stat().st_size <= self._allowed():
                table = {"sha256": file_sha256(str(temporary)), "engine": known.engine, "texts": texts}
                os.replace(temporary, self.folder / f"{name}.parquet")
        except Exception:  # a type Parquet does not have, a full disk…: the result is just not on disk
            table = None
        finally:
            try:
                temporary.unlink(missing_ok=True)
            except OSError:
                pass
        return self._keep(name, known, table) and table is not None

    def _keep(self, name: str, known: Known, table: Optional[Dict[str, Any]]) -> bool:
        about: Dict[str, Any] = {"format": FORMAT_NAME, "version": FORMAT_VERSION, "known": asdict(known),
                                 "table": table}
        about["seal"] = self._seal(name, about) if self._secret is not None else None
        temporary = self.folder / f"{name}.{uuid.uuid4().hex[:8]}.tmp"
        try:
            self.folder.mkdir(parents=True, exist_ok=True)
            temporary.write_text(json.dumps(about, ensure_ascii=False), encoding="utf-8")
            os.replace(temporary, self.folder / f"{name}.json")
            size = sum((self.folder / f"{name}{suffix}").stat().st_size
                       for suffix in (".json", ".parquet")[:1 if table is None else 2])
        except OSError:
            try:
                temporary.unlink(missing_ok=True)
            except OSError:
                pass
            return False
        with self._lock:
            if self._total is None:
                found = self._listed()
                self._total = len(found), sum(item[1] for item in found.values())
            else:
                self._total = self._total[0] + 1, self._total[1] + size
            if self._total[0] > MAX_RESULTS or self._total[1] > self._allowed():
                self._shrink(self._allowed())
        return True

    def _allowed(self) -> float:
        return self.max_bytes if self._limit is None else self._limit

    def _shrink(self, limit: float) -> None:
        with self._lock:
            found = self._listed()
            size, left = sum(item[1] for item in found.values()), len(found)
            most = MAX_RESULTS if left <= MAX_RESULTS else math.floor(MAX_RESULTS * 0.9)
            for name in sorted(found, key=lambda item: found[item][0]):
                if size <= limit and left <= most:
                    break
                self._delete(name)
                size, left = size - found[name][1], left - 1
            self._total = left, size
