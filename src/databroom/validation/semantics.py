"""What the types of pandas, polars and Arrow have in common, without converting any data.

A column has the type of its engine (``physical_dtype``) and a logical one that both engines share. What an ``object``
column of pandas holds is looked at, value by value: Arrow alone would take a date and a date with time for two dates.
"""

import datetime as _dt
import decimal as _decimal
import json
import numbers
import re
from dataclasses import replace
from itertools import islice
from typing import Any, Dict, List, Optional, Sequence, Set, Tuple

import numpy as np
import pandas as pd  # type: ignore[import-untyped]
import polars as pl
import pyarrow as pa
import pyarrow.compute as pc

from databroom.validation.contracts import ColumnSpec, ValidationError

LOGICAL_TYPES = ("integer", "float", "decimal", "boolean", "text", "binary", "category", "date", "datetime", "time",
                 "duration", "null", "nested", "mixed", "other")
NUMERIC = ("integer", "float", "decimal")
#: Key of the metadata of a column whose values cannot be read: why.
NOT_EVALUABLE = "not_evaluable"

SAME, COMPATIBLE, DIFFERENT, UNKNOWN = "same", "compatible", "different", "not_evaluable"

_FAMILIES = {"integer": "number", "float": "number", "decimal": "number", "date": "date", "datetime": "date"}
_PER_SECOND = {"ms": 10 ** 3, "us": 10 ** 6, "ns": 10 ** 9}
#: Details that describe the column and not its type.
_NOT_TYPE = (NOT_EVALUABLE, "nulls")


def describe(kind: pa.DataType) -> Tuple[str, Dict[str, Any]]:
    """``(logical type, details)`` of an Arrow type."""
    types = pa.types
    if types.is_boolean(kind):
        return "boolean", {}
    if types.is_integer(kind):
        return "integer", {"bits": kind.bit_width, "signed": types.is_signed_integer(kind)}
    if types.is_floating(kind):
        return "float", {"bits": kind.bit_width}
    if types.is_decimal(kind):
        return "decimal", {"precision": kind.precision, "scale": kind.scale}
    if types.is_dictionary(kind):
        value, details = describe(kind.value_type)
        return "category", {"value_type": value, "ordered": bool(kind.ordered),
                            **{f"value_{name}": detail for name, detail in details.items()}}
    if types.is_date32(kind):
        return "date", {}
    if types.is_date64(kind):  # milliseconds, as polars takes it
        return "datetime", {"unit": "ms", "timezone": None}
    if types.is_timestamp(kind):
        return "datetime", {"unit": kind.unit, "timezone": kind.tz}
    if types.is_duration(kind):
        return "duration", {"unit": kind.unit}
    if types.is_time(kind):
        return "time", {"unit": kind.unit}
    if types.is_null(kind):
        return "null", {}
    if types.is_nested(kind):
        return "nested", {"type": _nested(kind)}
    name = str(kind)
    if name in ("string", "large_string", "string_view"):
        return "text", {}
    if name in ("binary", "large_binary", "binary_view") or types.is_fixed_size_binary(kind):
        return "binary", {}
    return "other", {}


def _nested(kind: pa.DataType) -> str:
    """The shape of a list or an object, without the names that each engine gives to its parts."""
    types = pa.types
    if types.is_struct(kind):
        fields = [kind.field(at) for at in range(kind.num_fields)]
        return f"struct<{', '.join(f'{field.name}: {_nested(field.type)}' for field in fields)}>"
    if types.is_map(kind):  # polars has it as a list of pairs
        return f"list<struct<key: {_nested(kind.key_type)}, value: {_nested(kind.item_type)}>>"
    if types.is_fixed_size_list(kind):
        return f"array<{_nested(kind.value_type)}, {kind.list_size}>"
    if types.is_nested(kind):
        return f"list<{_nested(kind.value_type)}>" if hasattr(kind, "value_type") else str(kind)
    logical, details = describe(kind)
    known = [f"{name}={value}" for name, value in details.items() if value not in (None, True) and name != "unit"]
    return f"{logical}({', '.join(known)})" if known else logical


def unreadable(kind: pa.DataType) -> Optional[str]:
    """Why the values of an Arrow type cannot be read here, or ``None``."""
    if pa.types.is_dictionary(kind):
        return unreadable(kind.value_type)
    if pa.types.is_decimal256(kind):
        return "decimals of more than 38 digits are not supported"
    if pa.types.is_decimal(kind) and kind.scale < 0:
        return "decimals with a negative scale are not supported"
    return f"the type {kind} is not supported" if describe(kind)[0] == "other" else None


#: What Arrow and polars raise with values that they do not take. A panic of polars is not an ``Exception``.
ENGINE_FAILURES = (pa.ArrowException, NotImplementedError, pl.exceptions.PolarsError, pl.exceptions.PanicException)


def canonical(array: Any) -> pa.Array:
    """An Arrow array in the one form that both engines share: a single block, and text of a single kind."""
    if isinstance(array, pa.ChunkedArray):
        array = array.combine_chunks()
        if isinstance(array, pa.ChunkedArray):  # some versions keep the blocks
            array = pa.concat_arrays(array.chunks) if array.num_chunks else pa.array([], array.type)
    if pa.types.is_decimal(array.type) and array.type.bit_width < 128:
        return array.cast(pa.decimal128(array.type.precision, array.type.scale))
    name = str(array.type)
    if name in ("string", "string_view"):
        return array.cast(pa.large_string())
    if name in ("binary", "binary_view"):
        return array.cast(pa.large_binary())
    return array


# ---------------------------------------------------------------------------
# Columns of each engine
# ---------------------------------------------------------------------------

def _object_kind(value: Any) -> str:
    if isinstance(value, (bool, np.bool_)):
        return "boolean"
    if isinstance(value, str):
        return "text"
    if isinstance(value, numbers.Integral):
        return "integer"
    if isinstance(value, (float, np.floating)):
        return "float"
    if isinstance(value, _decimal.Decimal):
        return "decimal"
    if isinstance(value, (_dt.datetime, np.datetime64)):  # before date: a datetime is one too
        return f"datetime {getattr(value, 'tzinfo', None)}"
    if isinstance(value, _dt.date):
        return "date"
    if isinstance(value, _dt.time):
        return "time" if value.tzinfo is None else "time with a zone"
    if isinstance(value, (_dt.timedelta, np.timedelta64)):
        return "duration"
    if isinstance(value, bytes):
        return "binary"
    if isinstance(value, dict):
        return "nested object"
    return "nested list" if isinstance(value, (list, tuple, np.ndarray)) else type(value).__name__


def _look(value: Any, at: str, found: Dict[str, Set[str]]) -> None:
    """Add the type of a value, and those of what it holds, to the ones seen in the same place."""
    kind = _object_kind(value)
    found.setdefault(at, set()).add(kind)
    if kind == "nested object":
        for key, item in value.items():
            if item is not None:
                _look(item, f"{at}.{key}", found)
    elif kind == "nested list":
        for item in value:
            if item is not None:
                _look(item, f"{at}[]", found)
    elif at and isinstance(value, (pd.Timestamp, pd.Timedelta)):
        found[at].add("nanoseconds")


def _missing(series: pd.Series) -> int:
    return int(series.isna().sum())


def _refused(name: Dict[str, Any], physical: str, logical: str, reason: str, nulls: int) -> Tuple[ColumnSpec, None]:
    return ColumnSpec(**name, physical_dtype=physical, logical_dtype=logical, nullable=True,
                      metadata={NOT_EVALUABLE: reason, "nulls": nulls}), None


def _pandas_object(series: pd.Series, name: Dict[str, Any]) -> Tuple[ColumnSpec, Optional[pa.DataType]]:
    values = series[series.notna()]
    kinds = {_object_kind(value) for value in values}
    if len(kinds) > 1:
        return _refused(name, "object", "mixed", f"it holds values of several types: {', '.join(sorted(kinds))}",
                        _missing(series))
    seen: Dict[str, Set[str]] = {}
    if kinds & {"nested list", "nested object"}:
        for value in values:
            _look(value, "", seen)
        several = next((place for place, inside in seen.items() if len(inside - {"nanoseconds"}) > 1), None)
        if several is not None:
            return _refused(name, "object", "mixed", "its lists or objects hold values of several types in "
                            f"'{several}': {', '.join(sorted(seen[several]))}", _missing(series))
    if any(inside & {"nanoseconds", "time with a zone"} for inside in ({"": kinds} | seen).values()):
        return _refused(name, "object", "other", "Arrow would lose the zone of its times, or the nanoseconds in its "
                        "lists or objects", _missing(series))
    try:
        # pandas values have nanoseconds, that Arrow would cut
        if any(isinstance(value, pd.Timestamp) for value in values):
            kind = pa.array(values, type=pa.timestamp("ns", tz=pa.array(values.iloc[:1]).type.tz)).type
        elif any(isinstance(value, (pd.Timedelta, np.timedelta64)) for value in values):
            kind = pa.array(values, type=pa.duration("ns")).type
        else:
            kind = pa.array(series, from_pandas=True).type
        reason = unreadable(kind)
    except (pa.ArrowException, TypeError, ValueError, OverflowError) as exc:
        known = kinds <= {"integer", "text", "nested list", "nested object", "decimal", "duration"} or any(
            text.startswith("datetime") for text in kinds)
        return _refused(name, "object", "other" if known else "mixed", f"Arrow cannot hold its values: {exc}",
                        _missing(series))
    logical, details = describe(kind)
    # an object column has no size, precision or unit of its own: Arrow chose them for these values
    details = {key: None if key in ("bits", "signed", "precision", "unit") else value for key, value in details.items()}
    if reason is not None:
        return _refused(name, "object", logical, reason, _missing(series))
    return ColumnSpec(**name, physical_dtype="object", logical_dtype=logical, nullable=True, metadata=details), kind


def _pandas_category(series: pd.Series, name: Dict[str, Any]) -> Tuple[ColumnSpec, Optional[pa.DataType]]:
    """The categories are a column of their own, and are looked at as any other: Arrow could lose their zone."""
    column, inside = pandas_column(pd.Series(series.cat.categories), {"id": "categories", "name": "categories"})
    if inside is None:
        return _refused(name, "category", "category", f"in its categories, {column.metadata[NOT_EVALUABLE]}",
                        _missing(series))
    kind = pa.dictionary(pa.int32(), inside, ordered=bool(series.cat.ordered))
    return ColumnSpec(**name, physical_dtype="category", logical_dtype="category", nullable=True,
                      metadata=describe(kind)[1]), kind


def pandas_array(part: pd.Series, kind: pa.DataType) -> pa.Array:
    """Some rows of a column, read with the type that :func:`pandas_column` gave to all of it."""
    if isinstance(part.dtype, pd.CategoricalDtype):
        values = pandas_array(pd.Series(part.cat.categories), kind.value_type)
        codes = part.cat.codes.to_numpy()
        return pa.DictionaryArray.from_arrays(pa.array(codes, pa.int32(), mask=codes < 0), values,
                                              ordered=bool(part.cat.ordered))
    # an object column was looked at whole: a part of it alone could seem to be of another type
    given = {"type": kind} if part.dtype == object else {}
    return canonical(pa.array(part, from_pandas=True, **given))


def pandas_column(series: pd.Series, name: Dict[str, Any]) -> Tuple[ColumnSpec, Optional[pa.DataType]]:
    """``(column, Arrow type to read it with)``; no type when its values cannot be read."""
    if series.dtype == object:
        return _pandas_object(series, name)
    if isinstance(series.dtype, pd.CategoricalDtype):
        return _pandas_category(series, name)
    physical = str(series.dtype)
    try:
        empty = pa.array(series.iloc[:0], from_pandas=True)
        kind = empty.type
        canonical(empty)
        reason = unreadable(kind)
    except (pa.ArrowException, TypeError, ValueError, NotImplementedError) as exc:
        kind, reason = None, f"Arrow cannot hold its values: {exc}"
    if kind is None or reason is not None:
        return _refused(name, physical, "other" if kind is None else describe(kind)[0], str(reason), _missing(series))
    logical, details = describe(kind)
    fixed = isinstance(series.dtype, np.dtype) and series.dtype.kind in "biu"  # numpy has no missing integers
    return ColumnSpec(**name, physical_dtype=physical, logical_dtype=logical, nullable=not fixed,
                      metadata=details), kind


def polars_column(series: pl.Series, name: Dict[str, Any]) -> Tuple[ColumnSpec, Optional[pa.DataType]]:
    """As :func:`pandas_column`, for polars."""
    dtype = series.dtype
    physical = "Enum" if isinstance(dtype, pl.Enum) else str(dtype)  # its text lists every category
    if dtype == pl.Object:  # Arrow would get the addresses of the values
        return _refused(name, physical, "mixed", "it holds Python objects", int(series.null_count()))
    try:
        kind = series.clear().to_arrow().type
        reason = unreadable(kind)
    except (*ENGINE_FAILURES, TypeError, ValueError) as exc:
        return _refused(name, physical, "other", f"Arrow cannot hold its values: {exc}", int(series.null_count()))
    logical, details = describe(kind)
    if reason is not None:
        return _refused(name, physical, logical, reason, int(series.null_count()))
    return ColumnSpec(**name, physical_dtype=physical, logical_dtype=logical, nullable=True, metadata=details), kind


def arrow_column(field: pa.Field, name: Dict[str, Any]) -> ColumnSpec:
    """The column of a file, as polars would have it. Its missing values are not counted."""
    reason = unreadable(field.type)
    if reason is not None:
        return ColumnSpec(**name, physical_dtype=str(field.type), logical_dtype=describe(field.type)[0],
                          nullable=field.nullable, metadata={NOT_EVALUABLE: reason, "nulls": None})
    if _unknown_zone(field.type):
        logical, details = describe(field.type)
        return ColumnSpec(**name, physical_dtype=str(field.type), logical_dtype=logical, nullable=field.nullable,
                          metadata=details)
    column, _ = polars_column(pl.Series(pl.from_arrow(pa.array([], field.type))), name)
    return replace(column, nullable=field.nullable)


def _unknown_zone(kind: pa.DataType) -> bool:
    """Whether polars refuses the zone of a moment, as it does with ``+05:30``."""
    if not pa.types.is_timestamp(kind) or kind.tz is None:
        return False
    try:
        pl.from_arrow(pa.array([], kind))
    except pl.exceptions.PolarsError:
        return True
    return False


def entries(values: pa.Array) -> pa.Array:
    """A map as the list of keys and values that it is."""
    if not pa.types.is_map(values.type):
        return values
    pairs = pa.StructArray.from_arrays([values.keys, values.items], ["key", "value"])
    places = pa.array(values.offsets.to_numpy())  # a copy: with those of a cut map there can be no nulls
    return pa.ListArray.from_arrays(places, pairs, mask=pa.array(values.is_null().to_numpy(zero_copy_only=False)))


def as_polars(array: pa.Array) -> pa.Array:
    """A block of a file with the Arrow types it has once polars loads it."""
    if _unknown_zone(array.type):
        return canonical(array)
    if pa.types.is_nested(array.type):  # the oldest polars reads some lists wrongly: it only says their type
        kind = pl.Series(pl.from_arrow(pa.array([], array.type))).to_arrow().type
        if not pa.types.is_map(kind):  # new versions have maps
            array = entries(array)
        if array.type == kind:
            return array
        try:
            found = array.cast(kind)
            found.validate()
            return found
        except (pa.ArrowException, NotImplementedError):  # such as a map inside a list: its values are the same
            return array
    return canonical(pl.Series(pl.from_arrow(array)).to_arrow())


def values_of(array: pa.Array) -> pl.Series:
    """A block as polars values to calculate with: those of a category as they are, and moments in UTC."""
    if pa.types.is_dictionary(array.type):
        blocks = array.chunks if isinstance(array, pa.ChunkedArray) else [array]
        array = pa.chunked_array([block.dictionary_decode() for block in blocks], array.type.value_type)
    array = canonical(array)
    kind = array.type
    try:
        if pa.types.is_timestamp(kind):  # polars has no seconds, and does not say when they do not fit
            unit = "ms" if kind.unit == "s" else kind.unit
            array = array.cast(pa.timestamp(unit, None if kind.tz is None else "UTC"))
        elif pa.types.is_duration(kind) and kind.unit == "s":
            array = array.cast(pa.duration("ms"))
        return pl.Series("value", pl.from_arrow(array))
    except (pa.ArrowException, pl.exceptions.PolarsError) as exc:
        raise ValidationError("unsupported_capability", f"The values cannot be read: {exc}") from exc


# ---------------------------------------------------------------------------
# Values as text
# ---------------------------------------------------------------------------

def split_time(values: pl.Series) -> List[pl.Series]:
    """A date, a moment or a duration as seconds and nanoseconds: no unit can hold what the others do."""
    unit = getattr(values.dtype, "time_unit", None)
    whole = values.to_physical().cast(pl.Int64)
    if unit is None:  # the days of a date
        return [whole * 86_400, whole * 0]
    per = _PER_SECOND[unit]
    return [whole // per, (whole % per) * (10 ** 9 // per)]


def time_text(parts: Sequence[pl.Series], duration: bool) -> pl.Series:
    """What :func:`split_time` gave, to be read: the same text for the same moment, in UTC."""
    seconds, rest = pl.col("0"), pl.col("1")
    known = pl.lit(False) if duration else seconds.is_between(-62_135_596_800, 253_402_300_799)
    back = (seconds < 0) & (rest > 0) & ~known  # -2 s and half a second more are -1.5 s
    whole = pl.when(back).then(seconds + 1).otherwise(seconds)
    part = pl.when(back).then(10 ** 9 - rest).otherwise(rest)
    sign = pl.when(back & (whole == 0)).then(pl.lit("-")).otherwise(pl.lit(""))
    decimals = pl.when(part == 0).then(pl.lit("")).otherwise(
        pl.lit(".") + part.cast(pl.String).str.zfill(9).str.strip_chars_end("0"))
    plain = sign + whole.cast(pl.String) + decimals + pl.lit(" s")
    if not duration:  # polars stops the program with a year it cannot write
        date = (pl.when(known).then(seconds).otherwise(0) * 1000).cast(pl.Datetime("ms"))
        plain = pl.when(known).then(date.dt.strftime("%Y-%m-%dT%H:%M:%S") + decimals).otherwise(
            plain + pl.lit(" since 1970-01-01"))
    return pl.DataFrame({"0": parts[0], "1": parts[1]}).select(plain.alias("text")).to_series()


def _hour_text(values: pl.Series) -> pl.Series:
    """polars writes an hour without what is under a second."""
    whole = values.to_physical().cast(pl.Int64)
    rest = pl.col("rest")
    decimals = pl.when(rest == 0).then(pl.lit("")).otherwise(
        pl.lit(".") + rest.cast(pl.String).str.zfill(9).str.strip_chars_end("0"))
    return pl.DataFrame({"hour": values.cast(pl.String).str.slice(0, 8), "rest": whole % 10 ** 9}).select(
        pl.col("hour") + decimals).to_series()


def written(values: pl.Series) -> pl.Series:
    """Values to be read, as texts that lose nothing: ``None`` is a missing one."""
    kind = values.dtype
    if kind == pl.String:
        return values
    if kind == pl.Binary:
        return values.bin.encode("hex")
    if kind == pl.Time:
        return _hour_text(values)
    if kind.is_temporal():
        found: pl.Series = time_text(split_time(values), kind == pl.Duration)
        return pl.Series(found.str.strip_suffix("T00:00:00")) if kind == pl.Date else found
    return pl.Series(values.cast(pl.String))


def written_nested(values: pa.Array) -> pl.Series:
    """Lists and objects as JSON; what JSON does not have is written as :func:`written` does."""
    blocks = values.chunks if isinstance(values, pa.ChunkedArray) else [values]
    return pl.Series([None if value is None else json.dumps(value, ensure_ascii=False, default=str)
                      for block in blocks for value in _plain(block)], dtype=pl.String)


def readable(values: pl.Series) -> List[Any]:
    """Values as JSON has them: what it does not have is written as a text."""
    kind = values.dtype
    plain = kind in (pl.String, pl.Boolean, pl.Null) or (kind.is_numeric() and not kind.is_decimal())
    return values.to_list() if plain else written(values).to_list()


def _plain(array: pa.Array) -> List[Any]:
    """The same for what lists and objects hold. Arrow would go through the types of Python, that have no nanoseconds
    nor years of five digits."""
    kind = array.type
    if pa.types.is_dictionary(kind):
        return _plain(array.dictionary_decode())
    if pa.types.is_map(kind):
        return _plain(entries(array))
    there = array.is_valid().to_pylist()
    if pa.types.is_struct(kind):
        names = [kind.field(at).name for at in range(kind.num_fields)]
        rows = zip(*(_plain(child) for child in array.flatten())) if names else iter([()] * len(array))
        repeated = len(set(names)) < len(names)  # an object of JSON has each name once
        return [None if not known else [list(pair) for pair in zip(names, row)] if repeated else dict(zip(names, row))
                for known, row in zip(there, rows)]
    if pa.types.is_nested(kind):
        array = array.drop_null()
        inside = iter(_plain(array.flatten()))
        sizes = iter(pc.list_value_length(array).to_pylist())
        return [list(islice(inside, next(sizes))) if known else None for known in there]
    try:
        return readable(values_of(array))
    except (ValidationError, *ENGINE_FAILURES):
        return list(array.to_pylist())


# ---------------------------------------------------------------------------
# Comparing types
# ---------------------------------------------------------------------------

def type_details(column: ColumnSpec) -> Dict[str, Any]:
    """The details of its type: size, precision, unit, zone..."""
    return {key: value for key, value in column.metadata.items() if key not in _NOT_TYPE}


def _zone(name: str) -> str:
    """One name for the zones of a fixed offset: ``+02:00`` is ``Etc/GMT-2`` for polars."""
    if name in ("UTC", "Etc/UTC", "Z", "+00:00", "Etc/GMT", "GMT"):
        return "UTC"
    found = re.fullmatch(r"Etc/GMT([+-])(\d+)", name)
    return f"{'-' if found[1] == '+' else '+'}{int(found[2]):02d}:00" if found else name


def value_type(column: ColumnSpec) -> Tuple[str, Dict[str, Any]]:
    """``(logical type, details)`` of its values: those of the categories, for a category."""
    if column.logical_dtype != "category":
        return column.logical_dtype, type_details(column)
    details = {key[len("value_"):]: value for key, value in column.metadata.items() if key.startswith("value_")}
    return details.pop("type", "text"), details


def comparable(reference: ColumnSpec, working: ColumnSpec) -> bool:
    """Whether a value of one can be compared with a value of the other without guessing."""
    (left, one), (right, other) = value_type(reference), value_type(working)
    if "null" in (left, right):  # nothing but missing values
        return True
    if _FAMILIES.get(left, left) != _FAMILIES.get(right, right):
        return False
    if (one.get("timezone") is None) != (other.get("timezone") is None):
        return False  # a time without a zone is not a moment
    return left != "nested" or bool(one.get("type") == other.get("type"))


def type_status(reference: ColumnSpec, working: ColumnSpec) -> str:
    """``same`` (another engine's name for a type is not a difference), ``compatible`` (its values can be compared),
    ``different`` or ``not_evaluable``."""
    if NOT_EVALUABLE in reference.metadata or NOT_EVALUABLE in working.metadata:
        return UNKNOWN
    if not comparable(reference, working):
        return DIFFERENT
    if reference.logical_dtype != working.logical_dtype:
        return COMPATIBLE
    left, right = type_details(reference), type_details(working)
    for details in (left, right):
        for key in ("timezone", "value_timezone"):
            if details.get(key) is not None:
                details[key] = _zone(details[key])
    known = [key for key in left if left[key] is not None and right.get(key) is not None]
    return SAME if all(left[key] == right[key] for key in known) else COMPATIBLE
