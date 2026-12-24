"""The values of the rows that go together: which are the same, which are accepted by a tolerance and which are not.

A value is ``exact`` when it is the same whatever the type of each side, ``accepted`` when it is not and the rule of its
column allows the difference, and ``rejected`` otherwise. What cannot be compared (a text with a number) is told apart,
and then nothing is certified. That the types are different is for the layer of types.

Rows without a pair are not here: the matching tells them. One pair of columns is held in memory at a time, or some of
its rows when it does not fit and the run has where to write. There, the values that are not the same are written too.
"""

import decimal
import math
from contextlib import ExitStack
from dataclasses import dataclass, replace
from fractions import Fraction
from typing import Any, Callable, Dict, Iterator, List, Optional, Sequence, Tuple

import numpy as np
import pandas as pd  # type: ignore[import-untyped]
import polars as pl
import pyarrow as pa
import pyarrow.compute as pc

from databroom.validation import contracts as c
from databroom.validation import semantics
from databroom.validation.adapters import FrameDataset, RowsDataset, sample_rows
from databroom.validation.mapping import Pair, resolve_mapping
from databroom.validation.matching import _align, _batches, _load, _Room, details_omitted
from databroom.validation.partitioning import PairedColumns
from databroom.validation.profiling import _as_float, _Moments, _root
from databroom.validation.structure import _listed
from databroom.validation.tolerances import column_rule

DIFFERENCES = "content.differences"
COMPARISON = ("exact", "accepted", "rejected", "not_comparable")
_EXACT, _ACCEPTED, _REJECTED = range(3)
_BOTH = ("reference", "working")
_WHOLE = 2.0 ** 127  # whole numbers below it fit in 128 bits
_HELD = 1.7e38  # and so do those below it once their size was rounded
DETAIL_ROWS = 65_536  # differences to write at a time
_BLOCK = 2 ** 22  # rows of an array on the disk to look at together
_ERRORS = ("max_abs", "mean_abs", "bias", "rmse", "max_relative")


@dataclass(frozen=True)
class ValueComparison:
    """How a value compares with its reference. ``delta`` is working less reference, only for two finite numbers;
    ``reason`` says why two values cannot be compared."""

    status: str
    delta: Optional[float] = None
    reason: Optional[str] = None


# ---------------------------------------------------------------------------
# Numbers
# ---------------------------------------------------------------------------

def _is_exact(kind: Any) -> bool:
    return bool(kind.is_integer() or kind.is_decimal())


def _units(values: pl.Series, scale: int) -> pl.Series:
    """A whole number or a decimal as so many units of ``10 ** -scale``; null when 38 digits cannot hold it."""
    whole = values.dtype.is_integer() and not scale
    units: pl.Series = values.cast(pl.Int128) if whole else \
        values.cast(pl.Decimal(38, scale), strict=False).to_physical()
    return units


def _as_floats(values: pl.Series) -> pl.Series:
    """The nearest float of 64 bits."""
    found: pl.Series = values.cast(pl.Float64)
    if not values.dtype.is_decimal():
        return found
    scale = values.dtype.scale  # type: ignore[attr-defined]
    long = (values.cast(pl.Decimal(38, scale)).to_physical().abs() >= 2 ** 53).fill_null(False)
    if scale <= 22 and not long.any():
        return found
    # rounding twice can give the float next to it, and its text is only rounded once
    texts: pl.Series = values.cast(pl.String).cast(pl.Float64)
    nearest: pl.Series = found.zip_with(~(long | (scale > 22)), texts)
    return nearest


def _whole(values: pl.Expr) -> pl.Expr:
    return values.is_finite() & (values == values.floor()) & (values.abs() < _WHOLE)


def _told_apart(equal: pl.Series, delta: pl.Series, sizes: pl.Series) -> pl.Series:
    """The differences, where a value that is not the same never has 0: when rounding hides how far it is, it is as
    far as the next float, which is never less than the truth."""
    hidden = ~equal & (delta == 0).fill_null(False)
    if not hidden.any():
        return delta
    steps = pl.Series(np.spacing(sizes.abs().fill_null(0.0).fill_nan(0.0).to_numpy()))
    told: pl.Series = delta.zip_with(~hidden, steps)
    return told


def _subtract(left: pl.Series, right: pl.Series) -> Tuple[pl.Series, pl.Series]:
    """``(equal, delta)`` of two columns of numbers. Whether they are equal never depends on a rounding. The
    difference is only rounded once it is done when both sides are so many units of the same size; otherwise it is that
    of the nearest floats."""
    table = {"l": _as_floats(left), "r": _as_floats(right)}
    l, r = pl.col("l"), pl.col("r")
    a, b = pl.col("a"), pl.col("b")
    if _is_exact(left.dtype) and _is_exact(right.dtype):
        scale = max(getattr(kind, "scale", 0) or 0 for kind in (left.dtype, right.dtype))
        table.update(a=_units(left, scale), b=_units(right, scale))
        # what does not fit in the scale of the other side is larger than anything there
        equal = (a == b).fill_null(False)
        # with the same sign it cannot overflow, and with another one no digits are lost between floats
        fits = ((a >= 0) == (b >= 0)).fill_null(False)
        delta = pl.when(fits).then((pl.when(fits).then(b) - pl.when(fits).then(a)).cast(pl.Float64) / 10.0 ** scale) \
            .otherwise(r - l)
    elif _is_exact(left.dtype) or _is_exact(right.dtype):
        exact, x, sign = (left, r, 1) if _is_exact(left.dtype) else (right, l, -1)
        scale = getattr(exact.dtype, "scale", 0) or 0
        table["a"] = _units(exact, scale)
        # units / 10 ** scale is x when units / 5 ** scale is x * 2 ** scale, and that product is exact
        five = pl.lit(5 ** scale, dtype=pl.Int128)
        moved = x * 2.0 ** scale
        there = _whole(moved).fill_null(False)
        moved_units = pl.when(there).then(moved).otherwise(0.0).cast(pl.Int128)
        equal = (there & (a % five == 0) & (a // five == moved_units)).fill_null(False)
        near = (there & (x.abs() * 10.0 ** scale < _HELD) & ((a >= 0) == (x >= 0))).fill_null(False)
        units = (pl.when(near).then(moved_units).otherwise(0) * five - pl.when(near).then(a).otherwise(0)) * sign
        delta = pl.when(near).then(units.cast(pl.Float64) / 10.0 ** scale).otherwise(r - l)
    else:
        equal, delta = (l == r).fill_null(False), r - l
    found = pl.DataFrame(table).select(equal=equal, delta=pl.when(l.is_finite() & r.is_finite()).then(
        pl.when(equal).then(0.0).otherwise(delta)))
    return found["equal"], _told_apart(found["equal"], found["delta"], table["r"])


def _same_once_converted(left: pl.Series, right: pl.Series) -> Optional[pl.Series]:
    """Which numbers are the same in the less precise of two types with decimals, or ``None`` when that does not
    apply: a whole number that a float cannot hold has lost digits."""
    kinds = left.dtype, right.dtype
    if kinds[0] == kinds[1] or any(kind.is_integer() for kind in kinds) or not any(kind.is_float() for kind in kinds):
        return None
    lower = pl.Float32 if pl.Float32 in kinds else pl.Float64
    sides = [_as_floats(side).cast(lower) for side in (left, right)]
    same: pl.Series = ((sides[0] == sides[1]) & sides[0].is_finite()).fill_null(False)
    return same


def _nan(values: pl.Series) -> pl.Series:
    return values.is_nan().fill_null(False) if values.dtype.is_float() \
        else pl.Series([False]).new_from_index(0, len(values))


def _numbers(left: pl.Series, right: pl.Series, rule: c.ToleranceRule) -> Tuple[pl.Series, pl.Series]:
    equal, delta = _subtract(left, right)
    nan, nulls = [_nan(side) for side in (left, right)], [side.is_null() for side in (left, right)]
    equal = (equal & ~nan[0] & ~nan[1]) | (nulls[0] & nulls[1]) | (nan[0] & nan[1])
    accepted = pl.Series([False]).new_from_index(0, len(left))
    if rule.atol or rule.rtol:
        d, base = pl.col("d").abs(), pl.col("l").abs()
        # a difference that no float can hold is compared in quarters
        close = pl.when(d.is_infinite()).then(
            (pl.col("r") / 4 - pl.col("l") / 4).abs() <= rule.atol / 4 + rule.rtol * (base / 4)
        ).otherwise(d <= rule.atol + rule.rtol * base)
        accepted = pl.DataFrame({"d": delta, "l": _as_floats(left), "r": _as_floats(right)}).select(
            close.fill_null(False)).to_series()
    if rule.allow_compatible_dtype:
        converted = _same_once_converted(left, right)
        accepted = accepted if converted is None else accepted | converted
    if rule.null_equivalence:
        accepted = accepted | (nulls[0] & nan[1]) | (nan[0] & nulls[1])
    return _status(equal, accepted), delta


# ---------------------------------------------------------------------------
# Any value
# ---------------------------------------------------------------------------

def _status(equal: pl.Series, accepted: Optional[pl.Series] = None) -> pl.Series:
    table = {"equal": equal, "accepted": equal if accepted is None else accepted}
    return pl.DataFrame(table).select(
        pl.when("equal").then(_EXACT).when("accepted").then(_ACCEPTED).otherwise(_REJECTED).cast(pl.UInt8)).to_series()


def _same_nested(left: pa.Array, right: pa.Array) -> np.ndarray:
    """Which lists or objects are the same. Only the simple values inside them go to polars: the oldest one that is
    supported reads some lists wrongly, and fails with others."""
    kinds = left.type, right.type
    nulls = [side.is_null().to_numpy(zero_copy_only=False) for side in (left, right)]
    if any(pa.types.is_null(kind) for kind in kinds):
        return np.asarray(nulls[0] & nulls[1])
    if not all(pa.types.is_nested(kind) for kind in kinds):
        equal = np.ones(len(left), dtype=bool)
        for one, other in _align(semantics.values_of(left), semantics.values_of(right)):
            equal &= one.eq_missing(other).to_numpy()
        return equal
    same: np.ndarray = nulls[0] == nulls[1]
    if pa.types.is_struct(kinds[0]):
        for at in range(kinds[0].num_fields):
            same = same & _same_nested(*(pc.struct_field(side, [at]) for side in (left, right)))
        return same
    left, right = semantics.entries(left), semantics.entries(right)
    sizes = [pc.list_value_length(side).fill_null(0).to_numpy(zero_copy_only=False) for side in (left, right)]
    same = same & (sizes[0] == sizes[1])
    held = np.flatnonzero(same & (sizes[0] > 0))
    if len(held):
        inside = _same_nested(*(pc.list_flatten(side.take(pa.array(held))) for side in (left, right)))
        same[np.repeat(held, sizes[0][held])[~inside]] = False
    return same


def _compare_nested(left: pa.Array, right: pa.Array) -> pl.Series:
    return _status(pl.Series(_same_nested(left, right)))


def _compare(left: pl.Series, right: pl.Series, rule: c.ToleranceRule) -> Tuple[pl.Series, Optional[pl.Series]]:
    """``(status, delta)`` of each pair of simple values, of comparable types. Missing is the same as missing, and
    NaN as NaN: a table is the same as itself."""
    kinds = left.dtype, right.dtype
    try:
        if all(kind.is_numeric() for kind in kinds):
            return _numbers(left, right, rule)
        if pl.Null in kinds and any(kind.is_float() for kind in kinds):
            return _numbers(left.cast(pl.Float64), right.cast(pl.Float64), rule)
        if pl.Null in kinds:
            return _status(left.is_null() & right.is_null()), None
        equal = pl.Series([True]).new_from_index(0, len(left))
        for one, other in _align(left, right):
            equal = equal & one.eq_missing(other)
        if rule.case_sensitive or not all(kind == pl.String for kind in kinds):
            return _status(equal), None
        return _status(equal, (left.str.to_lowercase() == right.str.to_lowercase()).fill_null(False)), None
    except pl.exceptions.PolarsError as exc:
        raise c.ValidationError("unsupported_capability", f"they have no type in common: {exc}") from exc
    except pl.exceptions.PanicException as exc:  # it is not an Exception for polars
        raise c.ValidationError("unsupported_capability", f"polars cannot compare them: {exc}") from exc


def _is_nested(one: c.ColumnSpec, other: c.ColumnSpec) -> bool:
    return "nested" in (semantics.value_type(one)[0], semantics.value_type(other)[0])


def _why_not(one: c.ColumnSpec, other: c.ColumnSpec) -> Optional[str]:
    """Why the values of two columns cannot be compared, from their types."""
    for column in (one, other):
        reason = column.metadata.get(semantics.NOT_EVALUABLE)
        if reason is not None:
            return f"the column '{column.id}' cannot be read: {reason}"
    if semantics.comparable(one, other):
        return None
    kinds = [semantics.value_type(column)[0] for column in (one, other)]
    if kinds[0] == kinds[1]:
        return "only one of them has a time zone" if kinds[0] == "datetime" else \
            "what their lists or objects hold is not of the same type"
    return f"one is {kinds[0]} and the other {kinds[1]}"


def _alone(value: Any) -> FrameDataset:
    """A dataset with a single value. pandas would take NaN for a missing one."""
    if isinstance(value, decimal.Decimal) and not value.is_finite():
        value = math.nan if value.is_nan() else float(value)
    if isinstance(value, np.float32):
        return FrameDataset(pl.DataFrame({"value": pl.Series([float(value)], dtype=pl.Float32)}))
    if isinstance(value, (float, np.floating)):
        return FrameDataset(pl.DataFrame({"value": pl.Series([float(value)], dtype=pl.Float64)}))
    held = pd.Series([None], dtype=object)
    held.iat[0] = value
    return FrameDataset(pd.DataFrame({"value": held}))


def compare_value(reference: Any, working: Any, rule: c.ToleranceRule, logical_type: str) -> ValueComparison:
    """Compare two values as :func:`compare_content` does with those of a column of ``logical_type``."""
    c._is(rule, c.ToleranceRule, "rule")
    c._choice(logical_type, semantics.LOGICAL_TYPES, "logical_type")
    if logical_type in ("mixed", "other"):
        return ValueComparison("not_comparable", reason=f"the values of a column of type {logical_type} are not read")
    sides = [_alone(value) for value in (reference, working)]
    reason = _why_not(sides[0].schema()[0], sides[1].schema()[0])
    if reason is not None:
        return ValueComparison("not_comparable", reason=reason)
    try:
        held = [next(side.iter_batches(None, 1)).column(0) for side in sides]
        if _is_nested(sides[0].schema()[0], sides[1].schema()[0]):
            return ValueComparison(COMPARISON[_compare_nested(*held)[0]])
        status, delta = _compare(semantics.values_of(held[0]), semantics.values_of(held[1]), rule)
    except semantics.ENGINE_FAILURES as exc:
        return ValueComparison("not_comparable", reason=f"they cannot be read: {exc}")
    except c.ValidationError as exc:
        if exc.code != "unsupported_capability":
            raise
        return ValueComparison("not_comparable", reason=exc.message)
    return ValueComparison(COMPARISON[status[0]], None if delta is None else delta[0])


# ---------------------------------------------------------------------------
# Columns
# ---------------------------------------------------------------------------

def _told(value: Fraction) -> float:
    """As a float, and never as 0 when it is not."""
    found = _as_float(value)
    return found if found or not value else math.copysign(5e-324, value)


class _Errors:
    """How far the numbers of a column are from their reference, in any order and in any blocks."""

    def __init__(self) -> None:
        self.count = 0
        self._overflow = self._over_zero = False
        self._signed, self._sizes = _Moments(), _Moments()
        self._largest = self._share = 0.0

    def add(self, left: pl.Series, delta: pl.Series) -> None:
        there = delta.is_not_null()
        finite = delta.is_finite().fill_null(False)
        count = int(there.sum())
        if not count:
            return
        self.count += count
        self._overflow = self._overflow or int(finite.sum()) < count  # a difference that no float can hold
        errors = delta.filter(finite)
        self._signed.add(errors.to_numpy())
        self._sizes.add(errors.abs().to_numpy())
        # over a reference of 0 any difference is infinitely large, and that is no overflow
        table = pl.DataFrame({"d": delta.filter(there).abs(), "base": _as_floats(left).filter(there).abs()})
        share = pl.when(pl.col("d") == 0).then(0.0).otherwise(pl.col("d") / pl.col("base"))
        largest, most, over = table.select(pl.col("d").max(), share.max().alias("share"), (
            (pl.col("base") == 0) & (pl.col("d") > 0)).any().alias("over")).row(0)
        self._largest, self._share = max(self._largest, largest), max(self._share, most)
        self._over_zero = self._over_zero or over

    def metrics(self, scope: c.Scope) -> Iterator[c.Metric]:
        n = self.count
        values: Dict[str, Any] = dict.fromkeys(_ERRORS)
        if n:
            values.update(max_abs=self._largest, max_relative=self._share)
            if not self._overflow:
                values.update(mean_abs=_told(self._sizes.total() / n), bias=_told(self._signed.total() / n),
                              rmse=_root(self._signed.mean_square()))
        for name, value in values.items():
            lost = self._overflow and value is None
            beyond = isinstance(value, float) and math.isinf(value) and not (name == "max_relative" and self._over_zero)
            yield c.Metric(f"content.error.{name}", value, scope=scope, denominator=n,
                           exactness="not_evaluated" if lost else "approximate" if beyond else "exact")


def _shares(name: str, counts: Sequence[int], unit: str, scope: c.Scope) -> Iterator[c.Metric]:
    """How many are exact, accepted (never counting the exact ones) and rejected, and which part of all."""
    total = sum(counts)
    prefix = f"content.{name}" if name else "content"
    yield c.Metric(f"{prefix}.compared", total, unit=unit, scope=scope)
    for status, count in zip(COMPARISON, counts):
        yield c.Metric(f"{prefix}.{status}", count, unit=unit, denominator=total, scope=scope)
        yield c.Metric(f"{prefix}.rate.{status}", count / total if total else None, denominator=total, scope=scope)


class _Values:
    """What is known of the values of a column, that can come in blocks."""

    def __init__(self) -> None:
        self.counts = [0, 0, 0]
        self.lacking = 0
        self.errors: Optional[_Errors] = None

    def add(self, left: Any, right: Any, status: pl.Series, delta: Optional[pl.Series]) -> None:
        self.counts = [known + int((status == at).sum()) for at, known in enumerate(self.counts)]
        if isinstance(left, pa.Array):
            self.lacking += pc.sum(pc.xor(left.is_null(), right.is_null())).as_py() or 0
        else:
            self.lacking += int((left.is_null() != right.is_null()).sum())
        if delta is not None:
            self.errors = self.errors or _Errors()
            self.errors.add(left, delta)


class _Tally:
    """What is known of each pair of columns, and of the rows as a whole."""

    def __init__(self, rows: int):
        self.rows = rows
        self.artifacts: List[c.ArtifactRef] = []
        self.counts: Dict[str, List[int]] = {}
        self.reasons: Dict[str, str] = {}
        self.metrics: List[c.Metric] = []
        self.worst: np.ndarray = np.zeros(0, dtype=np.uint8)  # the worst value of each row
        self._rows = [rows, 0, 0]  # as far as anybody looked, they are the same

    def add(self, column: str, counts: List[int], more: Sequence[c.Metric] = ()) -> None:
        self.counts[column] = counts
        self._tell(column, COMPARISON[max((at for at, count in enumerate(counts) if count), default=_EXACT)])
        self.metrics += [*_shares("", counts, "cells", self._scope(column)), *more]

    def add_values(self, column: str, values: _Values, status: np.ndarray) -> None:
        """All the values of a column. ``status`` has that of each row."""
        scope = self._scope(column)
        self.add(column, values.counts, [
            c.Metric("content.missing_in_one", values.lacking, unit="cells", denominator=self.rows, scope=scope),
            *([] if values.errors is None else values.errors.metrics(scope))])
        for start in range(0, self.rows, _BLOCK):
            worst = self.worst[start:start + _BLOCK]
            np.maximum(worst, status[start:start + _BLOCK], out=worst)

    def count_rows(self) -> None:
        """How many rows are exact, accepted and rejected, once all the columns were compared."""
        found = np.zeros(3, dtype=np.int64)
        for start in range(0, self.rows, _BLOCK):
            found += np.bincount(self.worst[start:start + _BLOCK], minlength=3)
        self._rows = [int(count) for count in found]

    def lose(self, column: str, reason: str) -> None:
        self.reasons[column] = reason
        self._tell(column, "not_comparable")
        self.metrics.append(c.Metric("content.not_comparable", self.rows, unit="cells", denominator=self.rows,
                                     scope=self._scope(column)))

    def _scope(self, column: str) -> c.Scope:
        return c.Scope("column", layer="content", column=column)

    def _tell(self, column: str, status: str) -> None:
        self.metrics.append(c.Metric("content.status", status, scope=self._scope(column)))

    def layer(self, coverage: str, whole: bool, diagnostics: List[c.Diagnostic]) -> c.LayerResult:
        """``whole``: whether every row was put with another one, or told to be alone."""
        scope = c.Scope("layer", layer="content")
        columns = len(self.counts) + len(self.reasons)
        totals = [sum(counts[at] for counts in self.counts.values()) for at in range(3)]
        found = [*_shares("", totals, "cells", scope),
                 c.Metric("content.not_comparable", self.rows * len(self.reasons), unit="cells",
                          denominator=self.rows * columns, scope=scope),
                 c.Metric("content.columns.compared", len(self.counts), unit="columns", denominator=columns,
                          scope=scope),
                 c.Metric("content.columns.not_comparable", len(self.reasons), unit="columns", denominator=columns,
                          scope=scope)]
        for metric in _shares("rows", self._rows, "rows", scope):
            unknown = self.reasons and not metric.id.endswith((".rejected", ".compared"))
            # the same in what was compared: nobody knows whether they are in the rest
            found.append(c.Metric(metric.id, None, metric.unit, scope=scope, exactness="not_evaluated")
                         if unknown else metric)
        for at, severity, message in ((_REJECTED, "warning", "Columns with values that are not accepted"),
                                      (_ACCEPTED, "info", "Columns with differences that a tolerance accepts")):
            columns_with = [column for column, counts in self.counts.items() if counts[at]]
            if columns_with:
                diagnostics.append(_listed(f"{COMPARISON[at]}_values", message, columns_with, severity))
        diagnostics += [c.Diagnostic("not_comparable", "The values of a column cannot be compared", "warning", {
            "column": column, "reason": reason}) for column, reason in self.reasons.items()]
        if self.reasons and coverage == "full":
            coverage = "partial"
        # what a matching leaves out is of every column
        covered = tuple(self.counts) if coverage == "partial" and whole else ()
        if totals[_REJECTED]:
            equivalence = "rejected"
        elif coverage != "full":
            equivalence = "undetermined"
        else:
            equivalence = "accepted" if totals[_ACCEPTED] else "exact"
        return c.LayerResult("content", "completed", coverage, (*found, *self.metrics), tuple(diagnostics),
                             tuple(self.artifacts), equivalence=equivalence, covered=covered)


def _load_nested(handle: c.DatasetHandle, column: str, side: str, context: c.ExecutionContext, room: _Room
                 ) -> pa.Array:
    parts = []
    for batch in _batches(handle, [column], side, context, "content"):
        parts.append(batch.column(0))
        room.hold(parts[-1].nbytes, len(parts[-1]))
    return semantics.canonical(pa.chunked_array(parts)) if parts else pa.nulls(0)


def _check_places(places: pl.DataFrame, reference: Any, working: Any) -> None:
    for at, values in enumerate((reference, working)):
        if len(places) and int(places.to_series(at).max()) >= len(values):  # type: ignore[arg-type]
            raise c.ValidationError("invalid_spec", "The matching has rows that the dataset does not: it is of other "
                                                    "data")


def _check_rows(reference: c.DatasetHandle, working: c.DatasetHandle, matching: c.MatchingResult) -> None:
    """That every row of both datasets is in the matching. That of a sample is of other rows."""
    rows = [handle.row_count() for handle in (reference, working)]
    told = 2 * matching.matched + matching.missing + matching.extra + matching.ambiguous
    if matching.coverage != "sampled" and None not in rows and told != sum(rows):  # type: ignore[arg-type]
        raise c.ValidationError("invalid_spec", f"The matching has {told} rows and the datasets {rows[0]} and "
                                                f"{rows[1]}: it is of other data")


class _Differences:
    """The values that are not the same, one by one, in the store of the run. When there is no room for them they are
    still counted."""

    def __init__(self, context: c.ExecutionContext, keys: Sequence[str]):
        self._context, self.keys = context, list(keys)
        self._writer: Any = None
        self._why: Optional[c.DiskFull] = None
        self.wanted = context.artifact_store is not None

    def frames(self, column: str, rows: Sequence[Any], left: Any, right: Any, status: pl.Series,
               delta: Optional[pl.Series], keys: Callable[[], pl.DataFrame]) -> Iterator[pl.DataFrame]:
        """Those of some rows of a column. ``rows`` are their numbers in each dataset, and ``keys`` gives the keys of
        all of them, that are only read when they are needed."""
        places = np.flatnonzero(status.to_numpy() != _EXACT)
        if not self.wanted or not len(places):
            return
        known = keys()
        for start in range(0, len(places), DETAIL_ROWS):
            at = places[start:start + DETAIL_ROWS]
            values = {name: _written(side, at) for name, side in zip(_BOTH, (left, right))}
            yield pl.DataFrame({
                "column": pl.Series([column], dtype=pl.String).new_from_index(0, len(at)),
                "reference_row": pl.Series(np.asarray(rows[0][at]), dtype=pl.Int64),
                "working_row": pl.Series(np.asarray(rows[1][at]), dtype=pl.Int64),
                "status": status[at].replace_strict([_ACCEPTED, _REJECTED], list(COMPARISON[1:3]),
                                                    return_dtype=pl.String),
                **values, "delta": pl.Series([None], dtype=pl.Float64).new_from_index(0, len(at)) if delta is None
                else delta[at], **{f"key.{name}": known[name][at] for name in self.keys}})

    def write(self, frame: pl.DataFrame) -> None:
        if not self.wanted:
            return
        try:
            if self._writer is None:
                self._writer = self._context.artifact_store.writer(
                    DIFFERENCES, run_id=self._context.run_id, cancel=self._context.cancel_token,
                    disk_bytes=self._context.budget.disk_bytes)
            self._writer.write(frame)
        except c.DiskFull as exc:
            self.lose(exc)

    def lose(self, why: c.DiskFull) -> None:
        """Give up writing them: a part would look like all of them."""
        self._why, self.wanted = why, False
        self.close()

    def finish(self, count: int, diagnostics: List[c.Diagnostic]) -> List[c.ArtifactRef]:
        """The detail with the ``count`` values that there are, or without them."""
        if self._writer is not None:
            try:
                return [self._writer.finish()]
            except c.DiskFull as exc:
                self.lose(exc)
        if self._why is None:
            return []
        diagnostics.append(details_omitted(DIFFERENCES, count, self._why))
        return [self._context.artifact_store.omitted(DIFFERENCES, count)]

    def close(self) -> None:
        """Delete what was written, unless it was finished."""
        writer, self._writer = self._writer, None
        if writer is not None:
            writer.close()


def _written(values: Any, places: np.ndarray) -> pl.Series:
    if isinstance(values, pa.Array):
        return semantics.written_nested(values.take(pa.array(places)))
    return semantics.written(values[places])


def _status_of(left: Any, right: Any, nested: bool, rule: c.ToleranceRule) -> Tuple[pl.Series, Optional[pl.Series]]:
    if not nested:
        return _compare(left, right, rule)
    try:
        return _compare_nested(left, right), None
    except semantics.ENGINE_FAILURES as exc:
        raise c.ValidationError("unsupported_capability", f"their lists or objects cannot be read: {exc}") from exc


class _Comparer:
    """Compares the columns one by one, each in memory or, when it does not fit, by blocks from the disk."""

    def __init__(self, reference: c.DatasetHandle, working: c.DatasetHandle, matching: c.MatchingResult,
                 context: c.ExecutionContext, stack: ExitStack):
        self._handles, self._context, self._stack = (reference, working), context, stack
        self._pairs, self._count = matching.handles["pairs"], matching.matched
        self.numbers: Optional[List[np.ndarray]] = None  # those of the rows of a sample in their datasets
        self._can_cut = context.artifact_store is not None and matching.matched > 0
        self.differences = _Differences(context, [one for one, _ in matching.keys])
        stack.callback(self.differences.close)
        self.tally = _Tally(matching.matched)
        self._room = _Room(context)
        self._places: Optional[pl.DataFrame] = None
        self._keys: Optional[pl.DataFrame] = None
        self._fixed = 0  # the memory of both, that are held for all the columns
        self._scratch: Any = None
        self._blocks: Optional[PairedColumns] = None
        self._cut_keys: List[Any] = []
        self._status: np.ndarray = np.zeros(0, dtype=np.uint8)
        try:
            self._hold_places()
        except c.ValidationError as exc:
            self._check_can_cut(exc)
            self.tally.worst = self._cut_places()[0].array(self._count, np.uint8, _EXACT)

    def _check_can_cut(self, exc: c.ValidationError) -> None:
        if not (self._can_cut and c.out_of_memory(exc)):
            raise exc

    def _hold_places(self) -> None:
        names = ("reference_row", "working_row")
        places = _load(self._pairs, names, "pairs", self._context, self._room, "content").cast(pl.Int64)
        if len(places) != self._count:
            raise c.ValidationError("invalid_spec", f"The matching has {len(places)} pairs and says {self._count}")
        self._places, self._fixed = places, self._room.used
        self.tally.worst = np.zeros(len(places), dtype=np.uint8)

    def _cut_places(self) -> Tuple[Any, PairedColumns]:
        if self._blocks is None:
            self._scratch = self._stack.enter_context(self._context.artifact_store.scratch(
                self._context.budget))
            self._blocks = PairedColumns(*self._handles, self._pairs, self._count, self._context, self._scratch)
            self._status = self._scratch.array(self._count, np.uint8, _EXACT)
        return self._scratch, self._blocks

    def compare(self, pair: Pair, rule: c.ToleranceRule) -> None:
        if self._places is not None:
            self._room.used = self._fixed  # the column before is gone
            try:
                self._in_memory(pair, rule, self._places)
                return
            except c.ValidationError as exc:
                self._check_can_cut(exc)
        self._by_blocks(pair, rule)

    def _in_memory(self, pair: Pair, rule: c.ToleranceRule, places: pl.DataFrame) -> None:
        one, other = pair
        nested = _is_nested(one, other)
        sides: List[Any] = []
        for handle, column, side in zip(self._handles, (one.id, other.id), _BOTH):
            sides.append(_load_nested(handle, column, side, self._context, self._room) if nested else
                         _load(handle, [column], side, self._context, self._room, "content").to_series(0))
        _check_places(places, *sides)
        try:
            left, right = (side.take(places.to_series(at).to_arrow()) if nested else side.gather(places.to_series(at))
                           for at, side in enumerate(sides))
        except semantics.ENGINE_FAILURES as exc:
            raise c.ValidationError("unsupported_capability", f"they cannot be read: {exc}") from exc
        status, delta = _status_of(left, right, nested, rule)
        values = _Values()
        values.add(left, right, status, delta)
        rows = self._numbered([places.to_series(at).to_numpy() for at in (0, 1)])
        for frame in self.differences.frames(one.id, rows, left, right, status, delta, lambda: self._all_keys(places)):
            self.differences.write(frame)
        self.tally.add_values(one.id, values, status.to_numpy())

    def _numbered(self, rows: List[Any]) -> List[Any]:
        return rows if self.numbers is None else [known[side] for known, side in zip(self.numbers, rows)]

    def _all_keys(self, places: pl.DataFrame) -> pl.DataFrame:
        """The keys of the rows that are together, by their place. Nothing of a column is written before they are
        here: they may not fit."""
        names = self.differences.keys
        if self._keys is None and names:
            before = self._room.used
            found = _load(self._handles[0], names, "reference", self._context, self._room, "content")
            self._keys = found[places.to_series(0)].rename(dict(zip(found.columns, names)))
            self._fixed += self._room.used - before
        return pl.DataFrame() if self._keys is None else self._keys

    def _by_blocks(self, pair: Pair, rule: c.ToleranceRule) -> None:
        """Nothing of the column is told until all of it was compared: a value further down can stop it."""
        one, other = pair
        scratch, blocks = self._cut_places()
        nested = _is_nested(one, other)
        keys = [(0, name) for name in self.differences.keys] if self.differences.wanted else []
        values = _Values()
        with ExitStack() as stack:
            waiting = scratch.stream()
            stack.callback(waiting.delete)
            for start, end, (left, right) in blocks.blocks(((0, one.id), (1, other.id)), keys, _Room(self._context)):
                self._context.cancel_token.check()
                if not nested:
                    left, right = semantics.values_of(left), semantics.values_of(right)
                status, delta = _status_of(left, right, nested, rule)
                values.add(left, right, status, delta)
                self._status[start:end] = status.to_numpy()
                rows = self._numbered([side[start:end] for side in blocks.rows])
                try:
                    for frame in self.differences.frames(one.id, rows, left, right, status, delta,
                                                         lambda: self._some_keys(start, end)):
                        waiting.write(frame)
                except c.DiskFull as exc:
                    self.differences.lose(exc)
            if self.differences.wanted:
                for batch in waiting:
                    self.differences.write(pl.DataFrame(pl.from_arrow(batch)))
        self.tally.add_values(one.id, values, self._status)

    def _some_keys(self, start: int, end: int) -> pl.DataFrame:
        names = self.differences.keys
        if names and not self._cut_keys:
            blocks = self._cut_places()[1]
            self._cut_keys = [blocks.cut(0, name) for name in names]
        return pl.DataFrame({name: semantics.values_of(cut.load(start, end, _Room(self._context)))
                             for name, cut in zip(names, self._cut_keys)})


_SAMPLED_ROW_BYTES = 56  # its number in the pairs, and in each dataset and in the sample, for both sides


def _some_pairs(reference: c.DatasetHandle, working: c.DatasetHandle, matching: c.MatchingResult,
                sample: c.SampleConfig, context: c.ExecutionContext
                ) -> Tuple[List[c.DatasetHandle], c.MatchingResult, List[np.ndarray]]:
    """Some of the rows that go together, as if there were no others, and their numbers in each dataset."""
    names = ("reference_row", "working_row")
    limit = context.budget.memory_bytes
    if limit is not None and _SAMPLED_ROW_BYTES * min(sample.rows, matching.matched) > limit:
        raise c.ValidationError("resource_exhausted", "The sample does not fit in the memory of the run: ask for fewer "
                                                      "rows, or for all of them")
    pairs = RowsDataset(matching.handles["pairs"], sample_rows(matching.matched, sample))
    whole = replace(context, budget=c.ResourceBudget())  # what it takes was already looked at
    places = _load(pairs, names, "pairs", whole, _Room(whole), "content").cast(pl.Int64)
    found = [np.unique(places.to_series(at).to_numpy(), return_inverse=True) for at in (0, 1)]
    handles: List[c.DatasetHandle] = [RowsDataset(handle, rows) for handle, (rows, _) in
                                      zip((reference, working), found)]
    renumbered = FrameDataset(pl.DataFrame({name: at.astype(np.int64) for name, (_, at) in zip(names, found)}))
    return handles, replace(matching, coverage="sampled", matched=len(places), handles={"pairs": renumbered}), [
        rows for rows, _ in found]


def _compare_pairs(reference: c.DatasetHandle, working: c.DatasetHandle, matching: c.MatchingResult,
                   content: Sequence[Pair], profile: c.ValidationProfile, context: c.ExecutionContext,
                   diagnostics: List[c.Diagnostic], sample: Optional[c.SampleConfig] = None) -> _Tally:
    if matching.handles.get("pairs") is None:
        raise c.ValidationError("invalid_spec", f"The matching by '{matching.strategy}' does not say which rows go "
                                                "together")
    numbers = None
    checked = reference, working, matching
    if sample is not None:
        _check_rows(*checked)
        (reference, working), matching, numbers = _some_pairs(reference, working, matching, sample, context)
    with ExitStack() as stack:
        comparer = _Comparer(reference, working, matching, context, stack)
        comparer.numbers = numbers
        _check_rows(*checked)
        tally = comparer.tally
        for one, other in content:
            reason = _why_not(one, other)
            try:
                if reason is None:
                    comparer.compare((one, other), column_rule(profile, one))
            except c.ValidationError as exc:
                if exc.code != "unsupported_capability":
                    raise
                reason = exc.message
            if reason is not None:
                tally.lose(one.id, reason)
        different = sum(sum(counts[_ACCEPTED:]) for counts in tally.counts.values())
        tally.artifacts = comparer.differences.finish(different, diagnostics)
        tally.count_rows()  # before its working files are gone
    return tally


def _from_counts(reference: c.DatasetHandle, working: c.DatasetHandle, matching: c.MatchingResult,
                 content: Sequence[Pair], profile: c.ValidationProfile, diagnostics: List[c.Diagnostic]) -> _Tally:
    """Rows put together by what they hold are the same in every column that was looked at: there is nothing left to
    compare."""
    _check_rows(reference, working, matching)
    unseen = [one.id for one, other in content if (one.id, other.id) not in matching.compared]
    if unseen:
        raise c.ValidationError("invalid_spec", f"The rows were put together without looking at '{unseen[0]}': the "
                                                "matching was done with another mapping")
    tally = _Tally(matching.matched)
    for one, _ in content:
        tally.add(one.id, [matching.matched, 0, 0])
    strict = c.ToleranceRule()
    ignored = [one.id for one, _ in content if any(
        getattr(column_rule(profile, one), name) != getattr(strict, name)
        for name in ("atol", "rtol", "null_equivalence", "case_sensitive"))]
    if ignored:
        diagnostics.append(_listed("tolerances_not_used", "Whole rows are put together by their exact values: the "
                                   "tolerances of these columns need rows matched one by one", ignored))
    return tally


def compare_content(reference: c.DatasetHandle, working: c.DatasetHandle, matching: c.MatchingResult,
                    mapping: Optional[c.ColumnMap], profile: c.ValidationProfile, *,
                    context: Optional[c.ExecutionContext] = None, sample: Optional[c.SampleConfig] = None
                    ) -> c.LayerResult:
    """The ``content`` layer of a run: the values of the rows that ``matching`` put together, in the columns that go
    together and are not in its key. ``profile`` already has the tolerances of the project.

    Every compared value is ``exact``, ``accepted`` or ``rejected``, once. Rows without a pair are counted by the
    matching and not here. The coverage is that of the matching, or ``partial`` when a column cannot be compared;
    without full coverage it can be ``rejected``, never ``exact`` nor ``accepted``. It is ``partial`` too when a column
    of the key has another one with its name on the other side: they are not the pair that the key says.

    With a ``sample`` only some of the rows that go together are compared, and the coverage is ``sampled``. Rows put
    together by all they hold are already compared: there it does nothing.
    """
    context = context or c.ExecutionContext()
    if matching.strategy == "none" or matching.coverage == "not_evaluated":
        return _left_out("no_matching", "The rows were not put together: their values cannot be compared")
    if not matching.matched and (matching.missing or matching.extra or matching.ambiguous):
        return _left_out("no_common_rows", "No row of the reference goes with one of the working data")
    pairs = resolve_mapping(reference, working, mapping)
    known = [{key[side] for key in matching.keys} for side in (0, 1)]
    content = [pair for pair in pairs if not any(pair[side].id in known[side] for side in (0, 1))]
    apart = [one.id for one, other in pairs if (one, other) not in content and (one.id, other.id) not in matching.keys]
    if not content and not matching.keys:
        return _left_out("no_common_columns", "No column of the reference goes with one of the working data")
    diagnostics: List[c.Diagnostic] = []
    if matching.keys:
        diagnostics.append(_listed("key_columns", "Columns of the key: they are the same in rows that go together, and "
                                   "are not counted", [key[0] for key in matching.keys], "info"))
    if apart:
        diagnostics.append(_listed("columns_not_compared", "Columns that go together by their name, but not in the "
                                   "key: their values are not compared", apart))
    if not content:
        diagnostics.append(c.Diagnostic("no_content", "Only the key goes together: there are no other values to "
                                        "compare", "warning"))
    if matching.strategy in ("multiset", "group"):
        tally = _from_counts(reference, working, matching, content, profile, diagnostics)
        if sample is not None:
            diagnostics.append(c.Diagnostic("sample_not_used", "The rows were put together by all they hold: every one "
                                            "was looked at"))
            sample = None
    else:
        tally = _compare_pairs(reference, working, matching, content, profile, context, diagnostics, sample)
    if sample is not None:
        diagnostics.append(c.Diagnostic("sampled", "Only some of the rows that go together were compared", "info", {
            "rows": tally.rows, "of": matching.matched, "take": sample.take, "seed": sample.seed}))
        return tally.layer("sampled", False, diagnostics)
    whole = matching.coverage == "full"
    return tally.layer("partial" if apart and whole else matching.coverage, whole, diagnostics)


def _left_out(code: str, message: str) -> c.LayerResult:
    return c.LayerResult("content", "completed", "not_evaluated", excluded=True,
                         diagnostics=(c.Diagnostic(code, message),))
