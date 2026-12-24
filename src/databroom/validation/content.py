"""The values of the rows that go together: which are the same, which are accepted by a tolerance and which are not.

A value is ``exact`` when it is the same whatever the type of each side, ``accepted`` when it is not and the rule of its
column allows the difference, and ``rejected`` otherwise. What cannot be compared (a text with a number) is told apart,
and then nothing is certified. That the types are different is for the layer of types.

Rows without a pair are not here: the matching tells them. One pair of columns is held in memory at a time.
"""

import decimal
import math
from dataclasses import dataclass
from fractions import Fraction
from typing import Any, Dict, Iterator, List, Optional, Sequence, Tuple

import numpy as np
import pandas as pd  # type: ignore[import-untyped]
import polars as pl
import pyarrow as pa
import pyarrow.compute as pc

from databroom.validation import contracts as c
from databroom.validation import semantics
from databroom.validation.adapters import FrameDataset
from databroom.validation.mapping import Pair, resolve_mapping
from databroom.validation.matching import _align, _batches, _load, _Room
from databroom.validation.profiling import _as_float, _Moments, _root
from databroom.validation.structure import _listed
from databroom.validation.tolerances import column_rule

COMPARISON = ("exact", "accepted", "rejected", "not_comparable")
_EXACT, _ACCEPTED, _REJECTED = range(3)
_BOTH = ("reference", "working")
_WHOLE = 2.0 ** 127  # whole numbers below it fit in 128 bits
_HELD = 1.7e38  # and so do those below it once their size was rounded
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
    """How far the numbers of a column are from their reference."""

    def __init__(self, left: pl.Series, delta: pl.Series):
        there = delta.is_not_null()
        finite = delta.is_finite().fill_null(False)
        self.count = int(there.sum())
        self._overflow = int(finite.sum()) < self.count  # a difference that no float can hold
        errors = delta.filter(finite)
        self._signed, self._sizes = _Moments(), _Moments()
        self._signed.add(errors.to_numpy())
        self._sizes.add(errors.abs().to_numpy())
        self._largest: Any = delta.filter(there).abs().max()
        # over a reference of 0 any difference is infinitely large, and that is no overflow
        table = pl.DataFrame({"d": delta.filter(there).abs(), "base": _as_floats(left).filter(there).abs()})
        share = pl.when(pl.col("d") == 0).then(0.0).otherwise(pl.col("d") / pl.col("base"))
        self._share, self._over_zero = table.select(
            share.max(), ((pl.col("base") == 0) & (pl.col("d") > 0)).any().alias("over")).row(0)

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


class _Tally:
    """What is known of each pair of columns, and of the rows as a whole."""

    def __init__(self, rows: int):
        self.rows = rows
        self.counts: Dict[str, List[int]] = {}
        self.reasons: Dict[str, str] = {}
        self.metrics: List[c.Metric] = []
        self._worst = pl.Series([_EXACT], dtype=pl.UInt8).new_from_index(0, rows)

    def add(self, column: str, counts: List[int], more: Sequence[c.Metric] = ()) -> None:
        self.counts[column] = counts
        self._tell(column, COMPARISON[max((at for at, count in enumerate(counts) if count), default=_EXACT)])
        self.metrics += [*_shares("", counts, "cells", self._scope(column)), *more]

    def add_values(self, column: str, lacking: int, status: pl.Series, errors: Optional[_Errors] = None) -> None:
        scope = self._scope(column)
        self.add(column, [int((status == at).sum()) for at in (_EXACT, _ACCEPTED, _REJECTED)], [
            c.Metric("content.missing_in_one", lacking, unit="cells", denominator=self.rows, scope=scope),
            *([] if errors is None else errors.metrics(scope))])
        self._worst = pl.DataFrame({"a": self._worst, "b": status}).select(pl.max_horizontal("a", "b")).to_series()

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
        rows = [int((self._worst == at).sum()) for at in (_EXACT, _ACCEPTED, _REJECTED)]
        for metric in _shares("rows", rows, "rows", scope):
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
                             equivalence=equivalence, covered=covered)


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


def _compare_pair(reference: c.DatasetHandle, working: c.DatasetHandle, pair: Pair, places: pl.DataFrame,
                  rule: c.ToleranceRule, context: c.ExecutionContext, room: _Room, tally: _Tally) -> None:
    one, other = pair
    sources = tuple(zip((reference, working), (one.id, other.id), _BOTH))
    if _is_nested(one, other):
        try:
            arrays = [_load_nested(handle, column, side, context, room) for handle, column, side in sources]
            _check_places(places, *arrays)
            arrays = [array.take(places.to_series(at).to_arrow()) for at, array in enumerate(arrays)]
            lacking = pc.sum(pc.xor(arrays[0].is_null(), arrays[1].is_null())).as_py() or 0
            status = _compare_nested(*arrays)
        except semantics.ENGINE_FAILURES as exc:
            raise c.ValidationError("unsupported_capability", f"their lists or objects cannot be read: {exc}") from exc
        tally.add_values(one.id, lacking, status)
        return
    values = [_load(handle, [column], side, context, room, "content").to_series(0) for handle, column, side in sources]
    _check_places(places, *values)
    left, right = (side.gather(places.to_series(at)) for at, side in enumerate(values))
    status, delta = _compare(left, right, rule)
    tally.add_values(one.id, int((left.is_null() != right.is_null()).sum()), status,
                     None if delta is None else _Errors(left, delta))


def _compare_pairs(reference: c.DatasetHandle, working: c.DatasetHandle, matching: c.MatchingResult,
                   content: Sequence[Pair], profile: c.ValidationProfile, context: c.ExecutionContext) -> _Tally:
    handle = matching.handles.get("pairs")
    if handle is None:
        raise c.ValidationError("invalid_spec", f"The matching by '{matching.strategy}' does not say which rows go "
                                                "together")
    room = _Room(context)
    places = _load(handle, ("reference_row", "working_row"), "pairs", context, room, "content").cast(pl.Int64)
    if len(places) != matching.matched:
        raise c.ValidationError("invalid_spec", f"The matching has {len(places)} pairs and says {matching.matched}")
    _check_rows(reference, working, matching)
    tally = _Tally(len(places))
    held = room.used
    for one, other in content:
        room.used = held  # those of the column before are gone
        reason = _why_not(one, other)
        try:
            if reason is None:
                _compare_pair(reference, working, (one, other), places, column_rule(profile, one), context, room, tally)
        except c.ValidationError as exc:
            if exc.code != "unsupported_capability":
                raise
            reason = exc.message
        if reason is not None:
            tally.lose(one.id, reason)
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
                    context: Optional[c.ExecutionContext] = None) -> c.LayerResult:
    """The ``content`` layer of a run: the values of the rows that ``matching`` put together, in the columns that go
    together and are not in its key. ``profile`` already has the tolerances of the project.

    Every compared value is ``exact``, ``accepted`` or ``rejected``, once. Rows without a pair are counted by the
    matching and not here. The coverage is that of the matching, or ``partial`` when a column cannot be compared;
    without full coverage it can be ``rejected``, never ``exact`` nor ``accepted``. It is ``partial`` too when a column
    of the key has another one with its name on the other side: they are not the pair that the key says.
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
    else:
        tally = _compare_pairs(reference, working, matching, content, profile, context)
    whole = matching.coverage == "full"
    return tally.layer("partial" if apart and whole else matching.coverage, whole, diagnostics)


def _left_out(code: str, message: str) -> c.LayerResult:
    return c.LayerResult("content", "completed", "not_evaluated", excluded=True,
                         diagnostics=(c.Diagnostic(code, message),))
