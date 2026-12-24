"""The profile of each dataset, column by column, and the two side by side. No key is needed.

``databroom.core.profiling`` is what the data table shows: it has the whole table in memory and turns decimals into
floats. Here a column is read by blocks, one column at a time, null and NaN are told apart, and sums are exact, so two
datasets with the same values in another order have the same profile, to the last digit.

The distinct values of a column (and with them the median and the percentiles) have to be held in memory. When they do
not fit, those metrics are ``not_evaluated``; the others are still exact.
"""

import decimal
import math
from fractions import Fraction
from typing import Any, Dict, List, Mapping, Optional, Sequence, Tuple

import numpy as np
import polars as pl
import pyarrow as pa

from databroom.validation import contracts as c
from databroom.validation import semantics

BATCH_ROWS = 131_072
#: Memory for the distinct values of a column when the run has no limit of its own.
DEFAULT_MEMORY = 512 * 1024 * 1024
#: A column with more distinct values than this only tells its most frequent ones.
MAX_CATEGORIES = 100
TOP = 10

_PERCENTILES = (("p25", Fraction(1, 4)), ("median", Fraction(1, 2)), ("p75", Fraction(3, 4)))
_HELD = ("distinct", "duplicates", "uniqueness")
_COUNTED = ("text", "category", "boolean", "date", "datetime")  # their frequencies are told
_PER_SECOND = {"s": 1, "ms": 10 ** 3, "us": 10 ** 6, "ns": 10 ** 9}
_GENERAL = ("count", "nulls") + _HELD


# ---------------------------------------------------------------------------
# Exact numbers
# ---------------------------------------------------------------------------

def _as_float(value: Fraction) -> float:
    try:
        return float(value)
    except OverflowError:
        return math.inf if value > 0 else -math.inf


def _root(value: Fraction) -> float:
    """The square root, also when the number itself is out of the range of a float."""
    if value <= 0:
        return 0.0
    half = (value.numerator.bit_length() - value.denominator.bit_length()) // 2
    try:
        return math.ldexp(math.sqrt(value / Fraction(4) ** half), half)
    except OverflowError:
        return math.inf


def _decimal_text(value: Fraction, scale: Optional[int] = None) -> str:
    """A decimal as text: exact with a ``scale``, and with 38 digits without it."""
    if scale is not None:
        digits = int(value * 10 ** scale)
        return format(decimal.Decimal((digits < 0, tuple(map(int, str(abs(digits)))), -scale)), "f")
    with decimal.localcontext() as context:
        context.prec = 38
        return format((decimal.Decimal(value.numerator) / decimal.Decimal(value.denominator)).normalize(), "f")


class _Moments:
    """The exact sum of some numbers and of their squares, in any order and in any blocks.

    A float is a whole number of up to 53 bits times a power of two. Those are cut in pieces of 18 bits, so numpy can
    add the pieces (and their products) of a block without rounding; the totals are Python integers."""

    _BLOCK = 2 ** 17  # 36 bits of a product + 17 = the 53 that a float holds
    _SHIFT = 1126  # the least power of two in a float is 2 ** -1126

    def __init__(self) -> None:
        self.count = 0
        self._sum = 0
        self._squares = 0

    def add(self, values: np.ndarray) -> None:
        """Finite floats, or whole numbers of any size (numpy integers or Python ones)."""
        self.count += len(values)
        if values.dtype.kind in "iuO" and len(values):
            if max(abs(int(values.min())), abs(int(values.max()))) >= 2 ** 53:
                whole = [int(value) for value in values]
                self._sum += sum(whole) << self._SHIFT
                self._squares += sum(value * value for value in whole) << 2 * self._SHIFT
                return
        values = values.astype(np.float64)
        for start in range(0, len(values), self._BLOCK):
            self._add_block(values[start:start + self._BLOCK])

    def _add_block(self, values: np.ndarray) -> None:
        fraction, exponent = np.frexp(values)
        whole = np.abs(fraction * 2.0 ** 53).astype(np.int64)
        sign = np.sign(fraction)
        pieces = [(whole & 0x3FFFF).astype(float), (whole >> 18 & 0x3FFFF).astype(float), (whole >> 36).astype(float)]
        least = int(exponent.min())
        group = exponent - least

        def added(weights: np.ndarray, shift: int, times: int = 1) -> List[int]:
            return [int(total) * times << shift for total in np.bincount(group, weights=weights)]

        sums = [added(piece * sign, 18 * at) for at, piece in enumerate(pieces)]
        squares = [added(pieces[a] * pieces[b], 18 * (a + b), 1 if a == b else 2) for a in range(3)
                   for b in range(a, 3)]
        for at in range(len(sums[0])):
            power = least + at - 53 + self._SHIFT
            self._sum += sum(part[at] for part in sums) << power
            self._squares += sum(part[at] for part in squares) << 2 * power

    def total(self) -> Fraction:
        return Fraction(self._sum, 1 << self._SHIFT)

    def mean_square(self) -> Fraction:
        return Fraction(self._squares, self.count << 2 * self._SHIFT)

    def variance(self) -> Optional[Fraction]:
        """Of a sample (divided by the count less one), or ``None`` with fewer than two values."""
        if self.count < 2:
            return None
        squares = Fraction(self._squares, 1 << 2 * self._SHIFT)
        return (squares - self.total() ** 2 / self.count) / (self.count - 1)


def _added(table: pl.DataFrame) -> pl.DataFrame:
    """``value`` and ``count`` with each value once, by value. Sorting takes a fraction of the memory of a
    ``group_by``, and the percentiles need the order."""
    table = table.sort("value")
    last = (table["value"] != table["value"].shift(-1)).fill_null(True)
    ends = table["count"].cum_sum().filter(last)
    return pl.DataFrame({"value": table["value"].filter(last), "count": ends - ends.shift(1).fill_null(0)})


class _Distinct:
    """How many times each value appears, while it fits in ``limit`` bytes."""

    def __init__(self, limit: int):
        self._limit = limit
        self._parts: List[pl.DataFrame] = []
        self._merged = 0  # rows of the first part, which has each value once
        self.fits = True

    def add(self, values: pl.Series) -> None:
        if not self.fits or not len(values):
            return
        ones = pl.repeat(1, len(values), dtype=pl.Int64, eager=True)
        self._parts.append(_added(pl.DataFrame({"value": values, "count": ones})))
        waiting = sum(len(part) for part in self._parts) - self._merged
        if waiting >= max(self._merged, 1) or self._size() > self._limit:
            self._merge()

    def _size(self) -> int:
        return sum(int(part.estimated_size()) for part in self._parts)

    def _merge(self) -> None:
        if len(self._parts) > 1:
            parts, self._parts = pl.concat(self._parts), []
            self._parts = [_added(parts)]
        self._merged = len(self._parts[0]) if self._parts else 0
        if self._size() > self._limit:
            self.fits = False
            self._parts = []

    def table(self) -> Optional[pl.DataFrame]:
        """``value`` and ``count``, by value; ``None`` when it did not fit."""
        self._merge()
        if not self.fits:
            return None
        return self._parts[0] if self._parts else pl.DataFrame({"value": [], "count": []})


def _percentile(table: pl.DataFrame, share: Fraction) -> Any:
    """Between the two nearest values, in proportion (as pandas and numpy do)."""
    ends = table["count"].cum_sum()
    place = share * (int(ends[-1]) - 1)
    low = math.floor(place)
    below, above = (table["value"][int(ends.search_sorted(at + 1, side="left"))]
                    for at in (low, min(low + 1, int(ends[-1]) - 1)))
    if below == above or place == low:
        return Fraction(below) if not isinstance(below, float) or math.isfinite(below) else below
    if any(isinstance(value, float) and math.isinf(value) for value in (below, above)):
        return float(below) + float(above)  # the infinite one, or NaN between both
    return Fraction(below) + (Fraction(above) - Fraction(below)) * (place - low)


# ---------------------------------------------------------------------------
# One column
# ---------------------------------------------------------------------------

def _unscaled(array: pa.Array) -> np.ndarray:
    """The whole numbers behind decimals of 128 bits without missing values: 1.10 is 110."""
    halves = np.frombuffer(array.buffers()[1], dtype=np.int64)[2 * array.offset:2 * (array.offset + len(array))]
    low, high = halves[::2], halves[1::2]
    if np.array_equal(high, low >> 63):  # they fit in 64 bits
        return low
    return np.array([(int(top) << 64) + (int(bottom) & 0xFFFFFFFFFFFFFFFF) for top, bottom in zip(high, low)], object)


def _moment_text(value: int, logical: str, unit: str, zoned: bool) -> str:
    if logical == "date":
        unit = "D"
    text = str(np.datetime_as_string(np.array(value, dtype=f"datetime64[{unit}]")))
    if logical == "date":
        return text
    text = text.rstrip("0").rstrip(".") if "." in text else text
    return text.split("T")[1] if logical == "time" else text + ("Z" if zoned else "")


class _Column:
    """What is known of a column after reading some blocks of it."""

    def __init__(self, spec: c.ColumnSpec, limit: int):
        self.spec = spec
        self.logical = spec.logical_dtype
        self.kind, details = semantics.value_type(spec)  # of the categories, for a category
        self.zoned = details.get("timezone") is not None
        self.problem: Optional[str] = spec.metadata.get(semantics.NOT_EVALUABLE)
        self.nulls: Optional[int] = 0
        self.rows = self.nan = self.infinite = self.empty = self.true = 0
        self.valid = 0  # values that are there and are numbers, if they had to be
        self.moments = _Moments()
        self.infinities = 0.0
        self.least: Any = None
        self.most: Any = None
        self.unit = "us"
        self.scale = 0
        self.distinct = _Distinct(limit)

    def add(self, array: pa.Array) -> None:
        if pa.types.is_dictionary(array.type):
            array = array.dictionary_decode()  # first: a category can be null too
        self.rows += len(array)
        self.nulls = (self.nulls or 0) + array.null_count
        if self.logical in ("null", "nested"):
            return
        array = semantics.canonical(array.drop_null())
        values = semantics.values_of(array)
        if self.logical in semantics.NUMERIC:
            values = self._add_numbers(array, values)
        elif self.logical == "boolean":
            self.true += int(values.sum() or 0)
        elif self.logical == "text":
            lengths = values.str.len_chars()
            self.empty += int((lengths == 0).sum())
            self.moments.add(lengths.to_numpy())
            self._extremes(lengths)
        elif values.dtype.is_temporal():
            self.unit = getattr(values.dtype, "time_unit", None) or "ns"
            values = values.to_physical().cast(pl.Int64)
            self._extremes(values)
        self.valid += len(values)
        self.distinct.add(values)

    def _add_numbers(self, array: pa.Array, values: pl.Series) -> pl.Series:
        if self.logical == "float":
            values = values.cast(pl.Float64)
            here = values.is_not_nan()
            self.nan += len(values) - int(here.sum())
            values = values.filter(here) + 0.0  # -0.0 is 0.0
            numbers = values.to_numpy()
            finite = np.isfinite(numbers)
            self.infinite += int((~finite).sum())
            for value in np.unique(numbers[~finite]):  # both of them make NaN
                self.infinities += float(value)
            self.moments.add(numbers[finite])
        elif self.logical == "decimal":
            self.scale = array.type.scale
            self.moments.add(_unscaled(array))
        else:
            self.moments.add(values.to_numpy())
        self._extremes(values)
        return values

    def _extremes(self, values: pl.Series) -> None:
        if len(values):
            least: Any = values.min()
            most: Any = values.max()
            self.least = least if self.least is None else min(self.least, least)
            self.most = most if self.most is None else max(self.most, most)

    # -- metrics --

    def metrics(self) -> Tuple[List[c.Metric], List[c.Diagnostic]]:
        scope = c.Scope("column", layer="profile", column=self.spec.id)
        found: List[c.Metric] = []
        lost: List[str] = []

        def tell(name: str, value: Any, unit: Optional[str] = None, of: Optional[int] = None) -> None:
            # an infinite result of finite numbers is one that no float can hold
            beyond = name in ("sum", "mean", "std") and not self.infinite and isinstance(value, float) \
                and math.isinf(value)
            found.append(c.Metric(f"profile.{name}", value, unit=unit, denominator=of, scope=scope,
                                  exactness="approximate" if beyond else "exact"))

        def lose(*names: str) -> None:
            lost.extend(names)
            found.extend(c.Metric(f"profile.{name}", None, scope=scope, exactness="not_evaluated") for name in names)

        tell("type", self.logical)
        if self.logical == "datetime":
            tell("timezone", self.spec.metadata.get("timezone"))
        if self.logical == "category":
            tell("value_type", self.kind)
            if self.kind == "datetime":
                tell("timezone", self.spec.metadata.get("value_timezone"))
        tell("count", self.rows, "rows")
        reason = self.problem
        if reason is not None:
            self.nulls = self.spec.metadata.get("nulls")
        if self.nulls is None:
            lose("nulls")
        else:
            tell("nulls", self.nulls, "rows", self.rows)
        if reason is not None or self.logical == "nested":
            lose(*_HELD)
            why = "its values are lists or objects" if reason is None else reason
            return found, [self._lost(lost, "type", why)]
        table = self.distinct.table()
        if table is None:
            lose(*_HELD)
        else:
            tell("distinct", len(table), "values", self.valid)
            tell("duplicates", self.valid - len(table), "values", self.valid)
            tell("uniqueness", len(table) / self.valid if self.valid else None, of=self.valid)
        if self.logical in semantics.NUMERIC:
            self._numbers(tell)
            if table is None:
                lose(*(name for name, _ in _PERCENTILES))
            else:
                for name, share in _PERCENTILES:
                    value = self._number(_percentile(table, share)) if len(table) else None
                    tell(name, value, self._unit(), self.valid)
        elif self.logical == "text":
            mean = _as_float(self.moments.total() / self.valid) if self.valid else None
            tell("empty", self.empty, "values", self.valid)
            for name, value in (("length_min", self.least), ("length_max", self.most), ("length_mean", mean)):
                tell(name, value, "characters", self.valid)
        elif self.logical == "boolean":
            tell("true", self.true, "values", self.valid)
            tell("false", self.valid - self.true, "values", self.valid)
        elif self.logical in ("date", "datetime", "time", "duration"):
            self._moments_of_time(tell)
        diagnostics = [self._lost(lost, "memory", "its distinct values do not fit in memory")] if lost else []
        if table is not None and self.logical in _COUNTED:
            diagnostics.append(self._frequencies(table))
        return found, diagnostics

    def _lost(self, names: List[str], reason: str, message: str) -> c.Diagnostic:
        return c.Diagnostic("not_evaluated", f"Some metrics of the column were not computed: {message}", "warning", {
            "column": self.spec.id, "metrics": [f"profile.{name}" for name in names], "reason": reason})

    def _unit(self) -> Optional[str]:
        return "decimal" if self.logical == "decimal" else None

    def _number(self, value: Any) -> Any:
        """A percentile: exact as text for decimals, a whole number for integers when it is one."""
        if not isinstance(value, Fraction):
            return value
        if self.logical == "decimal":
            exact = value * 10 ** self.scale
            return _decimal_text(value, self.scale if exact.denominator == 1 else None)
        return int(value) if self.logical == "integer" and value.denominator == 1 else _as_float(value)

    def _numbers(self, tell: Any) -> None:
        ends = [self.least, self.most]
        total, spread = self.moments.total(), self.moments.variance()
        if self.logical == "decimal":
            ends = [None if end is None else _decimal_text(Fraction(end), self.scale) for end in ends]
            total /= 10 ** self.scale
            spread = None if spread is None else spread / 100 ** self.scale
        mean = total / self.valid if self.valid else None
        values: Dict[str, Any] = {"sum": self._number(total), "mean": None if mean is None else (
            self._number(mean) if self.logical == "decimal" else _as_float(mean)),
            "std": None if spread is None else _root(spread)}
        if self.infinite:
            values = {"sum": self.infinities, "mean": self.infinities, "std": math.nan if self.valid > 1 else None}
        tell("min", ends[0], self._unit(), self.valid)
        tell("max", ends[1], self._unit(), self.valid)
        tell("sum", values["sum"], self._unit(), self.valid)
        tell("mean", values["mean"], self._unit(), self.valid)
        tell("std", values["std"], None, self.valid)
        if self.logical == "float":
            tell("nan", self.nan, "rows", self.rows)
            tell("infinite", self.infinite, "values", self.valid)

    def _text(self, value: Any) -> Any:
        """A value as it is shown."""
        if self.kind in ("date", "datetime", "time"):
            return _moment_text(int(value), self.kind, self.unit, self.zoned)
        if self.kind == "duration":
            return self._seconds(int(value))
        if isinstance(value, (str, bool, int, float)):
            return value if not isinstance(value, float) or math.isfinite(value) else str(value)
        return str(value)

    def _seconds(self, value: int) -> Any:
        seconds = Fraction(value, _PER_SECOND[self.unit])
        return int(seconds) if seconds.denominator == 1 else _as_float(seconds)

    def _moments_of_time(self, tell: Any) -> None:
        there = self.least is not None
        if self.logical == "duration":
            tell("min", self._seconds(self.least) if there else None, "seconds", self.valid)
            tell("max", self._seconds(self.most) if there else None, "seconds", self.valid)
            return
        tell("min", self._text(self.least) if there else None, self.logical, self.valid)
        tell("max", self._text(self.most) if there else None, self.logical, self.valid)
        if self.logical != "time":
            width = self.most - self.least if there else None
            days = self.logical == "date"
            tell("range", width if days or width is None else self._seconds(width), "days" if days else "seconds",
                 self.valid)

    def _frequencies(self, table: pl.DataFrame) -> c.Diagnostic:
        complete = len(table) <= MAX_CATEGORIES
        shown = table.sort(["count", "value"], descending=[True, False]).head(MAX_CATEGORIES if complete else TOP)
        values = [{"value": self._text(value), "count": count} for value, count in shown.iter_rows()]
        return c.Diagnostic("frequencies", "The values of the column and how many times each one appears", details={
            "column": self.spec.id, "values": values, "distinct": len(table), "complete": complete})


def profile_dataset(handle: c.DatasetHandle, *, context: Optional[c.ExecutionContext] = None) -> c.LayerResult:
    """The metrics of every column (``profile.mean``...), exact and on every row. It compares nothing, so it says
    nothing about equivalence. ``std`` is of a sample (count less one); ``p25``, ``median`` and ``p75`` go between the
    two nearest values. Missing values and NaN are counted and are in no other metric; ``distinct``, ``mean``... are
    ``None`` when no value is left, never zero."""
    context = context or c.ExecutionContext()
    # sorting them with the ones of the next blocks needs room for several times as many
    limit = max((context.budget.memory_bytes or DEFAULT_MEMORY) // 4, 1)
    columns = handle.schema()
    scope = c.Scope("layer", layer="profile")
    known = handle.row_count()
    rows = None if known is None else int(known)
    metrics: List[c.Metric] = []
    diagnostics: List[c.Diagnostic] = []
    covered: List[str] = []
    for at, spec in enumerate(columns):
        context.cancel_token.check()
        column = _Column(spec, limit)
        if column.problem is None:
            try:
                for batch in handle.iter_batches([spec.id], BATCH_ROWS):
                    context.cancel_token.check()
                    column.add(batch.column(0))
                rows = column.rows if rows is None else rows
            except c.ValidationError as exc:  # its type can be read, and one of its values cannot
                if exc.code != "unsupported_capability":
                    raise
                column.problem = exc.message
        if column.problem is not None:
            column.rows = rows if rows is not None else 0
        else:  # a metric that was lost says it by itself
            covered.append(spec.id)
        found, told = column.metrics()
        metrics += found
        diagnostics += told
        if context.progress is not None:
            context.progress({"layer": "profile", "column": spec.id, "done": at + 1, "total": len(columns)})
    metrics += [c.Metric("profile.rows", rows, unit="rows", scope=scope,
                         exactness="exact" if rows is not None else "not_evaluated"),
                c.Metric("profile.columns", len(columns), unit="columns", scope=scope)]
    whole = all(metric.exactness != "not_evaluated" for metric in metrics)
    return c.LayerResult("profile", "completed", "full" if whole else "partial", tuple(metrics), tuple(diagnostics),
                         covered=() if whole else tuple(covered))


# ---------------------------------------------------------------------------
# Two profiles
# ---------------------------------------------------------------------------

_Columns = Dict[str, Dict[str, c.Metric]]


def _columns(profile: c.LayerResult) -> _Columns:
    found: _Columns = {}
    for metric in profile.metrics:
        if metric.scope.column is not None:
            found.setdefault(metric.scope.column, {})[metric.id[len("profile."):]] = metric
    return found


def _details(profile: c.LayerResult, code: str) -> Dict[str, Mapping[str, Any]]:
    return {item.details["column"]: item.details for item in profile.diagnostics if item.code == code}


def _as_spec(name: str, metrics: Mapping[str, c.Metric]) -> c.ColumnSpec:
    zone = metrics["timezone"].value if "timezone" in metrics else None
    kind = metrics["type"].value
    details = {"timezone": zone}
    if kind == "category":
        details = {"value_type": metrics["value_type"].value, "value_timezone": zone}
    return c.ColumnSpec(name, name, kind, kind, metadata=details)


def _plain_value(value: Any, kind: str) -> Any:
    """A value of a metric or a frequency, so that equal ones of comparable types are equal: a date is its midnight."""
    if kind == "date" and value is not None:
        return f"{value}T00:00:00"
    if kind == "decimal" and value is not None:
        return Fraction(value)
    return value


def _delta(one: c.Metric, other: c.Metric) -> Tuple[str, Any, Optional[str], str]:
    """``(kind, value, unit, exactness)``: the ``delta`` (working less reference) of numbers, whether anything else is
    ``equal``. The difference is exact, and rounded once when one of them is a float."""
    units = one.unit, other.unit
    if "not_evaluated" in (one.exactness, other.exactness):
        return "delta", None, None, "not_evaluated"
    texts = [unit in ("date", "datetime", "time") for unit in units]
    if any(texts) or isinstance(one.value, (bool, str)) and "decimal" not in units:
        if None in (one.value, other.value):
            return "equal", None, None, "exact"
        return "equal", _plain_value(one.value, units[0] or "") == _plain_value(other.value, units[1] or ""), None, \
            "exact"
    unit = units[0] if units[0] == units[1] else None
    if None in (one.value, other.value):
        return "delta", None, unit, "exact"
    values = [metric.value for metric in (one, other)]
    exactness = "approximate" if "approximate" in (one.exactness, other.exactness) else "exact"
    if any(isinstance(value, float) and not math.isfinite(value) for value in values):
        return "delta", float(values[1]) - float(values[0]), unit, exactness
    numbers = [Fraction(value) for value in values]
    if set(units) == {"days", "seconds"}:  # the range of dates and of times
        numbers = [number * 86400 if metric.unit == "days" else number for number, metric in zip(numbers, (one, other))]
        unit = "seconds"
    difference = numbers[1] - numbers[0]
    if any(isinstance(value, float) for value in values):
        rounded = _as_float(difference)
        return "delta", rounded, unit, "approximate" if math.isinf(rounded) else exactness
    if "decimal" in units:
        with decimal.localcontext() as context:
            context.prec = 200
            return "delta", format(decimal.Decimal(values[1]) - decimal.Decimal(values[0]), "f"), "decimal", exactness
    return "delta", int(difference), unit, exactness


def _told(metric: c.Metric, side: str, scope: c.Scope) -> c.Metric:
    return c.Metric(f"{metric.id}.{side}", metric.value, metric.unit, metric.denominator, scope, metric.exactness)


def _compare_categories(name: str, details: Sequence[Optional[Mapping[str, Any]]], kinds: Sequence[str],
                        scope: c.Scope) -> Tuple[List[c.Metric], List[c.Diagnostic]]:
    if None in details:
        return [], []
    names = "profile.categories.missing", "profile.categories.extra"
    if not all(side is not None and side["complete"] for side in details):
        return [c.Metric(one, None, scope=scope, exactness="not_evaluated") for one in names], []
    sides = [[item["value"] for item in side["values"]] for side in details if side is not None]
    same = [{_plain_value(value, kind) for value in values} for values, kind in zip(sides, kinds)]
    missing = [value for value in sides[0] if _plain_value(value, kinds[0]) not in same[1]]
    extra = [value for value in sides[1] if _plain_value(value, kinds[1]) not in same[0]]
    metrics = [c.Metric(one, len(values), unit="values", denominator=len(side), scope=scope)
               for one, values, side in zip(names, (missing, extra), sides)]
    if not missing and not extra:
        return metrics, []
    return metrics, [c.Diagnostic("categories", "Values that only one of the datasets has", "warning", {
        "column": name, "missing": missing, "extra": extra})]


def compare_profiles(ref_profile: c.LayerResult, work_profile: c.LayerResult, mapping: Optional[c.ColumnMap] = None
                     ) -> c.LayerResult:
    """The two profiles side by side: ``profile.mean.reference``, ``.working`` and ``.delta`` (working less
    reference), or ``.equal`` for what is not a number. The scope is the reference column. A working column that no
    reference column goes with has ``.extra``, under its own id. Columns are paired by ``mapping``, or by equal ids
    without it. Two equal profiles do not mean equal data: this layer never says whether they are the same."""
    left, right = _columns(ref_profile), _columns(work_profile)
    pairs = {name: name for name in left if name in right} if mapping is None else dict(mapping.pairs)
    for name, side, columns in [(pair[at], side, columns) for pair in pairs.items()
                                for at, (side, columns) in enumerate((("reference", left), ("working data", right)))]:
        if name not in columns:
            raise c.ValidationError("invalid_mapping", f"The profile of the {side} has no column '{name}'")
    metrics: List[c.Metric] = []
    diagnostics: List[c.Diagnostic] = []
    frequencies = _details(ref_profile, "frequencies"), _details(work_profile, "frequencies")
    for name, one in left.items():
        scope = c.Scope("column", layer="profile", column=name)
        metrics += [_told(metric, "reference", scope) for metric in one.values()]
        if name not in pairs:
            continue
        other = right[pairs[name]]
        metrics += [_told(metric, "working", scope) for metric in other.values()]
        specs = _as_spec(name, one), _as_spec(name, other)
        can = semantics.comparable(*specs)
        if not can:
            diagnostics.append(c.Diagnostic("incompatible_types", "Only the counts of the columns can be compared: "
                                            "their types are different", "warning", {
                                                "column": name, "reference": one["type"].value,
                                                "working": other["type"].value}))
        for key in dict.fromkeys((*one, *other)):
            if key in ("type", "timezone", "value_type") or not (can or key in _GENERAL):
                continue
            if key in one and key in other:
                kind, value, unit, exactness = _delta(one[key], other[key])
            else:  # only one of the types has it
                kind, value, unit, exactness = "delta", None, None, "not_evaluated"
            metrics.append(c.Metric(f"profile.{key}.{kind}", value, unit=unit, scope=scope, exactness=exactness))
        if can:
            found, told = _compare_categories(name, [side.get(key) for side, key in
                                                     zip(frequencies, (name, pairs[name]))],
                                              [semantics.value_type(spec)[0] for spec in specs], scope)
            metrics += found
            diagnostics += told
    used = set(pairs.values())
    for name, one in right.items():
        if name not in used:
            scope = c.Scope("column", layer="profile", column=name)
            metrics += [_told(metric, "extra", scope) for metric in one.values()]
    for side, profile in (("reference", ref_profile), ("working", work_profile)):
        metrics += [_told(metric, side, metric.scope) for metric in profile.metrics if metric.scope.column is None]
        diagnostics += [c.Diagnostic(item.code, item.message, item.severity, {**item.details, "side": side})
                        for item in profile.diagnostics]
    coverage = min((profile.coverage for profile in (ref_profile, work_profile)), key=(
        "not_evaluated", "partial", "sampled", "full").index)
    seen = [set(columns) if profile.coverage == "full" else set(profile.covered)
            for profile, columns in ((ref_profile, left), (work_profile, right))]
    whole = [name for name in left if name in seen[0] and (name not in pairs or pairs[name] in seen[1])
             and (name in used or name not in right or name in seen[1])]
    whole += [name for name in right if name not in used and name not in left and name in seen[1]]
    return c.LayerResult("profile", "completed", coverage, tuple(metrics), tuple(diagnostics),
                         covered=tuple(whole) if coverage == "partial" else ())
