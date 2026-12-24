"""Which rows of the working data go with those of the reference, without guessing.

Keys are compared by their exact value, whatever the type of each side: a whole number is never compared through a
float. A key that is repeated or has a missing value is told and pairs nothing, so no row is ever multiplied. Rows
that are put together by what they hold (``multiset``, ``group``) are counted, never paired: nothing says that a row
that is missing became one that is extra.

The columns that are needed are held in memory. When they do not fit in the budget they are cut in parts on the disk
(:mod:`~databroom.validation.partitioning`), if the run has where to write, and the work is refused
(``resource_exhausted``) otherwise; it never goes on with a part of them.
"""

import itertools
import math
from dataclasses import dataclass, field, replace
from typing import Any, Callable, Dict, FrozenSet, Iterator, List, Mapping, Optional, Sequence, Set, Tuple

import polars as pl
import pyarrow as pa

from databroom.validation import contracts as c
from databroom.validation import semantics
from databroom.validation.adapters import FrameDataset, _Dataset
from databroom.validation.mapping import TIE, Pair, resolve_mapping

BATCH_ROWS = 131_072
#: Rows of the reference where a possible key is first tried; the ones that pass are checked on every row.
SAMPLE_ROWS = 10_000
#: Limits of a search of keys: groups of columns looked at, tried on the sample, and tried on the whole reference.
MAX_COMBINATIONS = 200_000
MAX_TRIED = 10_000
MAX_CHECKS = 200

_SIDES = ("reference", "working")
_ROW = "row"


# ---------------------------------------------------------------------------
# What is known of a key
# ---------------------------------------------------------------------------

@dataclass(frozen=True)
class KeyQuality(c._Contract):
    """A key in one dataset. ``null_rows`` have a missing value in it and are in no other count; ``distinct`` are the
    keys, ``repeated_keys`` those of several rows, and ``largest_group`` the rows of the one with most."""

    rows: int
    null_rows: int
    distinct: int
    repeated_keys: int
    repeated_rows: int
    largest_group: int

    def _check(self) -> None:
        for name in ("rows", "null_rows", "distinct", "repeated_keys", "repeated_rows", "largest_group"):
            c._whole(getattr(self, name), name)

    @property
    def unique(self) -> bool:
        """Whether it tells every row apart."""
        return self.rows > 0 and not self.null_rows and not self.repeated_keys


def _check_keys(instance: Any) -> None:
    keys = c._pairs(instance.keys, "keys", "invalid_key")
    if not keys:
        raise c.ValidationError("invalid_key", "A key needs at least one column", "keys")
    c._set(instance, "keys", keys)


@dataclass(frozen=True)
class KeyDiagnostics(c._Contract):
    """A key in both datasets, looked at on every row. ``common``, ``only_reference`` and ``only_working`` count keys;
    ``one_to_one`` are the common ones with a single row on each side."""

    keys: Tuple[Tuple[str, str], ...]
    reference: KeyQuality = c._read(c._one(KeyQuality))
    working: KeyQuality = c._read(c._one(KeyQuality))
    common: int = 0
    only_reference: int = 0
    only_working: int = 0
    one_to_one: int = 0
    diagnostics: Tuple[c.Diagnostic, ...] = c._read(c._list_of(c.Diagnostic), default=())

    def _check(self) -> None:
        _check_keys(self)
        for name in _SIDES:
            c._is(getattr(self, name), KeyQuality, name)
        for name in ("common", "only_reference", "only_working", "one_to_one"):
            c._whole(getattr(self, name), name)
        c._set(self, "diagnostics", c._all(self.diagnostics, c.Diagnostic, "diagnostics"))

    @property
    def valid(self) -> bool:
        """Whether it tells every row of both datasets apart."""
        return self.reference.unique and self.working.unique


@dataclass(frozen=True)
class KeyCandidate(c._Contract):
    """A key that may be the right one, for a person to confirm. ``score`` (0 to 1) orders candidates, it is not a
    probability. ``ambiguous``: another one with as many columns is as good."""

    keys: Tuple[Tuple[str, str], ...]
    score: float
    diagnostics: KeyDiagnostics = c._read(c._one(KeyDiagnostics))
    ambiguous: bool = False
    requires_confirmation: bool = True

    def _check(self) -> None:
        _check_keys(self)
        if not c._number(self.score) or not 0 <= self.score <= 1:
            raise c.ValidationError("invalid_spec", "'score' must be a number between 0 and 1", "score")
        c._is(self.diagnostics, KeyDiagnostics, "diagnostics")
        for name in ("ambiguous", "requires_confirmation"):
            c._flag(getattr(self, name), name)


class KeySuggestions(List[KeyCandidate]):
    """The keys that were found, best first. ``complete`` is false when a limit of the search was reached: there may be
    others, and an empty list does not mean that there is no key."""

    complete: bool = True


# ---------------------------------------------------------------------------
# Reading columns
# ---------------------------------------------------------------------------

class _Room:
    """The memory that is left for the columns of both datasets."""

    def __init__(self, context: c.ExecutionContext):
        self._context = context
        self.used = 0

    def take(self, frame: pl.DataFrame) -> None:
        self.hold(int(frame.estimated_size()), len(frame))

    def hold(self, size: int, rows: int) -> None:
        self._context.cancel_token.check()
        # what putting rows together was seen to take: several times the columns, and what is counted of each row
        self.used += 4 * size + 80 * rows
        limit = self._context.budget.memory_bytes
        if limit is not None and self.used > limit:
            raise c.ValidationError("resource_exhausted", "The columns that are needed do not fit in the memory of "
                                                          "the run")


def _batches(handle: c.DatasetHandle, ids: Sequence[str], side: str, context: c.ExecutionContext, layer: str,
             batch_rows: Optional[int] = None) -> Iterator[pa.RecordBatch]:
    """The columns by blocks, telling how many rows were read."""
    rows, known = 0, handle.row_count()
    total = None if known is None else int(known)
    for batch in handle.iter_batches(ids, batch_rows or BATCH_ROWS):
        context.cancel_token.check()
        yield batch
        rows += len(batch)
        if context.progress is not None:
            context.progress({"layer": layer, "side": side, "rows": rows, "total": total})
    context.cancel_token.check()


def _load(handle: c.DatasetHandle, ids: Sequence[str], side: str, context: c.ExecutionContext, room: _Room,
          layer: str = "matching") -> pl.DataFrame:
    """The columns, named ``0``, ``1``... in the order of ``ids``."""
    parts: List[pl.DataFrame] = []
    for batch in _batches(handle, ids, side, context, layer):
        parts.append(pl.DataFrame({str(at): semantics.values_of(batch.column(at)) for at in range(len(ids))}))
        room.take(parts[-1])
    if not parts:
        return pl.DataFrame({str(at): pl.Series([], dtype=pl.Null) for at in range(len(ids))})
    return pl.concat(parts)


# ---------------------------------------------------------------------------
# One form for the values of both sides
# ---------------------------------------------------------------------------

def _split_number(values: pl.Series) -> List[pl.Series]:
    """A number as three: a whole one of 64 bits, a whole one that only fits without a sign, or any other float. Equal
    numbers are equal in the three, whatever their type was."""
    x = pl.col("x")
    if values.dtype.is_float():
        values = values.cast(pl.Float64)
        whole = x.is_finite() & (x == x.floor())
        small = whole & (x >= -2.0 ** 63) & (x < 2.0 ** 63)
        large = whole & (x >= 2.0 ** 63) & (x < 2.0 ** 64)
        rest = pl.when(small | large).then(0.0).otherwise(x)
    else:
        small = pl.lit(True) if values.dtype != pl.UInt64 else x < 2 ** 63
        large = ~small
        rest = pl.lit(0.0)
    zero = pl.lit(0, dtype=pl.UInt64)
    parts = (pl.when(small).then(x.cast(pl.Int64, strict=False)).otherwise(pl.lit(0, dtype=pl.Int64)),
             pl.when(large).then(x.cast(pl.UInt64, strict=False)).otherwise(zero), rest)
    table = pl.DataFrame({"x": values}).select(
        pl.when(x.is_not_null()).then(part).alias(str(at)) for at, part in enumerate(parts))
    return table.get_columns()


def _align(left: pl.Series, right: pl.Series) -> List[Tuple[pl.Series, pl.Series]]:
    """Both columns as one or more pairs of columns of the same type: two values are the same when all of them are."""
    one, other = left.dtype, right.dtype
    if pl.Null in (one, other):
        kind: Any = other if one == pl.Null else one
        if kind == pl.Null:
            kind = pl.Int8
        return [(left.cast(kind), right.cast(kind))]
    if one == other:
        return [(left, right)]
    if one.is_decimal() or other.is_decimal():
        scale = max(getattr(kind, "scale", 0) or 0 for kind in (one, other))
        return [(left.cast(pl.Decimal(38, scale)), right.cast(pl.Decimal(38, scale)))]
    if one.is_float() and other.is_float():
        return [(left.cast(pl.Float64), right.cast(pl.Float64))]
    if one.is_numeric() and other.is_numeric():
        if not (one.is_float() or other.is_float() or pl.UInt64 in (one, other)):
            return [(left.cast(pl.Int64), right.cast(pl.Int64))]
        return list(zip(_split_number(left), _split_number(right)))
    return list(zip(semantics.split_time(left), semantics.split_time(right)))


def _check_pairs(pairs: Sequence[Pair], code: str) -> None:
    for one, other in pairs:
        what = f"The columns '{one.id}' and '{other.id}'"
        for column in (one, other):
            reason = column.metadata.get(semantics.NOT_EVALUABLE)
            if reason is not None:
                raise c.ValidationError("unsupported_capability", f"The column '{column.id}' cannot be read: {reason}")
        if not semantics.comparable(one, other):
            raise c.ValidationError(code, f"{what} cannot be compared: one is {semantics.value_type(one)[0]} and the "
                                          f"other {semantics.value_type(other)[0]}")
        kinds = {semantics.value_type(column)[0] for column in (one, other)}
        if "nested" in kinds:
            raise c.ValidationError("unsupported_capability", f"{what} hold lists or objects: rows cannot be put "
                                                              "together by them")
        if kinds == {"decimal", "float"}:
            raise c.ValidationError("unsupported_capability", f"{what} are a decimal and a float, that are almost "
                                                              "never exactly the same: rows cannot be put together by "
                                                              "them")


def _count_values(frame: pl.DataFrame, names: Sequence[str], side: int) -> pl.DataFrame:
    return frame.group_by(names).agg(pl.len().cast(pl.Int64).alias(f"n{side}"), pl.col(_ROW).min().alias(f"f{side}"))


def _side_by_side(sides: Sequence[pl.DataFrame], names: Sequence[str]) -> pl.DataFrame:
    both = sides[0].join(sides[1], on=names, how="full", coalesce=True, nulls_equal=True)
    return both.with_columns(pl.col("n0", "n1").fill_null(0))


def _lacks(values: pl.Series) -> pl.Series:
    """Which values are missing for a key: NaN is no value either."""
    lacking = values.is_null()
    return lacking | values.is_nan().fill_null(True) if values.dtype.is_float() else lacking


def _numeric_parts(content: Sequence[Pair], columns: Sequence[Tuple[int, str, Any]]) -> Dict[str, List[str]]:
    """The columns of numbers, by the id of the reference, with the names of their parts. ``columns`` has the place of
    the pair, the name and the type of each part."""
    found: Dict[str, List[str]] = {}
    for at, name, kind in columns:
        if kind.is_numeric():
            found.setdefault(content[at][0].id, []).append(name)
    return found


def _sums(frame: pl.DataFrame, keys: Sequence[str], numbers: Mapping[str, Sequence[str]], side: int) -> pl.DataFrame:
    """What the columns of numbers add up to in each group, as floats."""
    return frame.group_by(keys).agg(
        pl.sum_horizontal(pl.col(part).cast(pl.Float64) for part in parts).sum().alias(f"{_SIDES[side]}.{name}")
        for name, parts in numbers.items())


class _Table:
    """Some columns of both datasets, ready to be compared: ``frames`` have them in their common form and the number of
    each row; ``shown`` have the keys to be read, written alike on both sides."""

    def __init__(self, reference: c.DatasetHandle, working: c.DatasetHandle, keys: Sequence[Pair],
                 content: Sequence[Pair], context: c.ExecutionContext):
        self.key_ids = [one.id for one, _ in keys]
        pairs = [*keys, *content]
        room = _Room(context)
        found = [_load(handle, [pair[at].id for pair in pairs], side, context, room)
                 for at, (handle, side) in enumerate(zip((reference, working), _SIDES))]
        self.rows = [len(frame) for frame in found]
        columns: List[Dict[str, pl.Series]] = [{}, {}]
        shown: List[Dict[str, pl.Series]] = [{}, {}]
        self.keys: List[str] = []
        self.content: List[str] = []
        parts: List[Tuple[int, str, Any]] = []
        for at, pair in enumerate(pairs):
            sides = [frame.to_series(at) for frame in found]
            try:
                aligned = _align(sides[0], sides[1])
            except pl.exceptions.PolarsError as exc:
                raise c.ValidationError("unsupported_capability", f"The columns '{pair[0].id}' and '{pair[1].id}' have "
                                                                  f"no type in common: {exc}") from exc
            for part, values in enumerate(aligned):
                name = f"{at}.{part}"
                (self.keys if at < len(keys) else self.content).append(name)
                if at >= len(keys):
                    parts.append((at - len(keys), name, values[0].dtype))
                for side in (0, 1):
                    columns[side][name] = values[side]
            if at < len(keys):
                for side, readable in enumerate(_shown(aligned, [column.dtype for column in sides])):
                    shown[side][f"key.{pair[0].id}"] = readable
        self.numbers = _numeric_parts(content, parts)
        self.frames, self.nulls, self.shown = [], [], []
        for side in (0, 1):
            number = pl.int_range(self.rows[side], dtype=pl.Int64, eager=True).alias(_ROW)
            frame = pl.DataFrame({**columns[side], _ROW: number})
            lacking = pl.Series([False], dtype=pl.Boolean).new_from_index(0, self.rows[side])
            for at in range(len(keys)):
                lacking = lacking | _lacks(found[side].to_series(at))
            self.nulls.append(frame.filter(lacking).select(_ROW))
            self.frames.append(frame.filter(~lacking) if len(self.nulls[side]) else frame)
            self.shown.append(pl.DataFrame({_ROW: number, **shown[side]}))

    def counted(self, names: Sequence[str]) -> pl.DataFrame:
        """Each different value of ``names`` once, with its rows on each side (``n0``, ``n1``) and the first of them."""
        return _side_by_side([_count_values(frame, names, at) for at, frame in enumerate(self.frames)], names)

    def rows_of(self, side: int, values: pl.DataFrame, names: Sequence[str]) -> pl.DataFrame:
        """The rows of a side that have one of the ``values``."""
        if not len(values):
            return self.frames[side].clear().select(_ROW)
        return self.frames[side].join(values.select(names), on=names, how="semi", nulls_equal=True).select(_ROW)

    def show(self, side: int, rows: pl.DataFrame) -> pl.DataFrame:
        """Rows with their keys, in the order of their dataset."""
        rows = rows.sort(_ROW)
        return self.shown[side][rows[_ROW]] if len(rows) else self.shown[side].clear()


def _shown(aligned: Sequence[Tuple[pl.Series, pl.Series]], kinds: Sequence[Any]) -> List[pl.Series]:
    """A key to be read: the same text or value for equal keys, and only for them."""
    if len(aligned) == 1:
        return list(aligned[0])
    writer = _number_text if len(aligned) == 3 else semantics.time_text
    return [writer([part[side] for part in aligned], pl.Duration in [kind.base_type() for kind in kinds])
            for side in (0, 1)]


def _number_text(parts: List[pl.Series], _: bool) -> pl.Series:
    small, large, rest = pl.col("0"), pl.col("1"), pl.col("2")
    return pl.DataFrame({str(at): part for at, part in enumerate(parts)}).select(
        pl.when(rest != 0).then(rest.cast(pl.String)).when(large != 0).then(large.cast(pl.String))
        .otherwise(small.cast(pl.String))).to_series()


# ---------------------------------------------------------------------------
# Keys
# ---------------------------------------------------------------------------

def _key_pairs(reference: c.DatasetHandle, working: c.DatasetHandle, keys: Any) -> List[Pair]:
    ids = c._pairs(keys, "keys", "invalid_key")
    if not ids:
        raise c.ValidationError("invalid_key", "A key needs at least one column")
    sides = [{column.id: column for column in handle.schema()} for handle in (reference, working)]
    for pair in ids:
        for name, columns, side in zip(pair, sides, ("reference", "working data")):
            if name not in columns:
                raise c.ValidationError("invalid_key", f"The {side} has no column '{name}'")
    pairs = [(sides[0][one], sides[1][other]) for one, other in ids]
    _check_pairs(pairs, "invalid_key")
    return pairs


def _quality(rows: int, nulls: int, counts: pl.Series) -> KeyQuality:
    counts = counts.filter(counts > 0)
    repeated = counts.filter(counts > 1)
    largest: Any = counts.max() if len(counts) else 0
    return KeyQuality(rows, nulls, len(counts), len(repeated), int(repeated.sum()), int(largest))


def _told(severity: str, code: str, message: str, reference: int, working: int) -> List[c.Diagnostic]:
    if not reference and not working:
        return []
    return [c.Diagnostic(code, message, severity, {"reference": reference, "working": working})]


@dataclass
class _KeyCounts:
    """What is known of the keys of both sides, from the counts of each one. It adds up by parts."""

    sides: List[KeyQuality]
    common: int = 0
    single: int = 0
    uneven: int = 0
    total: int = 0

    def add(self, counts: pl.DataFrame) -> None:
        left, right = pl.col("n0"), pl.col("n1")
        for at, known in enumerate(self.sides):
            new = _quality(0, 0, counts[f"n{at}"])
            self.sides[at] = KeyQuality(known.rows, known.null_rows, known.distinct + new.distinct,
                                        known.repeated_keys + new.repeated_keys,
                                        known.repeated_rows + new.repeated_rows,
                                        max(known.largest_group, new.largest_group))
        common, single, uneven = counts.select(((left > 0) & (right > 0)).sum().alias("common"),
                                               ((left == 1) & (right == 1)).sum().alias("single"),
                                               (left != right).sum().alias("uneven")).row(0)
        self.common, self.single, self.uneven = self.common + common, self.single + single, self.uneven + uneven
        self.total += len(counts)


def _key_counts(table: _Table, counts: pl.DataFrame) -> _KeyCounts:
    found = _KeyCounts([_quality(table.rows[at], len(table.nulls[at]), counts[f"n{at}"].clear()) for at in (0, 1)])
    found.add(counts)
    return found


def _diagnose(keys: Sequence[Pair], counts: _KeyCounts, repeated: str = "warning") -> KeyDiagnostics:
    left, right = counts.sides
    diagnostics = [
        *_told("warning", "null_keys", "Rows with a missing value in the key: they match nothing", left.null_rows,
               right.null_rows),
        *_told(repeated, "repeated_keys", "Keys that several rows have: choose another key, or compare by groups"
               if repeated == "warning" else "Keys that several rows have", left.repeated_keys, right.repeated_keys)]
    if left.distinct and right.distinct and not counts.common:
        diagnostics.append(c.Diagnostic("no_common_keys", "No key of the reference is in the working data", "warning"))
    return KeyDiagnostics(tuple((one.id, other.id) for one, other in keys), left, right, counts.common,
                          left.distinct - counts.common, right.distinct - counts.common, counts.single,
                          tuple(diagnostics))


def analyze_key(reference: c.DatasetHandle, working: c.DatasetHandle, keys: Any, *,
                context: Optional[c.ExecutionContext] = None) -> KeyDiagnostics:
    """Whether ``keys`` (``(reference, working)`` columns) tell the rows of both datasets apart, and how many keys
    they share. It reads every row."""
    pairs = _key_pairs(reference, working, keys)
    context = context or c.ExecutionContext()

    def whole() -> _KeyCounts:
        table = _Table(reference, working, pairs, (), context)
        return _key_counts(table, table.counted(table.keys))

    def by_parts(parts: int) -> _KeyCounts:
        from databroom.validation import partitioning
        return partitioning.count_keys(reference, working, pairs, context, parts)
    return _diagnose(pairs, _in_memory_or(whole, by_parts, reference, working, pairs, context))


def _in_memory_or(whole: Callable[[], Any], by_parts: Callable[[int], Any], reference: c.DatasetHandle,
                  working: c.DatasetHandle, pairs: Sequence[Pair], context: c.ExecutionContext,
                  partitions: Optional[int] = None) -> Any:
    """Do the work in memory, or by parts on the disk when it does not fit there or somebody asks for them. Both give
    the same."""
    if partitions is None:
        if context.artifact_store is None:
            return whole()
        from databroom.validation import partitioning
        partitions = partitioning.parts_needed(reference, working, pairs, context)
        if partitions == 1:
            try:
                return whole()
            except c.ValidationError as exc:
                if not c.out_of_memory(exc):
                    raise
                partitions = 8  # some rows are much larger than the first ones
    return whole() if partitions == 1 else by_parts(partitions)


def _can_be_key(values: pl.Series) -> bool:
    """Whether a column has no missing values, nor numbers that are not whole: those are measures."""
    if values.null_count():
        return False
    if values.dtype.is_float():
        return bool((values.is_finite() & (values == values.floor())).all())
    if values.dtype.is_decimal():
        return bool((values == values.cast(pl.Decimal(38, 0), strict=False)).fill_null(False).all())
    return True


def _sample(handle: c.DatasetHandle, column: c.ColumnSpec) -> Optional[pl.Series]:
    """The first values of a column, or ``None`` when it cannot be in a key."""
    if semantics.NOT_EVALUABLE in column.metadata or semantics.value_type(column)[0] in ("nested", "null"):
        return None
    parts: List[pl.Series] = []
    rows = 0
    try:
        for batch in handle.iter_batches([column.id], SAMPLE_ROWS):  # a block can have fewer rows than asked for
            parts.append(semantics.values_of(batch.column(0)))
            rows += len(parts[-1])
            if rows >= SAMPLE_ROWS:
                break
    except c.ValidationError as exc:
        if exc.code != "unsupported_capability":
            raise
    values = pl.concat(parts).head(SAMPLE_ROWS) if parts else None
    return values if values is not None and _can_be_key(values) else None


class _Search:
    """The keys of a reference. What is refused on the sample is no key of the whole; what passes is tried on it."""

    def __init__(self, reference: c.DatasetHandle, samples: Mapping[str, pl.Series], context: c.ExecutionContext):
        self._reference, self._context = reference, context
        self._places = {name: place for place, name in enumerate(samples)}
        self._sample = pl.DataFrame(samples)
        self._different = {name: values.n_unique() for name, values in samples.items()}
        self._names = sorted(samples, key=lambda name: -self._different[name])  # the most likely ones, first
        self._whole: Dict[str, Tuple[bool, bool]] = {}  # whether it can be in a key, and whether it is one
        self._looked = self._tried = self._checked = 0
        self.settled: List[Set[str]] = []  # adding columns to these ones is no use
        self.complete = True

    def keys(self, width: int) -> Iterator[Tuple[str, ...]]:
        rows = len(self._sample)
        if math.prod(self._different[name] for name in self._names[:width]) < rows:
            return
        for names in itertools.combinations(self._names, width):
            self._context.cancel_token.check()
            if self._looked >= MAX_COMBINATIONS or self._tried >= MAX_TRIED or self._checked >= MAX_CHECKS:
                self.complete = False
                return
            self._looked += 1
            if math.prod(self._different[name] for name in names) < rows \
                    or any(known <= set(names) for known in self.settled) \
                    or not all(self._whole.get(name, (True, False))[0] for name in names):
                continue
            self._tried += 1
            if self._sample.select(names).n_unique() == rows and self._is_key(names):
                yield tuple(sorted(names, key=self._places.__getitem__))

    def _is_key(self, names: Tuple[str, ...]) -> bool:
        for name in names:
            if name not in self._whole:
                self._whole[name] = self._try((name,))
        if not all(self._whole[name][0] for name in names):
            return False
        return self._whole[names[0]][1] if len(names) == 1 else self._try(names)[1]

    def _try(self, names: Tuple[str, ...]) -> Tuple[bool, bool]:
        self._checked += 1
        try:
            table = _load(self._reference, names, "reference", self._context, _Room(self._context))
        except c.ValidationError as exc:
            if exc.code != "unsupported_capability":  # a value further down that cannot be read
                raise
            return False, False
        if len(names) == 1 and not _can_be_key(table.to_series(0)):
            return False, False
        return True, table.n_unique() == len(table)


def suggest_keys(reference: c.DatasetHandle, working: c.DatasetHandle, mapping: Optional[c.ColumnMap], *,
                 max_candidates: int = 20, max_width: int = 2, context: Optional[c.ExecutionContext] = None
                 ) -> KeySuggestions:
    """Keys that tell every row of the reference apart, best first, for a person to confirm: none is ever used without
    being asked for. One that is repeated or missing in the working data goes after the valid ones, and its
    ``diagnostics`` tell it.

    Groups of up to ``max_width`` columns are tried on the first rows, and those that pass on every row, until there
    are ``max_candidates``. The result says in ``complete`` whether the search came to its end. Columns with missing
    values, or with numbers that are not whole, are left out.
    """
    c._whole(max_candidates, "max_candidates", 1)
    c._whole(max_width, "max_width", 1)
    context = context or c.ExecutionContext()
    pairs: Dict[str, Pair] = {}
    samples: Dict[str, pl.Series] = {}
    for one, other in resolve_mapping(reference, working, mapping):
        context.cancel_token.check()
        try:
            _check_pairs([(one, other)], "invalid_key")
        except c.ValidationError:
            continue
        values = _sample(reference, one)
        if values is not None:
            pairs[one.id], samples[one.id] = (one, other), values
    result = KeySuggestions()
    if not samples:
        return result
    search = _Search(reference, samples, context)
    found: List[KeyCandidate] = []
    full = False
    for names in itertools.chain.from_iterable(search.keys(width) for width in range(1, max_width + 1)):
        if len(found) == max_candidates:
            full = True
            break
        keys = tuple((pairs[name][0].id, pairs[name][1].id) for name in names)
        try:
            quality = analyze_key(reference, working, keys, context=context)
        except c.ValidationError as exc:
            if exc.code != "unsupported_capability":
                raise
            continue
        if quality.valid or not quality.common:
            search.settled.append(set(names))
        if quality.common:
            share = quality.common / max(quality.reference.distinct, quality.working.distinct)
            found.append(KeyCandidate(keys, round(share if quality.valid else share / 2, 4), quality))
    found.sort(key=lambda item: (not item.diagnostics.valid, -item.score, len(item.keys)))
    for item in found:
        rivals = sum(len(item.keys) == len(other.keys) and item.diagnostics.valid == other.diagnostics.valid
                     and abs(item.score - other.score) <= TIE for other in found)
        result.append(replace(item, ambiguous=rivals > 1))
    result.complete = search.complete and not full
    return result


# ---------------------------------------------------------------------------
# Rows
# ---------------------------------------------------------------------------

class _Numbers(_Dataset):
    """Consecutive rows of one dataset or of both, written down only when they are read."""

    engine = "polars"
    capabilities: FrozenSet[str] = frozenset({"streaming"})

    def __init__(self, names: Sequence[str], start: int, stop: int):
        self._start, self._stop = start, max(start, stop)
        self._columns = FrameDataset(pl.DataFrame({name: pl.Series([], dtype=pl.Int64) for name in names})).schema()

    def row_count(self) -> Optional[int]:
        return self._stop - self._start

    def identity(self) -> Optional[str]:
        return None

    def iter_batches(self, columns: Optional[Sequence[str]], batch_rows: int) -> Iterator[pa.RecordBatch]:
        return self._read([self._columns[at].id for at in self._positions(columns, batch_rows)], batch_rows)

    def _read(self, names: List[str], batch_rows: int) -> Iterator[pa.RecordBatch]:
        for start in range(self._start, self._stop, batch_rows):
            numbers = pl.int_range(start, min(start + batch_rows, self._stop), dtype=pl.Int64, eager=True).to_arrow()
            yield pa.RecordBatch.from_arrays([numbers] * len(names), names=names)


def _count(handle: c.DatasetHandle, context: c.ExecutionContext) -> int:
    known = handle.row_count()
    if known is not None:
        return int(known)
    readable = next((column.id for column in handle.schema() if semantics.NOT_EVALUABLE not in column.metadata), None)
    if readable is None:
        raise c.ValidationError("unsupported_capability", "The rows cannot be counted: no column can be read")
    rows = 0
    for batch in handle.iter_batches([readable], BATCH_ROWS):
        context.cancel_token.check()
        rows += batch.num_rows
    return rows


@dataclass
class _Found:
    """What a strategy found. ``ambiguous`` rows are of each side."""

    rows: List[int]
    matched: int = 0
    missing: int = 0
    extra: int = 0
    ambiguous: Tuple[int, int] = (0, 0)
    groups: Optional[int] = None
    metrics: List[Tuple[str, Any, Optional[str], Optional[int]]] = field(default_factory=list)
    diagnostics: List[c.Diagnostic] = field(default_factory=list)
    handles: Dict[str, c.DatasetHandle] = field(default_factory=dict)
    keys: Optional[_KeyCounts] = None
    artifacts: List[c.ArtifactRef] = field(default_factory=list)


def _by_position(reference: c.DatasetHandle, working: c.DatasetHandle, context: c.ExecutionContext) -> _Found:
    left, right = _count(reference, context), _count(working, context)
    both = min(left, right)
    return _Found([left, right], both, left - both, right - both, handles={
        "pairs": _Numbers(("reference_row", "working_row"), 0, both),
        "missing": _Numbers(("reference_row",), both, left), "extra": _Numbers(("working_row",), both, right)})


def _alone(table: _Table, found: _Found, missing: pl.DataFrame, extra: pl.DataFrame) -> None:
    found.missing, found.extra = len(missing), len(extra)
    found.handles["missing"] = FrameDataset(table.show(0, missing).rename({_ROW: "reference_row"}))
    found.handles["extra"] = FrameDataset(table.show(1, extra).rename({_ROW: "working_row"}))


def _uncertain(table: _Table, found: _Found, repeated: Sequence[pl.DataFrame]) -> None:
    """The rows whose pair nobody can tell, with the reason."""
    parts = []
    for side, name in enumerate(_SIDES):
        rows = pl.concat([part.with_columns(reason=pl.lit(reason)) for part, reason in (
            (repeated[side], "repeated_key"), (table.nulls[side], "missing_key"))]).sort(_ROW)
        reasons = rows["reason"]
        shown = table.show(side, rows.select(_ROW))
        parts.append(shown.select(pl.lit(name).alias("side"), pl.col(_ROW), reasons, pl.exclude(_ROW)))
    found.ambiguous = len(parts[0]), len(parts[1])
    found.handles["ambiguous"] = FrameDataset(pl.concat(parts))


def _put_pairs(found: _Found, pairs: pl.DataFrame) -> None:
    found.matched = len(pairs)
    pairs = pairs.sort("reference_row")
    found.handles["pairs"] = FrameDataset(pairs)
    ordered = pairs["working_row"].is_sorted() if len(pairs) else None  # told apart: a key does not look at it
    found.metrics.append(("order_equal", ordered, None, len(pairs)))


def _by_key(table: _Table, counts: pl.DataFrame, found: _Found) -> None:
    left, right = pl.col("n0"), pl.col("n1")
    single = (left == 1) & (right == 1)
    _put_pairs(found, counts.filter(single).select(reference_row="f0", working_row="f1"))
    _alone(table, found, table.rows_of(0, counts.filter(right == 0), table.keys),
           table.rows_of(1, counts.filter(left == 0), table.keys))
    several = counts.filter((left > 0) & (right > 0) & ~single)
    _uncertain(table, found, [table.rows_of(side, several, table.keys) for side in (0, 1)])


def _by_occurrence(table: _Table, counts: pl.DataFrame, found: _Found) -> None:
    names = [*table.keys, "turn"]
    sides = [frame.with_columns(turn=pl.int_range(pl.len(), dtype=pl.Int64).over(table.keys)) for frame in table.frames]
    both = sides[0].join(sides[1], on=names, how="inner")
    _put_pairs(found, both.select(reference_row=pl.col(_ROW), working_row=pl.col(f"{_ROW}_right")))
    _alone(table, found, *(sides[side].join(sides[1 - side], on=names, how="anti").select(_ROW) for side in (0, 1)))
    _uncertain(table, found, [table.nulls[0].clear()] * 2)
    found.groups = len(counts)


def _surplus(table: _Table, side: int, values: pl.DataFrame, names: Sequence[str]) -> pl.DataFrame:
    """The last of the equal rows that a side has more of. They are all the same: which ones does not matter."""
    more = values.filter(pl.col(f"n{side}") > pl.col(f"n{1 - side}"))
    if not len(more):
        return table.frames[side].clear().select(_ROW)
    rows = table.frames[side].join(more.select(*names, f"n{1 - side}"), on=names, how="inner", nulls_equal=True)
    turn = pl.int_range(pl.len(), dtype=pl.Int64).over(names, order_by=_ROW)
    return rows.filter(turn >= pl.col(f"n{1 - side}")).select(_ROW)


def _by_content(table: _Table, counts: Optional[pl.DataFrame], found: _Found) -> None:
    names = [*table.keys, *table.content]
    values = table.counted(names)
    same = pl.min_horizontal("n0", "n1")
    found.matched = int(values.select(same.sum()).item() or 0)
    _alone(table, found, *(_surplus(table, side, values, names) for side in (0, 1)))
    if counts is None:
        return
    _uncertain(table, found, [table.nulls[0].clear()] * 2)
    found.groups = len(counts)
    groups = counts.join(values.group_by(table.keys).agg(same.sum().alias("matched")), on=table.keys, how="left")
    if table.numbers:
        for side in (0, 1):
            groups = groups.join(_sums(table.frames[side], table.keys, table.numbers, side), on=table.keys, how="left")
    for side in (0, 1):
        shown_keys = table.shown[side].rename({name: f"{side}.{name}" for name in table.shown[side].columns})
        groups = groups.join(shown_keys, how="left", left_on=f"f{side}", right_on=f"{side}.{_ROW}")
    shown = [pl.coalesce(f"0.key.{name}", f"1.key.{name}").alias(f"key.{name}") for name in table.key_ids]
    groups = groups.sort("f0", "f1", nulls_last=True).with_columns(shown)
    groups = groups.with_columns(one_zero(groups, [f"key.{name}" for name in table.key_ids]))
    _put_groups(found, groups, table.key_ids, table.numbers)


def one_zero(groups: pl.DataFrame, names: Sequence[str]) -> List[pl.Expr]:
    """The keys of groups without ``-0.0``: a group can have both zeros, and it has one name."""
    return [pl.when(pl.col(name) == 0).then(pl.lit(0.0, dtype=groups.schema[name])).otherwise(pl.col(name)).alias(name)
            for name in names if groups.schema[name].is_float()]  # polars leaves out adding 0.0


def _group_columns(key_ids: Sequence[str]) -> List[pl.Expr]:
    matched = pl.col("matched")
    return [*(pl.col(f"key.{name}") for name in key_ids), pl.col("n0").alias("reference_rows"),
            pl.col("n1").alias("working_rows"), matched, (pl.col("n0") - matched).alias("missing"),
            (pl.col("n1") - matched).alias("extra")]


def _sum_columns(key_ids: Sequence[str], numbers: Mapping[str, Any]) -> List[str]:
    return [*(f"key.{name}" for name in key_ids), *(f"{side}.{name}" for name in numbers for side in _SIDES)]


def _put_groups(found: _Found, groups: pl.DataFrame, key_ids: Sequence[str], numbers: Mapping[str, Any]) -> None:
    found.handles["groups"] = FrameDataset(groups.select(_group_columns(key_ids)))
    if numbers:
        found.handles["group_sums"] = FrameDataset(groups.select(_sum_columns(key_ids, numbers)))


def _content_pairs(reference: c.DatasetHandle, working: c.DatasetHandle, keys: Sequence[Pair], pairs: Sequence[Pair],
                   found: List[c.Diagnostic]) -> List[Pair]:
    """The columns that say whether two rows are the same: all that go together and are not in the key."""
    known = [{pair[side].id for pair in keys} for side in (0, 1)]
    content = [pair for pair in pairs if not any(pair[side].id in known[side] for side in (0, 1))]
    _check_pairs(content, "invalid_mapping")
    left = [[column.id for column in handle.schema()
             if column.id not in known[side] | {pair[side].id for pair in content}]
            for side, handle in enumerate((reference, working))]
    if any(left):
        found.append(c.Diagnostic("columns_not_compared", "Columns that do not go together: two rows can be the same "
                                  "and differ in them", "warning", {"reference": left[0][:100],
                                                                    "working": left[1][:100],
                                                                    "count": len(left[0]) + len(left[1])}))
    if not content:
        if not keys:
            raise c.ValidationError("invalid_mapping", "No column of the reference goes with one of the working data: "
                                                       "whole rows cannot be compared")
        found.append(c.Diagnostic("no_content", "Only the key goes together: groups are compared by how many rows they "
                                  "have", "warning"))
    return content


def match_records(reference: c.DatasetHandle, working: c.DatasetHandle, config: c.MatchingConfig,
                  mapping: Optional[c.ColumnMap], *, context: Optional[c.ExecutionContext] = None,
                  partitions: Optional[int] = None) -> c.MatchingResult:
    """Put the rows of both datasets together as ``config`` says. Rows are numbered from 0, in the order of each one.

    - ``key``: rows with the same key, when it is of one row on each side. A repeated key that is on both sides, and one
      with a missing value, are ``ambiguous``, and the coverage is then ``partial``.
    - ``multiset``: whole rows, by the exact value of the columns that go together, as many times as they are.
    - ``group``: the same inside each key, with what each group has.
    - ``occurrence`` and ``positional``: by order, only when asked for.
    - ``none``: nothing is put together.

    ``matched + missing`` and the ambiguous rows are all the rows of the reference, and ``matched + extra`` with theirs
    those of the working data. ``handles`` has the rows: ``pairs`` (not for ``multiset`` and ``group``, that only
    count), ``missing``, ``extra``, ``ambiguous``, ``groups`` and ``group_sums`` (what the numbers of each group add up
    to, rounded as floats are: to look at, not to decide); all but ``pairs`` hold values of the keys.

    With an ``artifact_store`` in the ``context`` they are written to it, and told in ``artifacts``. What does not fit
    in the memory of the run is then cut in parts by the key; ``partitions`` asks for so many of them, whatever the
    size. The result is the same.
    """
    if partitions is not None:
        c._whole(partitions, "partitions", 1)
        if partitions > 1 and (context is None or context.artifact_store is None):
            raise c.ValidationError("invalid_spec", "Working by parts needs an 'artifact_store'", "partitions")
    context = context or c.ExecutionContext()
    if config.strategy == "none":
        return c.MatchingResult("none", "not_evaluated", 0, 0, 0, diagnostics=(
            c.Diagnostic("no_matching", "The rows were not put together: nobody said how"),))
    pairs = resolve_mapping(reference, working, mapping)
    ordered = config.strategy in ("positional", "occurrence")
    diagnostics: List[c.Diagnostic] = []
    content: List[Pair] = []
    if config.strategy == "positional":
        found = _by_position(reference, working, context)
    else:
        keys = _key_pairs(reference, working, config.keys) if config.keys else []
        if mapping is not None:
            _check_mapping(config, mapping)
        if config.strategy in ("multiset", "group"):
            content = _content_pairs(reference, working, keys, pairs, diagnostics)

        def by_parts(parts: int) -> _Found:
            from databroom.validation import partitioning
            return partitioning.match_by_parts(reference, working, config.strategy, keys, content, context, parts)
        found = _in_memory_or(lambda: _match_whole(reference, working, config.strategy, keys, content, context),
                              by_parts, reference, working, [*keys, *content], context, partitions)
        if found.keys is not None:
            repeated = "warning" if config.strategy == "key" else "info"
            _tell_keys(found, _diagnose(keys, found.keys, repeated), found.keys)
    _keep_rows(found, context)
    diagnostics += found.diagnostics
    if ordered:
        diagnostics.append(c.Diagnostic("order_dependent", "Rows were put together by their order: another order "
                                        "gives other pairs", "warning"))
    ambiguous = sum(found.ambiguous)
    return c.MatchingResult(config.strategy, "partial" if ambiguous else "full", found.matched, found.missing,
                            found.extra, ambiguous, found.groups, ordered, tuple(_metrics(found)), tuple(diagnostics),
                            found.handles, config.keys, tuple((one.id, other.id) for one, other in content),
                            tuple(found.artifacts))


def _match_whole(reference: c.DatasetHandle, working: c.DatasetHandle, strategy: str, keys: Sequence[Pair],
                 content: Sequence[Pair], context: c.ExecutionContext) -> _Found:
    """Everything in memory at once."""
    table = _Table(reference, working, keys, content, context)
    found = _Found(table.rows)
    counts = table.counted(table.keys) if keys else None
    context.cancel_token.check()
    if counts is not None:
        found.keys = _key_counts(table, counts)
    if counts is None or strategy == "group":
        _by_content(table, counts, found)
    else:
        (_by_key if strategy == "key" else _by_occurrence)(table, counts, found)
    context.cancel_token.check()
    return found


def _keep_rows(found: _Found, context: c.ExecutionContext) -> None:
    """Write the rows to the store of the run, those that are not there yet. What does not fit on the disk stays in
    memory and is told: the counts are the same."""
    store = context.artifact_store
    if store is None:
        return
    done = {ref.kind for ref in found.artifacts}
    for name, handle in found.handles.items():
        kind = f"matching.{name}"
        rows = handle.row_count()
        if kind in done or not rows or (name == "pairs" and isinstance(handle, _Numbers)):  # the nth with the nth
            continue
        try:
            with store.writer(kind, run_id=context.run_id, cancel=context.cancel_token,
                              disk_bytes=context.budget.disk_bytes) as writer:
                for batch in handle.iter_batches(None, BATCH_ROWS):
                    writer.write(batch)
                ref = writer.finish()
            found.handles[name] = store.dataset(ref)
        except c.DiskFull as exc:
            ref = store.omitted(kind, rows)
            found.diagnostics.append(details_omitted(kind, rows, exc))
        found.artifacts.append(ref)


def details_omitted(kind: str, rows: int, why: c.ValidationError) -> c.Diagnostic:
    """The counts are right and nobody can see the rows."""
    return c.Diagnostic("details_omitted", "The rows were counted and could not be written", "warning", {
        "kind": kind, "rows": rows, "reason": why.message})


def _check_mapping(config: c.MatchingConfig, mapping: c.ColumnMap) -> None:
    for key in config.keys:
        for pair in mapping.pairs:
            if pair != key and (pair[0] == key[0] or pair[1] == key[1]):
                raise c.ValidationError("invalid_key", f"The key {key[0]} = {key[1]} contradicts the mapping "
                                                       f"{pair[0]} = {pair[1]}")


def _tell_keys(found: _Found, quality: KeyDiagnostics, counts: _KeyCounts) -> None:
    for name, side in zip(_SIDES, (quality.reference, quality.working)):
        found.metrics += [(f"keys.{name}", side.distinct, "keys", None),
                          (f"repeated_keys.{name}", side.repeated_keys, "keys", side.distinct),
                          (f"null_keys.{name}", side.null_rows, "rows", side.rows)]
    found.metrics.append(("unbalanced_keys", counts.uneven, "keys", counts.total))
    found.diagnostics += quality.diagnostics


def _metrics(found: _Found) -> Iterator[c.Metric]:
    scope = c.Scope("layer", layer="matching")
    left, right = found.rows
    for name, value, unit, of in (
            ("rows.reference", left, "rows", None), ("rows.working", right, "rows", None),
            ("matched", found.matched, "rows", left), ("missing", found.missing, "rows", left),
            ("extra", found.extra, "rows", right), ("ambiguous.reference", found.ambiguous[0], "rows", left),
            ("ambiguous.working", found.ambiguous[1], "rows", right), *found.metrics):
        yield c.Metric(f"matching.{name}", value, unit=unit, denominator=of, scope=scope)
    for side, rows in zip(_SIDES, (left, right)):  # None without rows: it is not zero
        yield c.Metric(f"matching.rate.{side}", found.matched / rows if rows else None, denominator=rows, scope=scope)


def matching_layer(result: c.MatchingResult) -> c.LayerResult:
    """The ``matching`` layer of a run. It is ``exact`` when every row of each dataset has its own in the other, and
    ``rejected`` when some row has none for certain, even if which one it is cannot be told."""
    if result.strategy == "none":
        return c.LayerResult("matching", "completed", "not_evaluated", excluded=True, diagnostics=result.diagnostics)
    values = {metric.id: metric.value for metric in result.metrics}
    uneven = values.get("matching.unbalanced_keys", 0) \
        or values.get("matching.null_keys.reference") != values.get("matching.null_keys.working")
    if result.missing or result.extra or uneven:
        equivalence = "rejected"
    else:
        equivalence = "exact" if result.coverage == "full" else "undetermined"
    return c.LayerResult("matching", "completed", result.coverage, result.metrics, result.diagnostics,
                         result.artifacts, equivalence=equivalence)
