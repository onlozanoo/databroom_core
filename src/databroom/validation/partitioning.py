"""Comparing what does not fit in memory: both datasets are cut in parts on the disk, always in the same way, and each
part is compared with the one it can match.

To put rows together they are cut by a digest of the key. The digest only says in which part a row is: inside it the
values are compared as they are, so two keys with the same digest are never taken for the same. Counting takes the
memory of the different keys and not that of the rows, so one key with most of the rows is no trouble; what still does
not fit is cut again, and refused (``resource_exhausted``) when it cannot be.

To compare the values of rows that are already together, both columns are cut by the place of each pair.

What is known of each row is kept in arrays on the disk, so the details come out in the order of the datasets, the
same as when all is done in memory.
"""

from contextlib import ExitStack
from dataclasses import dataclass
from typing import Any, Callable, Dict, Iterator, List, Optional, Sequence, Tuple

import numpy as np
import polars as pl
import pyarrow as pa

from databroom.validation import contracts as c
from databroom.validation import matching as m
from databroom.validation import semantics
from databroom.validation.adapters import FrameDataset
from databroom.validation.mapping import Pair

#: Files that are open at once for each side. More parts are made by cutting these again.
MAX_PARTS = 64
MAX_CUTS = 4
CUT_AGAIN = 8
SAMPLE_ROWS = 1000
_ROW = m._ROW
_PLACE = "place"
_ALONE, _REPEATED, _NO_KEY = 1, 2, 3  # what is known of a row; 0 is that it has its pair


def _no_room(message: str) -> c.ValidationError:
    return c.ValidationError("resource_exhausted", message)


def _rows_at_once(context: c.ExecutionContext, columns: int) -> int:
    """How many rows to read at a time: a small part of what the run may use."""
    limit = context.budget.memory_bytes
    if limit is None:
        return m.BATCH_ROWS
    return min(max(limit // (128 * max(columns, 1)), 64), m.BATCH_ROWS)


def _row_size(handle: c.DatasetHandle, ids: Sequence[str]) -> float:
    """About how much of the memory of a run each row takes, by the first ones."""
    batch = next(iter(handle.iter_batches(ids, SAMPLE_ROWS)), None)
    return 4 * batch.nbytes / len(batch) + 80 if batch is not None and len(batch) else 0.0


def parts_for(size: float, context: c.ExecutionContext) -> int:
    limit = context.budget.memory_bytes
    if limit is None or size <= limit:
        return 1
    # what is counted of both sides is held at once, and cutting a part again takes longer than making more of them
    return int(min(max(np.ceil(4 * size / limit), 2), MAX_PARTS))


def parts_needed(reference: c.DatasetHandle, working: c.DatasetHandle, pairs: Sequence[Pair],
                 context: c.ExecutionContext) -> int:
    """In how many parts to cut the columns so that each one fits in the memory of the run. 1 is to hold them whole."""
    if context.budget.memory_bytes is None:
        return 1
    return parts_for(memory_needed(reference, working, pairs, context), context)


def memory_needed(reference: c.DatasetHandle, working: c.DatasetHandle, pairs: Sequence[Pair],
                  context: c.ExecutionContext) -> float:
    """About how much memory holding the columns whole takes, by the first rows of each side."""
    return sum(_row_size(handle, [pair[at].id for pair in pairs]) * m._count(handle, context)
               for at, handle in enumerate((reference, working)))


# ---------------------------------------------------------------------------
# Cutting by the key
# ---------------------------------------------------------------------------

class Part:
    """Some rows of one dataset, on the disk, with the columns in the form that both sides share and the number of each
    row. They are read by blocks, in the order of the dataset."""

    def __init__(self, stream: Any, empty: pl.DataFrame):
        self._stream, self._empty = stream, empty

    @property
    def rows(self) -> int:
        return int(self._stream.rows)

    def frames(self, at_least: int = 1) -> Iterator[pl.DataFrame]:
        """Blocks of ``at_least`` so many rows, but the last one."""
        held: List[pl.DataFrame] = []
        for batch in self._stream:
            held.append(pl.DataFrame(pl.from_arrow(batch)))
            if sum(map(len, held)) >= at_least:
                yield pl.concat(held)
                held = []
        if held:
            yield pl.concat(held)

    def whole(self, room: m._Room) -> pl.DataFrame:
        parts = [self._empty]
        for frame in self.frames():
            room.take(frame)
            parts.append(frame)
        return pl.concat(parts)

    def delete(self) -> None:
        self._stream.delete()


@dataclass(frozen=True)
class PartitionPair:
    """The rows of both datasets whose key is in the same part: any row that goes with one of these is here too.
    ``keys`` and ``content`` are the names of the columns in the parts."""

    number: int
    reference: Part
    working: Part
    keys: Tuple[str, ...]
    content: Tuple[str, ...] = ()

    @property
    def sides(self) -> Tuple[Part, Part]:
        return self.reference, self.working


def _digest(frame: pl.DataFrame, names: Sequence[str], seed: int) -> np.ndarray:
    """A number of 64 bits for each row, the same for equal values."""
    return frame.select(names).with_columns(m.one_zero(frame, names)).hash_rows(seed).to_numpy()


def _spread(frame: pl.DataFrame, where: np.ndarray, streams: Sequence[Any]) -> None:
    """Each row to its stream, without changing their order."""
    order = np.argsort(where, kind="stable")
    ends = np.cumsum(np.bincount(where, minlength=len(streams)))
    start = 0
    for stream, end in zip(streams, ends):
        if end > start:
            stream.write(frame[order[start:end]])
        start = int(end)


class _Columns:
    """Columns of both datasets in their common form, block by block."""

    def __init__(self, reference: c.DatasetHandle, working: c.DatasetHandle, keys: Sequence[Pair],
                 content: Sequence[Pair], context: c.ExecutionContext):
        self.handles = reference, working
        self.pairs = [*keys, *content]
        self.context = context
        self.key_count = len(keys)
        self.batch_rows = _rows_at_once(context, len(self.pairs))
        self.ids = [[pair[at].id for pair in self.pairs] for at in (0, 1)]
        self.empty = [self._types(at) for at in (0, 1)]
        self.keys: List[str] = []
        self.content: List[str] = []
        kinds: List[Tuple[int, str, Any]] = []
        self.width: List[int] = []  # how many parts each pair has
        for at in range(len(self.pairs)):
            aligned = self._align(at, self.empty[0][at], 0)
            self.width.append(len(aligned))
            for part, values in enumerate(aligned):
                (self.keys if at < len(keys) else self.content).append(f"{at}.{part}")
                if at >= len(keys):
                    kinds.append((at - len(keys), f"{at}.{part}", values.dtype))
        self.numbers = m._numeric_parts(content, kinds)

    def _types(self, side: int) -> List[pl.Series]:
        batch = next(iter(self.handles[side].iter_batches(self.ids[side], 1)), None)
        if batch is None:
            return [pl.Series([], dtype=pl.Null) for _ in self.pairs]
        return [semantics.values_of(batch.column(at)).clear() for at in range(len(self.pairs))]

    def _align(self, at: int, values: pl.Series, side: int) -> List[pl.Series]:
        """The parts of the values of one side, with the types that the other one asks for."""
        other = self.empty[1 - side][at]
        try:
            aligned = m._align(values, other) if side == 0 else m._align(other, values)
        except pl.exceptions.PolarsError as exc:
            one, two = self.pairs[at]
            raise c.ValidationError("unsupported_capability", f"The columns '{one.id}' and '{two.id}' have no type in "
                                                              f"common: {exc}") from exc
        return [pair[side] for pair in aligned]

    def nothing(self, side: int) -> pl.DataFrame:
        """No rows of one side."""
        return pl.DataFrame({f"{at}.{part}": values for at in range(len(self.pairs))
                             for part, values in enumerate(self._align(at, self.empty[side][at], side))})

    def frames(self, side: int, room: m._Room, count: Optional[int] = None
               ) -> Iterator[Tuple[int, pl.DataFrame, np.ndarray]]:
        """``(first row, columns, which rows have no key)`` of each block, of the first ``count`` columns."""
        count = len(self.pairs) if count is None else count
        start, base = 0, room.used
        for batch in m._batches(self.handles[side], self.ids[side][:count], m._SIDES[side], self.context, "matching",
                                self.batch_rows):
            room.hold(batch.nbytes, 0)
            values = [semantics.values_of(batch.column(at)) for at in range(count)]
            lacking = np.zeros(len(batch), dtype=bool)
            for one in values[:self.key_count]:
                lacking |= m._lacks(one).to_numpy()
            yield start, pl.DataFrame({f"{at}.{part}": found for at, one in enumerate(values)
                                       for part, found in enumerate(self._align(at, one, side))}), lacking
            start += len(batch)
            room.used = base

    def shown(self, frame: pl.DataFrame, side: int) -> Dict[str, pl.Series]:
        """The keys of a frame, to be read."""
        found = {}
        for at in range(self.key_count):
            parts = [frame[f"{at}.{part}"] for part in range(self.width[at])]
            found[f"key.{self.pairs[at][0].id}"] = m._shown([(part, part) for part in parts],
                                                            [self.empty[one][at].dtype for one in (0, 1)])[side]
        return found


def _cut(columns: _Columns, by: Sequence[str], scratch: Any, parts: int, room: m._Room,
         no_key: Callable[[int, np.ndarray], None]) -> Iterator[PartitionPair]:
    """The parts of both datasets. Rows without a key go with nothing: they are in none, and ``no_key`` is told."""
    sides: List[List[Part]] = []
    for side in (0, 1):
        streams = [scratch.stream() for _ in range(parts)]
        empty = columns.nothing(side).with_columns(pl.Series(_ROW, [], dtype=pl.Int64))
        for start, frame, lacking in columns.frames(side, room):
            numbers = pl.int_range(start, start + len(frame), dtype=pl.Int64, eager=True)
            frame = frame.with_columns(numbers.alias(_ROW))
            if lacking.any():
                no_key(side, np.flatnonzero(lacking) + start)
                frame = frame.filter(pl.Series(~lacking))
            if len(frame):
                _spread(frame, (_digest(frame, by, 0) % np.uint64(parts)).astype(np.int64), streams)
        for stream in streams:
            stream.close()
        sides.append([Part(stream, empty) for stream in streams])
    for number, (left, right) in enumerate(zip(*sides)):
        yield PartitionPair(number, left, right, tuple(columns.keys), tuple(columns.content))


def _cut_again(pair: PartitionPair, by: Sequence[str], scratch: Any, seed: int) -> List[PartitionPair]:
    """A part in smaller ones, by another digest."""
    sides = []
    for part in pair.sides:
        streams = [scratch.stream() for _ in range(CUT_AGAIN)]
        for frame in part.frames():
            _spread(frame, (_digest(frame, by, seed) % np.uint64(CUT_AGAIN)).astype(np.int64), streams)
        for stream in streams:
            stream.close()
        sides.append([Part(stream, part._empty) for stream in streams])
    return [PartitionPair(pair.number, left, right, pair.keys, pair.content) for left, right in zip(*sides)]


def _each(pairs: Iterator[PartitionPair], by: Callable[[PartitionPair], Sequence[str]], scratch: Any,
          context: c.ExecutionContext, work: Callable[[PartitionPair], None]) -> None:
    """Do the ``work`` of every part, cutting again those that do not fit. It has to leave nothing done when it
    fails for lack of memory."""
    def one(pair: PartitionPair, cuts: int) -> None:
        context.cancel_token.check()
        try:
            work(pair)
            smaller: List[PartitionPair] = []
        except c.ValidationError as exc:
            if not c.out_of_memory(exc) or cuts == MAX_CUTS:
                raise
            smaller = _cut_again(pair, by(pair), scratch, cuts + 1)
            rows = pair.reference.rows + pair.working.rows
            if any(small.reference.rows + small.working.rows == rows for small in smaller):
                raise _no_room("Too many rows have the same key: they do not fit in the memory of the run, and cannot "
                               "be told apart to work with some of them at a time") from exc
        for part in pair.sides:
            part.delete()
        for small in smaller:
            one(small, cuts + 1)
    for pair in pairs:
        one(pair, 0)


def partition_pairs(reference: c.DatasetHandle, working: c.DatasetHandle, keys: Any, context: c.ExecutionContext,
                    partitions: Optional[int] = None) -> Iterator[PartitionPair]:
    """Both datasets in parts by ``keys`` (``(reference, working)`` columns), for work that needs together the rows
    that have the same one. Each part can be read until the next one is asked for. Rows with a missing value in the key
    go with nothing and are in no part."""
    pairs = m._key_pairs(reference, working, keys)
    if context.artifact_store is None:
        raise c.ValidationError("invalid_spec", "Working by parts needs an 'artifact_store'")
    parts = partitions or parts_needed(reference, working, pairs, context)
    c._whole(parts, "partitions", 1)
    with context.artifact_store.scratch(context.budget) as scratch:
        columns = _Columns(reference, working, pairs, (), context)
        for pair in _cut(columns, columns.keys, scratch, min(parts, MAX_PARTS), m._Room(context), lambda *_: None):
            context.cancel_token.check()
            yield pair
            for part in pair.sides:
                part.delete()


# ---------------------------------------------------------------------------
# Counting
# ---------------------------------------------------------------------------

def _added(frames: Iterator[pl.DataFrame], start: Callable[[pl.DataFrame], pl.DataFrame],
           together: Callable[[pl.DataFrame], pl.DataFrame], empty: pl.DataFrame, room: m._Room) -> pl.DataFrame:
    """Something worked out by blocks, holding one row for each different value."""
    base = room.used
    known, waiting = start(empty), 0
    held = [known]
    for frame in frames:
        held.append(start(frame))
        waiting += len(held[-1])
        room.used = base
        room.hold(sum(int(one.estimated_size()) for one in held), sum(map(len, held)))
        if waiting > max(len(known), m.BATCH_ROWS):  # each time there are twice as many: it stays linear
            known, waiting = together(pl.concat(held)), 0
            held = [known]
    found = together(pl.concat(held)) if len(held) > 1 else known
    room.used = base
    room.hold(int(found.estimated_size()), len(found))
    return found


def _counted(pair: PartitionPair, names: Sequence[str], rows: int, room: m._Room) -> pl.DataFrame:
    """As ``counted`` of a table in memory, without holding the rows."""
    sides = []
    for at, part in enumerate(pair.sides):
        def start(frame: pl.DataFrame, at: int = at) -> pl.DataFrame:
            return m._count_values(frame, names, at)

        def together(frame: pl.DataFrame, at: int = at) -> pl.DataFrame:
            return frame.group_by(names).agg(pl.col(f"n{at}").sum(), pl.col(f"f{at}").min())
        sides.append(_added(part.frames(rows), start, together, part._empty, room))
    found = m._side_by_side(sides, names)
    room.take(found)
    return found


def _turns(ids: np.ndarray, rows: np.ndarray, seen: np.ndarray) -> Tuple[np.ndarray, np.ndarray]:
    """``(order, turn)``: the rows by their value, and how many equal ones each has before, counting those of the
    blocks before. ``seen`` is brought up to date."""
    order = np.lexsort((rows, ids))
    found = ids[order]
    starts = np.flatnonzero(np.concatenate(([True], found[1:] != found[:-1])))
    sizes = np.diff(np.concatenate((starts, [len(found)])))
    turn = np.arange(len(found)) - np.repeat(starts, sizes) + np.repeat(seen[found[starts]], sizes)
    seen[found[starts]] += sizes
    return order, turn


# ---------------------------------------------------------------------------
# Matching
# ---------------------------------------------------------------------------

class _Matcher:
    """Puts rows together part by part. ``partner`` has the working row of each one of the reference, or -1, and
    ``state`` what is known of every row of each side."""

    def __init__(self, columns: _Columns, strategy: str, scratch: Any):
        self.columns, self.strategy, self.scratch = columns, strategy, scratch
        self.context = columns.context
        self.rows = [m._count(handle, self.context) for handle in columns.handles]
        self.partner = scratch.array(self.rows[0] if strategy in ("key", "occurrence") else 0, np.int64, -1)
        self.state = [scratch.array(count, np.uint8, 0) for count in self.rows]
        self.keys = m._KeyCounts([m.KeyQuality(count, 0, 0, 0, 0, 0) for count in self.rows])
        self.matched = 0
        self.groups = 0
        self.group_rows: Optional[_ByPlace] = None
        self.no_groups: Optional[pl.DataFrame] = None

    def no_key(self, side: int, rows: np.ndarray) -> None:
        known = self.keys.sides[side]
        self.keys.sides[side] = m.KeyQuality(known.rows, known.null_rows + len(rows), 0, 0, 0, 0)
        self.state[side][rows] = _NO_KEY

    def work(self, pair: PartitionPair) -> None:
        {"key": self._by_key, "occurrence": self._by_occurrence}.get(self.strategy, self._by_content)(pair)

    def _know(self, counts: pl.DataFrame) -> None:
        self.keys.add(counts)
        self.groups += len(counts)

    def _by_key(self, pair: PartitionPair) -> None:
        names = pair.keys
        counts = _counted(pair, names, self.columns.batch_rows, m._Room(self.context))
        self._know(counts)
        left, right = pl.col("n0"), pl.col("n1")
        single = counts.filter((left == 1) & (right == 1))
        self.partner[single["f0"].to_numpy()] = single["f1"].to_numpy()
        self.matched += len(single)
        others = counts.filter((left != 1) | (right != 1)).select(
            *names, pl.when((left == 0) | (right == 0)).then(_ALONE).otherwise(_REPEATED).alias("state"))
        for side, part in enumerate(pair.sides):
            for frame in part.frames(self.columns.batch_rows):
                found = frame.join(others, on=names, how="inner")
                self.state[side][found[_ROW].to_numpy()] = found["state"].to_numpy()

    def _by_occurrence(self, pair: PartitionPair) -> None:
        names = [*pair.keys, "turn"]
        room = m._Room(self.context)
        sides = [part.whole(room) for part in pair.sides]
        counts = m._side_by_side([m._count_values(frame, pair.keys, at) for at, frame in enumerate(sides)], pair.keys)
        self._know(counts)
        sides = [frame.with_columns(turn=pl.int_range(pl.len(), dtype=pl.Int64).over(pair.keys)) for frame in sides]
        both = sides[0].join(sides[1], on=names, how="inner")
        self.partner[both[_ROW].to_numpy()] = both[f"{_ROW}_right"].to_numpy()
        self.matched += len(both)
        for side in (0, 1):
            alone = sides[side].join(sides[1 - side], on=names, how="anti")
            self.state[side][alone[_ROW].to_numpy()] = _ALONE

    def _by_content(self, pair: PartitionPair) -> None:
        names = [*pair.keys, *pair.content]
        rows = self.columns.batch_rows
        room = m._Room(self.context)
        values = _counted(pair, names, rows, room)
        same = pl.min_horizontal("n0", "n1")
        if pair.keys:
            groups = values.group_by(pair.keys).agg(pl.col("n0", "n1").sum(), pl.col("f0", "f1").min(),
                                                    same.sum().alias("matched"))
            if self.columns.numbers:
                groups = self._with_sums(pair, groups, room)
            self._put_groups(groups)
            self._know(groups)
        self.matched += int(values.select(same.sum()).item() or 0)
        for side, part in enumerate(pair.sides):
            mine, other = f"n{side}", f"n{1 - side}"
            more = values.filter(pl.col(mine) > pl.col(other)).select(*names, other)
            if not len(more):
                continue
            paired = more[other].to_numpy()
            more = more.select(names).with_columns(pl.int_range(len(more), dtype=pl.Int64, eager=True).alias("id"))
            seen = np.zeros(len(more), dtype=np.int64)
            for frame in part.frames(rows):
                found = frame.join(more, on=names, how="inner", nulls_equal=True)
                if len(found):
                    ids, numbers = found["id"].to_numpy(), found[_ROW].to_numpy()
                    order, turn = _turns(ids, numbers, seen)
                    self.state[side][numbers[order][turn >= paired[ids[order]]]] = _ALONE

    def _with_sums(self, pair: PartitionPair, groups: pl.DataFrame, room: m._Room) -> pl.DataFrame:
        for side, part in enumerate(pair.sides):
            def start(frame: pl.DataFrame, side: int = side) -> pl.DataFrame:
                return m._sums(frame, pair.keys, self.columns.numbers, side)

            def together(frame: pl.DataFrame) -> pl.DataFrame:
                return frame.group_by(pair.keys).agg(pl.exclude(pair.keys).sum())
            groups = groups.join(_added(part.frames(self.columns.batch_rows), start, together, part._empty, room),
                                 on=pair.keys, how="left")
        return groups

    def _put_groups(self, groups: pl.DataFrame) -> None:
        """By the first of their rows in the reference, and then those that only the working data has."""
        if self.group_rows is None:
            size = 200.0 * sum(self.rows)
            self.group_rows = _ByPlace(self.scratch, sum(self.rows), parts_for(size, self.context))
        place = groups["f0"].fill_null(groups["f1"] + self.rows[0])
        found = groups.with_columns(**self.columns.shown(groups, 0)).with_columns(place.alias(_PLACE))
        found = found.with_columns(m.one_zero(found, [f"key.{pair[0].id}" for pair in self.columns.pairs[
            :self.columns.key_count]]))
        self.no_groups = found.clear()
        self.group_rows.add(found)

    # What was found, in the order of the datasets

    def pairs(self) -> Iterator[pl.DataFrame]:
        step = self.columns.batch_rows
        for start in range(0, max(len(self.partner), 1), step):  # one without rows says which columns there are
            block = np.asarray(self.partner[start:start + step])
            there = np.flatnonzero(block >= 0)
            yield pl.DataFrame({"reference_row": pl.Series(there + start, dtype=pl.Int64),
                                "working_row": pl.Series(block[there], dtype=pl.Int64)})

    def in_order(self) -> Optional[bool]:
        """Whether the working rows are in the order of those of the reference; ``None`` without any."""
        if not self.matched:
            return None
        last = -1
        for frame in self.pairs():
            found = np.concatenate(([last], frame["working_row"].to_numpy()))
            if (found[1:] < found[:-1]).any():
                return False
            last = found[-1]
        return True

    def told(self, side: int, states: Sequence[int]) -> Iterator[Tuple[pl.Series, np.ndarray, Dict[str, pl.Series]]]:
        """``(number, state, keys)`` of the rows that are in one of the ``states``."""
        room = m._Room(self.context)
        state = self.state[side]
        if not self.columns.key_count:
            step = self.columns.batch_rows
            for start in range(0, max(len(state), 1), step):
                block = np.asarray(state[start:start + step])
                here = np.flatnonzero(np.isin(block, states))
                yield pl.Series(here + start, dtype=pl.Int64), block[here], {}
            return
        yield pl.Series([], dtype=pl.Int64), np.empty(0, np.uint8), self.columns.shown(self.columns.nothing(side), side)
        for start, frame, _ in self.columns.frames(side, room, self.columns.key_count):
            block = np.asarray(state[start:start + len(frame)])
            here = np.flatnonzero(np.isin(block, states))
            yield pl.Series(here + start, dtype=pl.Int64), block[here], self.columns.shown(frame[here], side)

    def alone(self, side: int) -> Iterator[pl.DataFrame]:
        for numbers, _, keys in self.told(side, (_ALONE,)):
            yield pl.DataFrame({f"{m._SIDES[side]}_row": numbers, **keys})

    def ambiguous(self) -> Iterator[pl.DataFrame]:
        for side, name in enumerate(m._SIDES):
            for numbers, state, keys in self.told(side, (_REPEATED, _NO_KEY)):
                reasons = np.where(state == _NO_KEY, "missing_key", "repeated_key").tolist()
                yield pl.DataFrame({"side": pl.Series([name] * len(numbers), dtype=pl.String), _ROW: numbers,
                                    "reason": pl.Series(reasons, dtype=pl.String), **keys})

    def count(self, side: int, states: Sequence[int]) -> int:
        state, step = self.state[side], 2 ** 22
        return sum(int(np.isin(state[start:start + step], states).sum()) for start in range(0, len(state), step))

    def group_frames(self, columns: Sequence[Any]) -> Iterator[pl.DataFrame]:
        assert self.group_rows is not None and self.no_groups is not None
        yield self.no_groups.select(columns)
        for frame in self.group_rows.sorted(m._Room(self.context)):
            yield frame.select(columns)


class _ByPlace:
    """Rows that have a place and come in any order, to be read by it. ``size`` is how many places there are."""

    def __init__(self, scratch: Any, size: int, parts: int):
        self._streams = [scratch.stream() for _ in range(parts)]
        self._step = max(-(-size // parts), 1)

    def add(self, table: Any) -> None:
        """A table of polars with ``place``, that no other row has."""
        if len(table):
            _spread(table, table[_PLACE].to_numpy() // self._step, self._streams)

    def sorted(self, room: m._Room) -> Iterator[pl.DataFrame]:
        base = room.used
        for stream in self._streams:
            room.used = base
            parts = []
            for batch in stream:
                parts.append(pl.DataFrame(pl.from_arrow(batch)))
                room.take(parts[-1])
            if parts:
                yield pl.concat(parts).sort(_PLACE)


def count_keys(reference: c.DatasetHandle, working: c.DatasetHandle, keys: Sequence[Pair],
               context: c.ExecutionContext, parts: int) -> m._KeyCounts:
    """What the keys of both datasets are like, by parts."""
    with context.artifact_store.scratch(context.budget) as scratch:
        columns = _Columns(reference, working, keys, (), context)
        matcher = _Matcher(columns, "count", scratch)

        def work(pair: PartitionPair) -> None:
            matcher.keys.add(_counted(pair, pair.keys, columns.batch_rows, m._Room(context)))
        _each(_cut(columns, columns.keys, scratch, min(parts, MAX_PARTS), m._Room(context), matcher.no_key),
              lambda pair: pair.keys, scratch, context, work)
        return matcher.keys


def match_by_parts(reference: c.DatasetHandle, working: c.DatasetHandle, strategy: str, keys: Sequence[Pair],
                   content: Sequence[Pair], context: c.ExecutionContext, parts: int) -> m._Found:
    """As :func:`~databroom.validation.matching.match_records` in memory, by parts. The rows go straight to the
    store."""
    with context.artifact_store.scratch(context.budget) as scratch:
        columns = _Columns(reference, working, keys, content, context)
        matcher = _Matcher(columns, strategy, scratch)
        by = columns.keys or columns.content  # the rows of a group have to be together
        _each(_cut(columns, by, scratch, min(parts, MAX_PARTS), m._Room(context), matcher.no_key),
              lambda pair: pair.keys or pair.content, scratch, context, matcher.work)
        found = m._Found(matcher.rows, matcher.matched, matcher.count(0, (_ALONE,)), matcher.count(1, (_ALONE,)))
        if keys:
            found.keys = matcher.keys
        if strategy in ("key", "occurrence"):
            found.metrics.append(("order_equal", matcher.in_order(), None, matcher.matched))
            _keep(found, "pairs", matcher.pairs(), context)
        _keep(found, "missing", matcher.alone(0), context)
        _keep(found, "extra", matcher.alone(1), context)
        if keys:
            unsure = (_REPEATED, _NO_KEY) if strategy == "key" else (_NO_KEY,)
            found.ambiguous = matcher.count(0, unsure), matcher.count(1, unsure)
            _keep(found, "ambiguous", matcher.ambiguous(), context)
        if strategy != "key" and keys:
            found.groups = matcher.groups
        if strategy == "group" and matcher.group_rows is not None:
            _keep(found, "groups", matcher.group_frames(m._group_columns([one.id for one, _ in keys])), context)
            if columns.numbers:
                _keep(found, "group_sums", matcher.group_frames(m._sum_columns([one.id for one, _ in keys],
                                                                               columns.numbers)), context)
        return found


def _keep(found: m._Found, name: str, frames: Iterator[pl.DataFrame], context: c.ExecutionContext) -> None:
    """Write some rows to the store and leave a dataset to read them. There is no other place for them: without room
    on the disk the work is refused."""
    store = context.artifact_store
    empty: Optional[pl.DataFrame] = None
    with store.writer(f"matching.{name}", run_id=context.run_id, cancel=context.cancel_token,
                      disk_bytes=context.budget.disk_bytes) as writer:
        for frame in frames:
            empty = frame.clear() if empty is None else empty
            if len(frame):
                writer.write(frame)
        if writer.rows:
            ref = writer.finish()
            found.artifacts.append(ref)
            found.handles[name] = store.dataset(ref)
            return
    found.handles[name] = FrameDataset(pl.DataFrame() if empty is None else empty)


# ---------------------------------------------------------------------------
# Rows that are together
# ---------------------------------------------------------------------------

class PairedColumns:
    """Columns of both datasets by the place of each pair of rows, for :mod:`~databroom.validation.content`. They are
    read in blocks that fit in memory: ``(first place, end, one Arrow array for each column)``."""

    def __init__(self, reference: c.DatasetHandle, working: c.DatasetHandle, pairs: c.DatasetHandle, count: int,
                 context: c.ExecutionContext, scratch: Any):
        self.handles = reference, working
        self.count, self.context, self._scratch = count, context, scratch
        rows = [m._count(handle, context) for handle in self.handles]
        self.rows = [scratch.array(count, np.int64, -1) for _ in rows]  # the row of each place
        self._places = [scratch.array(one, np.int64, -1) for one in rows]  # and the place of each row
        self._in_order = True
        place, last = 0, [-1, -1]
        for batch in m._batches(pairs, ("reference_row", "working_row"), "pairs", context, "content",
                                _rows_at_once(context, 2)):
            end = place + len(batch)
            if end > count:
                break
            for side in (0, 1):
                found = batch.column(side).to_numpy()
                if len(found) and int(found.max()) >= rows[side]:
                    raise c.ValidationError("invalid_spec", "The matching has rows that the dataset does not: it is "
                                                            "of other data")
                self.rows[side][place:end] = found
                self._places[side][found] = np.arange(place, end)
                self._in_order = self._in_order and bool((np.diff(found, prepend=last[side]) > 0).all())
                last[side] = int(found[-1]) if len(found) else last[side]
            place = end
        if place != count:
            raise c.ValidationError("invalid_spec", f"The matching has not the {count} pairs that it says")

    def _taken(self, side: int, column: str, step: int) -> Iterator[Tuple[np.ndarray, pa.Array]]:
        """``(places, values)`` of the rows that have a pair."""
        start = 0
        for batch in m._batches(self.handles[side], [column], m._SIDES[side], self.context, "content", step):
            places = np.asarray(self._places[side][start:start + len(batch)])
            start += len(batch)
            here = np.flatnonzero(places >= 0)
            if len(here):
                values = batch.column(0)
                values = values if len(here) == len(batch) else values.take(pa.array(here))
                yield places[here], values

    def blocks(self, columns: Sequence[Tuple[int, str]], also: Sequence[Tuple[int, str]], room: m._Room
               ) -> Iterator[Tuple[int, int, List[pa.Array]]]:
        """The ``(side, id)`` columns together, block by block, leaving room for those of ``also``."""
        size = sum(_row_size(self.handles[side], [name]) for side, name in (*columns, *also))
        parts = parts_for(size * self.count, self.context)
        if self._in_order:  # they already come one after the other
            step = min(max(self.count // max(parts, 1), 1), _rows_at_once(self.context, len(columns)))
            yield from self._side_by_side([self._in_step(side, name, step) for side, name in columns], step, room)
            return
        with ExitStack() as stack:
            cuts = []
            for side, name in columns:
                cut = self.cut(side, name, parts)
                stack.callback(cut.delete)
                cuts.append(cut)
            for start in range(0, self.count, cuts[0].step):
                yield from self._split(cuts, start, min(start + cuts[0].step, self.count), room)

    def _side_by_side(self, columns: List[Iterator[pa.Array]], step: int, room: m._Room
                      ) -> Iterator[Tuple[int, int, List[pa.Array]]]:
        base = room.used
        for start in range(0, self.count, step):
            arrays = [next(column) for column in columns]
            room.used = base
            for array in arrays:
                room.hold(array.nbytes, len(array))
            yield start, min(start + step, self.count), arrays

    def _in_step(self, side: int, column: str, step: int) -> Iterator[pa.Array]:
        """The values in blocks of exactly ``step`` rows, but the last one."""
        held: List[pa.Array] = []
        size = 0
        for _, values in self._taken(side, column, step):
            while size + len(values) >= step:
                rest = step - size
                yield _joined([*held, values.slice(0, rest)])
                held, size, values = [], 0, values.slice(rest)
            if len(values):
                held.append(values)
                size += len(values)
        if held:
            yield _joined(held)

    def cut(self, side: int, column: str, parts: Optional[int] = None) -> "_CutColumn":
        """One column on the disk, by places."""
        parts = parts or parts_for(_row_size(self.handles[side], [column]) * self.count, self.context)
        found = _CutColumn(self._scratch, self.count, parts)
        for places, values in self._taken(side, column, _rows_at_once(self.context, 1)):
            found.add(places, values)
        return found

    def _split(self, cuts: Sequence["_CutColumn"], start: int, end: int, room: m._Room
               ) -> Iterator[Tuple[int, int, List[pa.Array]]]:
        base = room.used
        try:
            arrays = [cut.load(start, end, room) for cut in cuts]
        except c.ValidationError as exc:
            if not c.out_of_memory(exc) or end - start == 1:
                raise
            room.used = base
            middle = (start + end) // 2
            for one in ((start, middle), (middle, end)):
                yield from self._split(cuts, *one, room)
            return
        yield start, end, arrays
        room.used = base


def _joined(arrays: Sequence[pa.Array]) -> pa.Array:
    return semantics.canonical(arrays[0] if len(arrays) == 1 else pa.chunked_array(list(arrays)))


class _CutColumn:
    """The values of a column in files, each with some of the places."""

    def __init__(self, scratch: Any, count: int, parts: int):
        self.step = max(-(-count // parts), 1)
        self._streams = [scratch.stream() for _ in range(parts)]

    def add(self, places: np.ndarray, values: pa.Array) -> None:
        where = places // self.step
        for part in np.unique(where):
            here = np.flatnonzero(where == part)
            taken = values if len(here) == len(values) else values.take(pa.array(here))
            self._streams[int(part)].write(pa.record_batch([pa.array(places[here]), taken], names=[_PLACE, "value"]))

    def load(self, start: int, end: int, room: m._Room) -> pa.Array:
        """The values of the places from ``start`` to ``end``, in order."""
        places: List[np.ndarray] = []
        values: List[pa.Array] = []
        for part in range(start // self.step, (end - 1) // self.step + 1):
            for batch in self._streams[part]:
                there = batch.column(0).to_numpy()
                here = np.flatnonzero((there >= start) & (there < end))
                if len(here):
                    places.append(there[here])
                    found = batch.column(1)
                    values.append(found if len(here) == len(batch) else found.take(pa.array(here)))
                    room.hold(values[-1].nbytes, len(here))
        return _joined(values).take(pa.array(np.argsort(np.concatenate(places))))

    def delete(self) -> None:
        for stream in self._streams:
            stream.delete()
