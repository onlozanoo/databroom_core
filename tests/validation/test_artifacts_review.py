"""What the independent review of stage V05 found: files left behind, stores used by several threads, filters that
were not exact, and texts of values inside lists."""

import datetime as dt
import json
import os
import subprocess
import sys
import threading
import time
from decimal import Decimal

import pandas as pd
import polars as pl
import pyarrow as pa
import pytest

from databroom import validation as v
from databroom.validation import artifacts, content, matching, semantics

ID = (("k", "k"),)
STRICT = v.ValidationProfile("strict")


@pytest.fixture
def store(tmp_path):
    return v.ArtifactStore(tmp_path / "details", min_free_bytes=0)


def around(store, memory=None, **more):
    return v.ExecutionContext(artifact_store=store, run_id="r", budget=v.ResourceBudget(memory), **more)


def files(store, area=""):
    return [path for path in (store._root / area).rglob("*") if path.is_file()]


def on_disk(store):
    return sum(path.stat().st_size for path in files(store))


def written(store, data, run="r"):
    return store.write_batches("x", [data], run_id=run)


def found(store, ref, column, operator, value):
    page = store.query(ref, filters=[{"column": column, "operator": operator, "value": value}])
    assert page.total == len(page.rows)
    return [row["n"] for row in page.rows]


# Files left behind

def test_a_refusal_leaves_no_files(store):
    rows = 20_000
    data = v.open_dataset(pl.DataFrame({"k": [1] * rows, "x": range(rows)}))
    with pytest.raises(v.ValidationError) as error:  # it is alive, and so is all that was being read
        v.match_records(data, data, v.MatchingConfig("group", ID), None, context=around(store, 1_000_000))
    assert error.value.code == "resource_exhausted"
    assert files(store) == [] and store.used_bytes == 0


@pytest.mark.parametrize("strategy", ["key", "group"])
def test_cancelling_in_the_middle_of_a_part_leaves_no_files(store, strategy, monkeypatch):
    rows = 6000
    data = v.open_dataset(pl.DataFrame({"k": range(rows), "x": ["some text"] * rows}))
    monkeypatch.setattr(artifacts, "BUFFER_BYTES", 2000)
    monkeypatch.setattr(matching, "BATCH_ROWS", 500)
    stopped = 0
    for stop in range(1, 90, 4):
        calls = []
        token = v.CancelToken(lambda: calls.append(1) or len(calls) > stop)
        try:
            v.match_records(data, data, v.MatchingConfig(strategy, ID), None, context=around(store, cancel_token=token),
                            partitions=3)
        except v.ValidationError as exc:
            kept = exc  # with its traceback
            assert kept.code == "cancelled" and files(store, "staging") == []
            assert store.used_bytes == on_disk(store)
            stopped += 1
    assert stopped > 10


def test_a_part_that_was_deleted_says_so(store):
    data = v.open_dataset(pl.DataFrame({"k": range(100)}))
    pairs = list(v.partition_pairs(data, data, ID, around(store), partitions=2))
    with pytest.raises(v.ValidationError) as error:
        list(pairs[0].reference.frames())
    assert error.value.code == "missing_state"


def test_what_cannot_be_deleted_now_is_counted_and_deleted_later(store, monkeypatch):
    monkeypatch.setattr(artifacts, "_WAITS", (0, 0))
    writer = store.writer("x", run_id="r")
    writer.write(pl.DataFrame({"n": range(100_000)}))
    real = artifacts._delete
    monkeypatch.setattr(artifacts, "_delete", lambda path: False)
    writer.close()
    assert files(store) and store.used_bytes == on_disk(store) > 0
    monkeypatch.setattr(artifacts, "_delete", real)
    store.evict()
    assert files(store) == [] and store.used_bytes == 0


def test_a_csv_that_fails_leaves_nothing(store, tmp_path):
    (tmp_path / "a.csv").write_text("a,b\n1,2\n1,2,3\n")
    for _ in range(5):
        with pytest.raises(Exception):
            v.open_dataset(tmp_path / "a.csv", engine="polars", context=around(store))
        assert files(store) == [] and store.used_bytes == 0


def test_a_store_only_cleans_its_own_files(tmp_path):
    staging = tmp_path / "staging"
    staging.mkdir()
    names = ["my_download.part", "x-0123456789ab.part", "source.table-0123456789ab.parquet.part"]
    for name in names:
        (staging / name).write_text("a")
        os.utime(staging / name, (1, 1))
    v.ArtifactStore(tmp_path)
    assert [path.name for path in staging.iterdir()] == names[:1]


# Several threads

def together(*works):
    errors = []

    def one(work):
        try:
            work()
        except BaseException as exc:
            errors.append(exc)
    threads = [threading.Thread(target=one, args=(work,)) for work in works]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    return errors


def test_evicting_twice_at_once(store):
    for _ in range(10):
        for at in range(20):
            written(store, pl.DataFrame({"n": range(10)}), f"run {at % 4}")
        assert together(*[store.evict] * 4) == []
        assert store.used_bytes == 0 and files(store) == []


def test_evicting_while_others_write(store):
    ends = time.monotonic() + 1.5

    def write():
        while time.monotonic() < ends:
            written(store, pl.DataFrame({"n": range(10)}))

    def evict():
        while time.monotonic() < ends:
            store.evict()
    assert together(write, write, write, evict, evict) == []
    store.evict()
    assert store.used_bytes == 0 and files(store) == []


_SAME_TABLE = """
import sys, threading
import polars as pl
from databroom import validation as v
store, data = v.ArtifactStore(sys.argv[1], min_free_bytes=0), pl.DataFrame({"n": range(100)})
sys.setswitchinterval(1e-5)
threads = [threading.Thread(target=lambda: [store.write_batches("x", [data], run_id="r") for _ in range(60)])
           for _ in range(4)]
for thread in threads:
    thread.start()
for thread in threads:
    thread.join()
print(len(store.evict()))
"""


def test_the_same_table_from_several_threads(tmp_path):
    """In a program of its own: the oldest supported polars would never end."""
    done = subprocess.run([sys.executable, "-c", _SAME_TABLE, str(tmp_path)], capture_output=True, text=True,
                          timeout=60)
    assert done.stdout.split() == ["240"], done.stderr


def test_a_detail_that_another_program_deleted(store):
    ref, other = written(store, pl.DataFrame({"n": range(10)})), written(store, pl.DataFrame({"n": range(99)}))
    data = store.dataset(ref)
    next(path for path in files(store) if ref.id in path.name).unlink()
    for work in (lambda: store.query(ref), lambda: store.dataset(ref), lambda: list(data.iter_batches(None, 5))):
        with pytest.raises(v.ValidationError) as error:
            work()
        assert error.value.code == "missing_state"
    assert store.evict() == (other.id,) and store.used_bytes == 0


def test_a_detail_that_goes_while_it_is_opened(store, monkeypatch):
    ref = written(store, pl.DataFrame({"n": range(10)}))
    path = store._path(ref)
    monkeypatch.setattr(store, "_path", lambda _: path)
    path.unlink()
    for work in (lambda: store.query(ref), lambda: store.dataset(ref)):
        with pytest.raises(v.ValidationError) as error:
            work()
        assert error.value.code == "missing_state"


# Values inside lists

FAR = 253_402_300_800_000


@pytest.mark.parametrize("wrap", [lambda one: one, lambda one: pa.array([{"a": x} for x in one.to_pylist()], pa.struct(
    [("a", one.type)]))])
def test_lists_with_what_python_does_not_have(store, wrap):
    kind = pa.list_(pa.timestamp("ms"))
    left, right = (v.open_dataset(pl.from_arrow(pa.table({"k": [1], "x": pa.array([[value]], pa.list_(
        pa.int64())).cast(kind)}))) for value in (FAR, 0))
    pairs = v.match_records(left, right, v.MatchingConfig("key", ID), None)
    layer = v.compare_content(left, right, pairs, None, STRICT, context=around(store))
    row, = store.query(layer.artifacts[0]).rows
    assert (row["reference"], row["working"]) == ('["253402300800 s since 1970-01-01"]', '["1970-01-01T00:00:00"]')


def test_the_text_of_nested_values():
    day = dt.datetime(2020, 1, 2, 3, 4, 5, 6)
    cases = [
        (pa.array([[1, 2], None, [3]], pa.list_(pa.int64())).cast(pa.list_(pa.time64("ns"))),
         [["00:00:00.000000001", "00:00:00.000000002"], None, ["00:00:00.000000003"]]),
        (pa.array([[day, None], []]), [["2020-01-02T03:04:05.000006", None], []]),
        (pa.array([[Decimal("0.10")], [None]]), [["0.10"], [None]]),
        (pa.array([{"a": [1.5], "b": b"\xff"}, None, {"a": None, "b": None}]),
         [{"a": [1.5], "b": "ff"}, None, {"a": None, "b": None}]),
        (pa.array([[("x", 1)], None], pa.map_(pa.string(), pa.int64())), [[{"key": "x", "value": 1}], None]),
        (pa.array([[1, 2], None, [3, 4]], pa.list_(pa.int64(), 2)), [[1, 2], None, [3, 4]]),
        (pa.array([["a", None], ["b"]], pa.list_(pa.dictionary(pa.int32(), pa.string()))), [["a", None], ["b"]]),
        (pa.array([[None], None], pa.list_(pa.null())), [[None], None]),
        (pa.array([[[1], None], [[2, 3]]]), [[[1], None], [[2, 3]]]),
        (pa.array([[True, "é"][:1], [False]]), [[True], [False]])]
    for array, expected in cases:
        for start in (0, 1):  # also a part of a larger one
            texts = semantics.written_nested(array.slice(start)).to_list()
            assert [None if text is None else json.loads(text) for text in texts] == expected[start:], array.type
    twice = pa.StructArray.from_arrays([pa.array([1]), pa.array([2])], ["a", "a"])
    assert semantics.written_nested(twice).to_list() == ['[["a", 1], ["a", 2]]']


def test_a_moment_before_the_first_year():
    values = pl.Series([-62_135_596_801_500]).cast(pl.Datetime("ms"))
    assert semantics.written(values).to_list() == ["-62135596801.5 s since 1970-01-01"]


# Filters

def test_filters_of_moments_are_exact(store):
    moments = [1_600_000_000_123_456_789, 1_600_000_000_123_456_000, 1_600_000_000_500_000_000, -1, None]
    for unit, per in (("ns", 1), ("us", 1000), ("ms", 10 ** 6)):
        values = [None if one is None else one // per for one in moments]
        plain = pl.Series(values).cast(pl.Datetime(unit))
        ref = written(store, pl.DataFrame({"n": range(5), "at": plain, "zone": plain.dt.replace_time_zone("UTC"),
                                           "for": pl.Series(values).cast(pl.Duration(unit))}))
        shown = store.query(ref).rows
        for at, value in enumerate(values[:4]):
            for name in ("at", "zone", "for"):
                text = shown[at][name]
                assert found(store, ref, name, "==", text) == [n for n, one in enumerate(values) if one == value], text
                assert found(store, ref, name, "!=", text) == [n for n, one in enumerate(values) if one != value]
                assert found(store, ref, name, "<", text) == [n for n, one in enumerate(values[:4]) if one < value]
                assert found(store, ref, name, ">=", text) == [n for n, one in enumerate(values[:4]) if one >= value]
                assert found(store, ref, name, "in", [text]) == found(store, ref, name, "==", text)
        assert found(store, ref, "at", "<", "2020-09-13T12:26:40.1234567891" [:-1]) == [
            n for n, one in enumerate(values[:4]) if one * per < moments[0]]
        assert found(store, ref, "zone", ">=", "2020-09-13T14:26:40.5+02:00") == [2]
        assert found(store, ref, "for", ">", 1_600_000_000.4) == [2]
        assert found(store, ref, "for", "<", 1e300) == [0, 1, 2, 3] and found(store, ref, "for", ">", 1e300) == []


def test_filters_of_hours_and_days_are_exact(store):
    ref = written(store, pl.DataFrame({
        "n": range(3), "hour": pl.Series([1, 2, 45_000_000_000_000]).cast(pl.Time),
        "day": pl.Series([0, -1, 3_000_000], dtype=pl.Int32).cast(pl.Date)}))
    for name in ("hour", "day"):
        for at, row in enumerate(store.query(ref).rows):
            assert found(store, ref, name, "==", row[name]) == [at], row
    assert found(store, ref, "hour", "<=", "12:30") == [0, 1, 2] and found(store, ref, "day", "<", "1970-01-01") == [1]
    for name, value in (("hour", "25:00"), ("hour", 3), ("day", "2020-13-01"), ("day", "2020-01-01T00:00:00"),
                        ("day", "yesterday")):
        with pytest.raises(v.ValidationError) as error:
            found(store, ref, name, "==", value)
        assert error.value.code == "invalid_spec"


def test_filters_of_decimals_are_exact(store):
    ref = written(store, pl.DataFrame({
        "n": range(3), "small": pl.Series([Decimal("0.10"), Decimal("-5"), Decimal("2.00")], dtype=pl.Decimal(10, 2)),
        "large": pl.Series([Decimal(1), Decimal("0.0000000001"), Decimal(-3)], dtype=pl.Decimal(38, 10))}))
    values = {"small": [Decimal("0.10"), Decimal(-5), Decimal(2)], "large": [Decimal(1), Decimal("1e-10"), Decimal(-3)]}
    tests = {"<": "__lt__", "<=": "__le__", ">": "__gt__", ">=": "__ge__", "==": "__eq__", "!=": "__ne__"}
    asked = [0.1, "0.1", "0.105", 2, -5, "1e30", "-1e30", "1e-37", "9" * 60, "0." + "1" * 60, "1e-10", "1e999999999",
             "-1e-999999999", 10 ** 50]
    for name, cells in values.items():
        for operator, test in tests.items():
            for value in asked:
                assert found(store, ref, name, operator, value) == [
                    at for at, cell in enumerate(cells) if getattr(cell, test)(Decimal(str(value)))], (name, operator,
                                                                                                       value)


def test_filters_of_numbers_at_their_limits(store):
    inf = float("inf")
    ref = written(store, pl.DataFrame({"n": range(4), "f": pl.Series([0.1, inf, -inf, 3e38], dtype=pl.Float32),
                                       "i": [2 ** 53, 2 ** 53 + 1, -2 ** 63, 2 ** 63 - 1]}))
    assert found(store, ref, "f", "==", 1e300) == [] and found(store, ref, "f", ">", 1e39) == [1]
    assert found(store, ref, "f", "==", 0.1) == [0] and found(store, ref, "f", "<", -1e39) == [2]
    assert found(store, ref, "f", "<", 10 ** 50) == [0, 2, 3]
    assert found(store, ref, "i", ">", 2.0 ** 53) == [1, 3] and found(store, ref, "i", "<", 2.0 ** 53) == [2]
    assert found(store, ref, "i", "<=", 10 ** 50) == [0, 1, 2, 3] and found(store, ref, "i", "==", 1.5) == []
    assert found(store, ref, "i", "!=", 1.5) == [0, 1, 2, 3]


# Other details

def test_details_with_categories_can_be_read(store):
    frame = pl.DataFrame({"n": range(3), "c": pl.Series(["b", None, "a"], dtype=pl.Categorical)})
    ref = written(store, frame)
    assert [row["c"] for row in store.query(ref).rows] == ["b", None, "a"]
    assert [row["n"] for row in store.query(ref, order=[{"column": "c"}]).rows] == [2, 0, 1]
    assert found(store, ref, "c", "==", "b") == [0]


def test_a_detail_has_each_column_once(store):
    with pytest.raises(v.ValidationError) as error:
        written(store, pa.table([pa.array([1]), pa.array([2])], names=["a", "a"]))
    assert error.value.code == "invalid_spec" and files(store) == []


def test_a_page_beyond_any_row(store):
    ref = written(store, pl.DataFrame({"n": range(10)}))
    for offset in (2 ** 63, 10 ** 30):
        for order in ([], [{"column": "n"}]):
            page = store.query(ref, offset=offset, order=order)
            assert (page.rows, page.total, page.offset) == ((), 10, offset)


@pytest.mark.parametrize("engine", ["pandas", "polars"])
def test_a_group_has_one_zero(store, engine):
    keys = [-0.0, 0.0] * 50 + [1.5]
    frame = pl.DataFrame({"k": keys, "x": range(101)})
    left, right = (v.open_dataset(one.to_pandas() if engine == "pandas" else one) for one in (frame, frame[::-1]))
    for context, parts in ((None, None), (around(store), 5)):
        groups = v.match_records(left, right, v.MatchingConfig("group", ID), None, context=context,
                                 partitions=parts).handles
        for name in ("groups", "group_sums"):
            texts = [str(row["key.k"]) for batch in groups[name].iter_batches(None, 100) for row in batch.to_pylist()]
            assert texts == ["0.0", "1.5"], name


def test_a_csv_has_the_same_types_by_blocks(store, tmp_path):
    (tmp_path / "a.csv").write_text("id,n,m,t\n1,9007199254740993,1,a\n2,,2,\n")
    plain, blocks = (v.open_dataset(tmp_path / "a.csv", engine="polars", context=context)
                     for context in (None, around(store)))
    assert "streaming" in blocks.capabilities and plain.schema() == blocks.schema()
    assert plain.identity() == blocks.identity()
    for columns in (None, ["n"], ["m", "n"]):
        one, other = (pa.Table.from_batches(data.iter_batches(columns, 1)) for data in (plain, blocks))
        assert one.equals(other)


def test_content_is_told_with_the_values_of_pandas(store):
    """The keys of pandas are in nanoseconds: the text of a page finds its row."""
    moments = pd.to_datetime([1_600_000_000_123_456_789, 1_600_000_000_123_456_000])
    left, right = pd.DataFrame({"k": moments, "n": [1, 2]}), pd.DataFrame({"k": moments, "n": [5, 6]})
    left, right = v.open_dataset(left), v.open_dataset(right)
    pairs = v.match_records(left, right, v.MatchingConfig("key", ID), None)
    ref, = v.compare_content(left, right, pairs, None, STRICT, context=around(store)).artifacts
    assert ref.kind == content.DIFFERENCES
    for row in store.query(ref).rows:
        page = store.query(ref, filters=[{"column": "key.k", "operator": "==", "value": row["key.k"]}])
        assert [one["reference"] for one in page.rows] == [row["reference"]]
