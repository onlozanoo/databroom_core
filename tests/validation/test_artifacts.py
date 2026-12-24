"""Details on the disk, read by pages (stage V05)."""

import datetime as dt
import json
import os
import shutil
import threading
from decimal import Decimal
from types import SimpleNamespace

import numpy as np
import pandas as pd
import polars as pl
import pyarrow as pa
import pytest

from databroom import validation as v
from databroom.validation import artifacts

NAN, INF = float("nan"), float("inf")


@pytest.fixture
def store(tmp_path):
    return v.ArtifactStore(tmp_path / "details", min_free_bytes=0)


def files(store):
    return sorted(path.relative_to(store._root).as_posix() for path in store._root.rglob("*") if path.is_file())


def numbers(rows, step=700):
    for start in range(0, rows, step):
        place = np.arange(start, min(start + step, rows))
        yield pl.DataFrame({"n": place, "half": place / 2, "even": place % 2 == 0,
                            "name": [f"row {one}" for one in place]})


def ask(store, ref, *filters, order=(), offset=0, limit=1000):
    page = store.query(ref, filters=[dict(zip(("column", "operator", "value"), one)) for one in filters],
                       order=[{"column": one.lstrip("-"), "descending": one.startswith("-")} for one in order],
                       offset=offset, limit=limit)
    return page.total, [row.get("n", next(iter(row.values()))) for row in page.rows]


def code(work):
    with pytest.raises(v.ValidationError) as error:
        work()
    return error.value.code


def test_artifact_paging(store, monkeypatch):
    monkeypatch.setattr(artifacts, "ROW_GROUP_ROWS", 1000)
    ref = store.write_batches("content.differences", numbers(5000), run_id="run 1")
    assert (ref.row_count, ref.detail_state, ref.format) == (5000, "temporary", "parquet")
    page = store.query(ref, offset=400)
    assert (len(page.rows), page.total, page.offset, page.limit) == (200, 5000, 400, 200)
    assert dict(page.rows[0]) == {"n": 400, "half": 200.0, "even": True, "name": "row 400"}
    json.dumps(page.to_dict(), allow_nan=False)
    assert [row["n"] for row in store.query(ref, offset=2950, limit=100).rows] == list(range(2950, 3050))
    assert ask(store, ref, offset=4990) == (5000, list(range(4990, 5000)))
    assert ask(store, ref, offset=9000) == (5000, [])
    assert code(lambda: store.query(ref, limit=1001)) == code(lambda: store.query(ref, offset=-1)) == "invalid_spec"
    monkeypatch.setattr(artifacts.pq.ParquetFile, "read", None)  # it is never read whole


@pytest.mark.parametrize("offset, limit", [(0, 10), (995, 10), (1500, 1000), (2490, 50), (2600, 5)])
def test_filters_and_order(store, monkeypatch, offset, limit):
    monkeypatch.setattr(artifacts, "ROW_GROUP_ROWS", 512)
    ref = store.write_batches("x", numbers(5000), run_id="r")
    even = list(range(0, 5000, 2))
    assert ask(store, ref, ("even", "==", True), offset=offset, limit=limit) == (2500, even[offset:offset + limit])
    assert ask(store, ref, ("even", "==", True), order=["-n"], offset=offset, limit=limit) == \
        (2500, even[::-1][offset:offset + limit])
    # what is equal in the order stays as it was written, so no row is in two pages
    both = [*range(1, 5000, 2), *even]
    assert ask(store, ref, order=["even"], offset=offset, limit=limit) == (5000, both[offset:offset + limit])


KINDS = pl.DataFrame({
    "n": pl.Series([0, 1, 2, None], dtype=pl.UInt64), "small": pl.Series([-128, 0, 127, None], dtype=pl.Int8),
    "x": [1.5, NAN, INF, None], "d": pl.Series([Decimal("1.10"), Decimal("1.11"), Decimal("-3"), None]),
    "text": ["a.b", "A", "", None], "day": [dt.date(2020, 1, 1), dt.date(2021, 1, 1), dt.date(1, 1, 1), None],
    "at": [dt.datetime(2020, 1, 1, 3, 0, 0, 5), dt.datetime(2021, 1, 1), dt.datetime(1960, 1, 1), None],
    "zoned": pl.Series([dt.datetime(2020, 1, 1, 3), dt.datetime(2021, 1, 1), dt.datetime(1960, 1, 1), None]
                       ).dt.replace_time_zone("UTC"),
    "hour": [dt.time(1, 2, 3, 4), dt.time(0), dt.time(23, 59, 59), None],
    "long": [dt.timedelta(seconds=-1, milliseconds=-500), dt.timedelta(0), dt.timedelta(days=2), None],
    "raw": [b"\x00\xff", b"", b"a", None], "items": [[1, None], [], [3], None], "none": [None] * 4})


@pytest.mark.parametrize("column, operator, value, expected", [
    ("n", ">", -1, [0, 1, 2]), ("n", "<", -1, []), ("n", "!=", -1, [0, 1, 2, None]), ("n", "<", 2 ** 70, [0, 1, 2]),
    ("n", "<=", 10 ** 60, [0, 1, 2]), ("n", "==", 1.0, [1]), ("n", "==", 1.5, []), ("n", ">", .5, [1, 2]),
    ("n", "in", [0, 2, 10 ** 30], [0, 2]), ("n", "in", [], []), ("n", "is_null", None, [None]),
    ("n", "not_null", None, [0, 1, 2]), ("n", "!=", 1, [0, 2, None]), ("n", "<", INF, [0, 1, 2]), ("n", "==", NAN, []),
    ("small", "<", 128, [0, 1, 2]), ("small", ">=", 127, [2]), ("small", "==", 300, []),
    ("x", ">", 1, [0, 1, 2]), ("x", "==", INF, [2]), ("x", "<=", 1.5, [0]),
    ("d", "==", "1.1", [0]), ("d", "<", 1.105, [0, 2]), ("d", "==", "1.105", []), ("d", ">=", "1.1100", [1]),
    ("text", "contains", ".", [0]), ("text", "contains", "", [0, 1, 2]), ("text", "==", "", [2]),
    ("text", "in", ["a.b", "A"], [0, 1]),
    ("day", ">=", "2020-01-01", [0, 1]), ("at", "==", "2020-01-01T03:00:00.000005", [0]), ("at", "<", "2000-01-01",
                                                                                           [2]),
    ("zoned", "==", "2020-01-01T04:00:00+01:00", [0]), ("zoned", ">", "2020-01-01T03:00:00Z", [1]),
    ("zoned", ">=", "2020-01-01T03:00:00", [0, 1]), ("hour", "<=", "01:02:03.000004", [0, 1]), ("long", "<", 0, [0]),
    ("long", "==", -1.5, [0]), ("items", "is_null", None, [None]), ("items", "not_null", None, [0, 1, 2]),
    ("none", "is_null", None, [0, 1, 2, None])])
def test_filters_by_type(store, column, operator, value, expected):
    ref = store.write_batches("x", [KINDS], run_id="r")
    given = (column, operator) if value is None else (column, operator, value)
    assert ask(store, ref, given) == (len(expected), expected)


def test_cells_are_json(store):
    ref = store.write_batches("x", [KINDS], run_id="r")
    rows = [dict(row) for row in v.QueryPage.from_dict(json.loads(json.dumps(store.query(ref).to_dict()))).rows]
    assert rows[0] == {
        "n": 0, "small": -128, "x": 1.5, "d": "1.10", "text": "a.b", "day": "2020-01-01",
        "at": "2020-01-01T03:00:00.000005", "zoned": "2020-01-01T03:00:00", "hour": "01:02:03.000004", "long": "-1.5 s",
        "raw": "00ff", "items": "[1, null]", "none": None}
    assert rows[2]["day"] == "0001-01-01" and rows[2]["x"] == INF and rows[1]["x"] != rows[1]["x"]
    assert set(rows[3].values()) == {None}


@pytest.mark.parametrize("filters, order", [
    ([{"column": "no", "operator": "==", "value": 1}], []), ([{"column": "n", "operator": "like", "value": 1}], []),
    ([{"column": "n", "operator": "==", "value": "1"}], []), ([{"column": "n", "operator": "==", "value": True}], []),
    ([{"column": "n", "operator": "==", "value": None}], []), ([{"column": "text", "operator": "<", "value": 1}], []),
    ([{"column": "n", "operator": "contains", "value": "1"}], []), ([{"column": "n", "operator": "in", "value": 1}],
                                                                    []),
    ([{"column": "text", "operator": "in", "value": "ab"}], []), ([{"column": "n"}], []), (["n = 1"], []), ("n", []),
    ([{"column": "n", "operator": "is_null", "value": 1}], []), ([{"column": "n", "operator": "==", "sql": 1}], []),
    ([{"column": "day", "operator": "==", "value": "yesterday"}], []),
    ([{"column": "at", "operator": "==", "value": "2020-01-01T00:00:00Z"}], []),
    ([{"column": "raw", "operator": "==", "value": "a"}], []), ([{"column": "items", "operator": "==", "value": [1]}],
                                                                []),
    ([{"column": "d", "operator": "==", "value": "much"}], []), ([{"column": "d", "operator": "==", "value": "nan"}],
                                                                 []),
    ([{"column": "long", "operator": "<", "value": "much"}], []),
    ([], [{"column": "no"}]), ([], ["n"]), ([], [{"column": "n", "descending": 1}]), ([], [{"column": "items"}]),
    ([], [{"column": "n"}, {"column": "n"}])])
def test_what_cannot_be_asked_is_refused(store, filters, order):
    ref = store.write_batches("x", [KINDS], run_id="r")
    assert code(lambda: store.query(ref, filters=filters, order=order)) == "invalid_spec"


def test_missing_values_go_last(store):
    ref = store.write_batches("x", [KINDS], run_id="r")
    assert ask(store, ref, order=["n"])[1] == [0, 1, 2, None] and ask(store, ref, order=["-n"])[1] == [2, 1, 0, None]
    assert ask(store, ref, order=["none", "-n"])[1] == [2, 1, 0, None]


def test_cancel_and_disk(store, monkeypatch):
    before = store.write_batches("x", numbers(100), run_id="r")
    kept, used = files(store), store.used_bytes
    assert used == sum(os.path.getsize(store._root / name) for name in kept)
    calls = []

    def stop():
        calls.append(1)
        return len(calls) > 3
    assert code(lambda: store.write_batches("x", numbers(10 ** 6), run_id="r",
                                            cancel=v.CancelToken(stop))) == "cancelled"
    assert (files(store), store.used_bytes) == (kept, used)

    def broken():
        yield from numbers(1000)
        raise RuntimeError("the source failed")
    with pytest.raises(RuntimeError):
        store.write_batches("x", broken(), run_id="r")
    assert (files(store), store.used_bytes) == (kept, used)
    small = v.ArtifactStore(store._root, disk_bytes=used + 1000, min_free_bytes=0)
    assert code(lambda: small.write_batches("x", numbers(200_000), run_id="r")) == "resource_exhausted"
    assert (files(store), small.used_bytes) == (kept, used)
    monkeypatch.setattr(artifacts.shutil, "disk_usage", lambda _: SimpleNamespace(free=10 ** 6))
    full = v.ArtifactStore(store._root)
    for work in (lambda: full.write_batches("x", numbers(10), run_id="r"),
                 lambda: full.scratch().array(10, np.int64, 0)):
        assert code(work) == "resource_exhausted"
    monkeypatch.undo()
    monkeypatch.setattr(artifacts.pq.ParquetWriter, "write_table", lambda *_, **__: (_ for _ in ()).throw(OSError(28,
                                                                                                                  "")))
    assert code(lambda: store.write_batches("x", numbers(10), run_id="r")) == "resource_exhausted"
    monkeypatch.undo()
    assert files(store) == kept and ask(store, before)[0] == 100  # what was there can still be read


def test_evict_only_cache(store):
    first, second, other = (store.write_batches("x", numbers(100), run_id=run) for run in ("a", "a", "b"))
    kept = store.persist(first)
    assert kept.detail_state == "persisted" and kept.id == first.id and store.persist(kept) == kept
    assert store.evict(run_id="a") == (second.id,)
    assert ask(store, other)[0] == 100
    assert store.evict() == (other.id,) and store.evict() == ()
    # the reference of before, that a result has, finds it where it is now
    assert ask(store, kept)[0] == ask(store, first)[0] == 100 and store.refresh(first) == kept
    gone = store.refresh(second)
    assert (gone.detail_state, gone.locator, gone.row_count) == ("evicted", None, 100)
    assert code(lambda: store.query(second)) == code(lambda: store.query(gone)) == code(
        lambda: store.persist(second)) == "missing_state"
    assert store.used_bytes == os.path.getsize(store._root / kept.locator)
    assert v.ArtifactStore(store._root).used_bytes == store.used_bytes  # another session finds it
    assert store.evict(cache_only=False) == (first.id,) and store.used_bytes == 0 and files(store) == []


def test_only_its_own_files_are_deleted(store, tmp_path):
    ref = store.write_batches("x", numbers(10), run_id="r")
    folder = (store._root / ref.locator).parent
    others = [store._root / "mine.parquet", folder / "mine.parquet", store._root / "cache" / "notes" / "a.parquet",
              store._root / "staging" / "notes" / "a.txt"]
    for path in others:
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text("mine")
        os.utime(path, (0, 0))
        os.utime(path.parent, (0, 0))
    v.ArtifactStore(store._root).evict(cache_only=False)
    assert all(path.exists() for path in others)


def test_working_files_of_a_program_that_ended(store):
    old = store.scratch(v.ResourceBudget(1))
    old.stream().write(pl.DataFrame({"a": [1]}))
    folder = old._folder
    v.ArtifactStore(store._root)
    assert folder.exists()  # it can be of another program that is working now
    for stream in old._streams:
        stream.close()
    os.utime(folder, (0, 0))
    v.ArtifactStore(store._root)
    assert not folder.exists()


@pytest.mark.parametrize("locator", ["../secret.parquet", "cache/../../x.parquet", "C:/x.parquet", "/etc/x",
                                     "cache/0123456789abcdef/x-0123456789ab.parquet/..", "evidence/x"])
def test_a_reference_does_not_say_what_to_open(store, locator):
    ref = v.ArtifactRef("x-0123456789ab", "x", "parquet", 1, "temporary", locator)
    assert code(lambda: store.query(ref)) == code(lambda: store.persist(ref)) == "invalid_spec"
    other = store.write_batches("x", numbers(3), run_id="r")
    assert code(lambda: store.query(v.ArtifactRef("y", "x", "parquet", 3, "temporary",
                                                  other.locator))) == "invalid_spec"


def test_documents_of_references(store):
    ref = store.write_batches("matching.missing", numbers(3), run_id="../../ñ?*:")
    assert v.ArtifactRef.from_dict(json.loads(json.dumps(ref.to_dict()))) == ref
    omitted = store.omitted("x", 7)
    assert (omitted.detail_state, omitted.locator, store.refresh(omitted)) == ("omitted", None, omitted)
    assert code(lambda: store.query(omitted)) == "missing_state"
    for kind in ("", "../x", "A", "x-y", None):
        assert code(lambda: store.write_batches(kind, [], run_id="r")) == "invalid_spec"
    for run in ("", None, 3):
        assert code(lambda: store.write_batches("x", [], run_id=run)) == "invalid_spec"
    assert code(lambda: v.ExecutionContext(artifact_store=store)) == "invalid_spec"
    with pytest.raises(v.ValidationError):
        v.ArtifactStore(store._root / ref.locator)


def test_blocks_of_any_kind(store):
    table = pa.table({"a": [1, 2]})
    ref = store.write_batches("x", [table, table.to_batches()[0], pl.from_arrow(table)], run_id="r")
    assert ask(store, ref) == (6, [1, 2] * 3)
    assert ask(store, store.write_batches("x", [], run_id="r")) == (0, [])
    assert ask(store, store.write_batches("x", [table.slice(0, 0)], run_id="r"), ("a", ">", 1), order=["a"]) == (0, [])
    assert code(lambda: store.write_batches("x", [table, pa.table({"b": [1]})], run_id="r")) == "invalid_spec"
    data = store.dataset(ref)
    assert data.row_count() == 6 and "streaming" in data.capabilities


def test_several_threads(store):
    found = []

    def work(run):
        for _ in range(5):
            found.append(store.write_batches("x", numbers(2000), run_id=run))
    threads = [threading.Thread(target=work, args=(f"r{at}",)) for at in range(4)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    assert len({ref.id for ref in found}) == 20 and all(ask(store, ref)[0] == 2000 for ref in found)
    assert store.used_bytes == sum(os.path.getsize(store._root / name) for name in files(store))


def test_a_csv_is_read_by_blocks(store, tmp_path, monkeypatch):
    path = tmp_path / "data.csv"
    frame = pd.DataFrame({"id": range(3000), "x": np.arange(3000) / 7, "t": ["ñ", None, "z"] * 1000,
                          "day": ["2020-01-01"] * 3000})
    frame.to_csv(path, index=False)
    context = v.ExecutionContext(artifact_store=store, run_id="r")
    loaded = v.open_dataset(path, engine="polars")
    data = v.open_dataset(path, engine="polars", context=context)
    assert "streaming" in data.capabilities and "in_memory" in loaded.capabilities
    assert data.schema() == loaded.schema() and data.identity() == loaded.identity() and data.row_count() == 3000
    assert pa.Table.from_batches(data.iter_batches(None, 500)) == pa.Table.from_batches(loaded.iter_batches(None, 500))
    options = {"sep": ";", "header": None}
    (tmp_path / "other.csv").write_text("1;a\n2;b\n")
    other = [v.open_dataset(tmp_path / "other.csv", engine="polars", context=one, read_options=options)
             for one in (context, None)]
    assert other[0].schema() == other[1].schema() and other[0].identity() == other[1].identity()
    assert "streaming" in other[0].capabilities and other[0].row_count() == 2
    # what cannot be read that way is loaded
    (tmp_path / "latin.csv").write_bytes("a\nñ\n".encode("latin-1"))
    assert "in_memory" in v.open_dataset(tmp_path / "latin.csv", engine="polars", context=context).capabilities
    assert "in_memory" in v.open_dataset(path, engine="pandas", context=context).capabilities
    assert not [name for name in files(store) if name.startswith("staging")]
    small = v.ExecutionContext(artifact_store=store, run_id="r", budget=v.ResourceBudget(disk_bytes=10))
    assert code(lambda: v.open_dataset(path, engine="polars", context=small)) == "resource_exhausted"


def test_the_store_leaves_no_working_files(store):
    with store.scratch() as scratch:
        array = scratch.array(1000, np.int64, -1)
        stream = scratch.stream()
        stream.write(pl.DataFrame({"a": range(10)}))
        assert array.sum() == -1000 and store.used_bytes == 8000  # the few rows of the other one are in memory
        assert [len(batch) for batch in stream] == [10] == [len(batch) for batch in stream]
        assert list(scratch.stream()) == []
    assert files(store) == [] and store.used_bytes == 0
    shutil.rmtree(store._root)
    assert store.write_batches("x", numbers(3), run_id="r").row_count == 3
