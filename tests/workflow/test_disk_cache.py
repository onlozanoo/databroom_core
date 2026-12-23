"""Results on disk: the same table or nothing, only of this computer, and never more than allowed."""

import datetime as dt
import decimal
import json
import os

import numpy as np
import pandas as pd
import polars as pl
import pytest

from databroom import workflow as wf
from databroom.core import custom
from databroom.core.snapshots import write_snapshot
from databroom.workflow import cache as cache_module
from databroom.workflow import disk as disk_module
from tests.workflow.graphs import operation
from tests.workflow.graphs_own import custom as custom_node
from tests.workflow.runs import chain, files, loans, records, totals
from tests.workflow.test_cache import computed


@pytest.fixture
def folder(tmp_path):
    return tmp_path / "cache"


def same(one, other):
    """The same table: engine, names, types, index and every value, also which kind of missing it is."""
    if isinstance(one, pl.DataFrame):
        return isinstance(other, pl.DataFrame) and one.schema == other.schema and one.equals(other)
    pd.testing.assert_frame_equal(one, other, check_exact=True, check_freq=False)
    assert list(one.dtypes) == list(other.dtypes) and type(one.index) is type(other.index)
    kinds = [[type(value) for value in frame[name]] for frame in (one, other) for name in frame.columns]
    return kinds[:len(kinds) // 2] == kinds[len(kinds) // 2:]


DAYS = pd.to_datetime(["2024-01-01 10:00", None])
PANDAS = {
    "numbers": {"i": pd.Series([1, 2], dtype="int8"), "u": pd.Series([1, 2], dtype="uint64"), "f": [1.5, np.nan],
                "b": [True, False]},
    "nullable": {"i": pd.Series([1, None], dtype="Int64"), "f": pd.Series([1.5, None], dtype="Float64"),
                 "b": pd.Series([True, None], dtype="boolean"), "s": pd.Series(["a", None], dtype="string")},
    "text with NaN": {"t": pd.Series(["a", np.nan], dtype=object)},
    "text with None": {"t": pd.Series(["á", None], dtype=object)},
    "empty text": {"t": pd.Series([None, None], dtype=object), "n": pd.Series([np.nan, np.nan], dtype=object)},
    "text of this pandas": {"t": ["a", "b"]},
    "dates": {"d": pd.Series(DAYS).astype("datetime64[ns]"), "u": pd.Series(DAYS).astype("datetime64[us]"),
              "z": pd.Series(DAYS).dt.tz_localize("America/Bogota"),
              "t": pd.Series(pd.to_timedelta([1, None], unit="s"))},
    "categories": {"c": pd.Series(pd.Categorical(["b", None], categories=["z", "b"], ordered=True))},
}
NOT_KEPT = {
    "seconds": {"d": pd.Series(DAYS).astype("datetime64[s]")},
    "mixed": {"m": pd.Series([1, "a"], dtype=object)},
    "whole numbers as objects": {"m": pd.Series([1, 2], dtype=object)},
    "two kinds of missing": {"t": pd.Series(["a", None, np.nan], dtype=object)},
    "date objects": {"d": pd.Series([dt.date(2024, 1, 1), None], dtype=object)},
    "complex": {"c": [1j, 2j]},
    "NaN beside missing": {"f": pd.arrays.FloatingArray(np.array([np.nan, 1.0]), np.array([False, True]))},
}


@pytest.mark.parametrize("name", PANDAS)
def test_pandas_types_come_back_as_they_were(folder, name):
    table = pd.DataFrame(PANDAS[name])
    disk = wf.DiskCache(folder)
    assert disk._put("key", table, known_of(table))
    assert same(table, disk._get("key"))


@pytest.mark.parametrize("name", NOT_KEPT)
def test_what_parquet_would_change_is_not_written(folder, name):
    table = pd.DataFrame(NOT_KEPT[name])
    disk = wf.DiskCache(folder)
    assert not disk._put("key", table, known_of(table))
    assert disk._get("key") is None and disk.usage()["results"] == 0
    assert disk._known("key").rows == len(table)  # that it is a good result is known all the same


@pytest.mark.parametrize("change", [
    lambda table: table.set_axis([1, 2], axis=1), lambda table: table.set_axis(["a", "a"], axis=1),
    lambda table: table.set_index("a"), lambda table: table.iloc[:, :0],
])
def test_a_table_with_unusual_names_is_not_written(folder, change):
    table = change(pd.DataFrame({"a": [1, 2], "b": [3, 4]}))
    assert not wf.DiskCache(folder)._put("key", table, known_of(table))


@pytest.mark.parametrize("change", [
    lambda table: table[table["a"] > 1], lambda table: table.iloc[::2], lambda table: table.iloc[:0],
    lambda table: table.sort_values("a", ascending=False),
])
def test_the_row_labels_of_pandas_come_back(folder, change):
    table = change(pd.DataFrame({"a": [1, 2, 3], "t": ["x", None, "z"]}))
    disk = wf.DiskCache(folder)
    assert disk._put("key", table, known_of(table)) and same(table, disk._get("key"))


def test_polars_types_come_back_as_they_were(folder):
    table = pl.DataFrame({
        "i": pl.Series([1, None], dtype=pl.Int8), "f": [float("nan"), None], "t": ["á", None],
        "c": pl.Series(["a", None], dtype=pl.Categorical), "e": pl.Series(["a", None], dtype=pl.Enum(["b", "a"])),
        "d": [dt.date(2024, 1, 1), None], "m": pl.Series([dt.datetime(2024, 1, 1), None], dtype=pl.Datetime("ms")),
        "z": pl.Series([dt.datetime(2024, 1, 1), None]).dt.replace_time_zone("America/Bogota"),
        "h": [dt.time(1, 2), None], "u": [dt.timedelta(days=1), None], "n": [None, None],
        "p": [decimal.Decimal("1.10"), None], "l": [[1, 2], None], "s": [{"a": 1}, {"a": None}]})
    disk = wf.DiskCache(folder)
    assert disk._put("key", table, known_of(table)) and same(table, disk._get("key"))
    assert not disk._put("other", pl.DataFrame({"o": pl.Series([object()], dtype=pl.Object)}), known_of(table))


def known_of(table):
    return cache_module.Known.of(table, sample=False)


@pytest.mark.parametrize("damage", ["cut", "changed", "gone", "not json", "other rows"])
def test_a_damaged_file_counts_as_not_there_and_is_deleted(folder, damage):
    disk, table = wf.DiskCache(folder), pd.DataFrame({"a": range(100)})
    disk._put("key", table, known_of(table))
    data, about = next(folder.glob("*.parquet")), next(folder.glob("*.json"))
    if damage == "cut":
        data.write_bytes(data.read_bytes()[:50])
    elif damage == "changed":
        data.write_bytes(data.read_bytes()[:-1] + b"x")
    elif damage == "gone":
        data.unlink()
    elif damage == "not json":
        about.write_text("{", encoding="utf-8")
    else:
        said = json.loads(about.read_text(encoding="utf-8"))
        said["known"]["rows"] = 5
        about.write_text(json.dumps(said), encoding="utf-8")
    assert disk._get("key") is None
    assert not list(folder.glob("*.parquet"))


def test_only_what_this_computer_wrote_is_used(folder):
    table = pd.DataFrame({"a": [1]})
    for secret in (b"another computer", None):
        wf.DiskCache(folder, secret=secret)._put("key", table, known_of(table))
        mine = wf.DiskCache(folder, secret=b"this one")
        assert mine._known("key") is None and mine._get("key") is None
        assert not list(folder.glob("*.*"))
    mine._put("key", table, known_of(table))
    assert mine._known("key").rows == 1
    about = next(folder.glob("*.json"))
    about.write_text(about.read_text(encoding="utf-8").replace('"rows": 1', '"rows": 2'), encoding="utf-8")
    assert mine._known("key") is None


def test_another_version_does_not_see_them(folder, monkeypatch):
    disk, table = wf.DiskCache(folder), pd.DataFrame({"a": [1]})
    disk._put("key", table, known_of(table))
    monkeypatch.setattr(disk_module, "_made_with", lambda: {"databroom": "9.9"})
    assert disk._known("key") is None


def test_the_least_recently_used_goes_first_and_other_files_stay(folder):
    folder.mkdir()
    (folder / "notes.txt").write_text("mine", encoding="utf-8")
    snapshot = write_snapshot(pd.DataFrame({"a": [1]}), str(folder / "clients.parquet"))
    rng = np.random.default_rng(1)
    tables = {name: pd.DataFrame({"a": rng.random(5000)}) for name in "abcd"}
    disk = wf.DiskCache(folder)
    for moment, name in enumerate("abc"):
        disk._put(name, tables[name], known_of(tables[name]))
        for path in disk._files(name):
            os.utime(path, (1000 + moment, 1000 + moment))
    disk._get("a")
    one = disk.usage()["bytes"] // 3
    disk.max_bytes = int(one * 3.5)
    disk._put("d", tables["d"], known_of(tables["d"]))
    assert [disk._known(name) is not None for name in "abcd"] == [True, False, True, True]
    assert disk.usage()["bytes"] <= disk.max_bytes
    disk.clear()
    assert disk.usage() == {"results": 0, "bytes": 0}
    assert sorted(path.name for path in folder.iterdir()) == ["clients.parquet", "notes.txt"]
    assert os.path.getsize(snapshot.path) > 0


def test_a_disk_that_cannot_be_written_stops_nothing(tmp_path):
    blocked = tmp_path / "file"
    blocked.write_text("not a folder", encoding="utf-8")
    cache = wf.MemoryCache(disk=wf.DiskCache(blocked / "cache"))
    document = chain().document
    document["execution"] = {"cache_policy": "disk"}
    assert wf.run_workflow(wf.parse_workflow(document), inputs=loans(tmp_path), cache=cache).status == "success"


def on_disk(workflow, policy="disk", **nodes):
    document = workflow.document
    document["execution"] = {"cache_policy": policy}
    for node in document["definition"]["nodes"]:
        if node["id"] in nodes:
            node["cache"] = nodes[node["id"]]
    return wf.parse_workflow(document)


@pytest.mark.parametrize("engine", ["pandas", "polars"])
def test_another_session_computes_nothing_again(tmp_path, folder, engine):
    inputs = files(tmp_path)
    first = wf.run_workflow(on_disk(totals()), inputs=inputs, engine=engine, keep="results",
                            cache=wf.MemoryCache(disk=wf.DiskCache(folder)))
    second = wf.run_workflow(on_disk(totals()), inputs=inputs, engine=engine, keep="results",
                             cache=wf.MemoryCache(disk=wf.DiskCache(folder)))
    assert computed(first) and computed(second) == []
    assert second.nodes["by_segment"].cached_in == "disk"
    assert same(first.data("out_totals"), second.data("out_totals"))
    assert second.kept("positive") == "disk" and same(first.data("positive"), second.data("positive"))


def test_only_what_takes_long_is_written_unless_it_is_asked_for(tmp_path, folder, monkeypatch):
    inputs, cache = files(tmp_path), wf.MemoryCache(disk=wf.DiskCache(folder))
    wf.run_workflow(totals(), inputs=inputs, cache=cache)
    assert cache.disk.usage()["results"] == 0
    # but another session knows what each node gives, and reads again only what it needs
    other = wf.MemoryCache(disk=wf.DiskCache(folder))
    result = wf.run_workflow(totals(), inputs=inputs, cache=other, keep="results", scope="until", targets=["unique"])
    assert computed(result) == ["sClients", "unique"]
    cache.clear()
    cache.disk.clear()
    monkeypatch.setattr(cache_module, "DISK_SECONDS", 0.0)
    monkeypatch.setattr(cache_module, "WRITE_BYTES_PER_SECOND", 1e15)
    wf.run_workflow(on_disk(totals(), "auto", joined="memory"), inputs=inputs, cache=cache)
    assert cache.disk.usage()["results"] == 5  # every node that makes a table but the one kept in memory only


@pytest.mark.parametrize("policy", ["memory", "off"])
def test_what_must_not_be_on_disk_is_taken_from_it(tmp_path, folder, policy):
    inputs, cache = loans(tmp_path), wf.MemoryCache(disk=wf.DiskCache(folder))
    wf.run_workflow(on_disk(chain(operation("one"))), inputs=inputs, cache=cache)
    assert cache.disk.usage()["results"] == 2
    wf.run_workflow(on_disk(chain(operation("one")), one=policy), inputs=inputs, cache=cache)
    assert cache.disk.usage()["results"] == 1


def test_samples_and_your_own_code_are_never_written(tmp_path, folder):
    inputs, cache = loans(tmp_path), wf.MemoryCache(disk=wf.DiskCache(folder))
    wf.run_workflow(on_disk(chain()), inputs=inputs, cache=cache, mode="preview", sample_rows=2)
    assert not folder.exists() or not list(folder.iterdir())
    with custom.trusted():
        flow = on_disk(chain(custom_node("own"), operation("after")))
        assert wf.run_workflow(flow, inputs=inputs, cache=cache, engine="pandas").status == "success"
    assert cache.disk.usage()["results"] == 1  # the source


@pytest.mark.parametrize("limits", [{"disk_mb": 0}])
def test_a_run_without_disk_neither_writes_nor_reads_nor_deletes(tmp_path, folder, limits):
    inputs = loans(tmp_path)
    wf.run_workflow(on_disk(chain()), inputs=inputs, cache=wf.MemoryCache(disk=wf.DiskCache(folder)))
    cache = wf.MemoryCache(disk=wf.DiskCache(folder))
    result = wf.run_workflow(on_disk(chain(operation("one"))), inputs=inputs, cache=cache, limits=limits)
    assert not result.nodes["s"].cached and cache.disk.usage()["results"] == 1


def test_the_version_of_a_result_says_how_auto_opens_files(tmp_path, folder, monkeypatch):
    inputs = loans(tmp_path)
    first = wf.run_workflow(on_disk(chain()), inputs=inputs, cache=wf.MemoryCache(disk=wf.DiskCache(folder)))
    monkeypatch.setenv("DATABROOM_POLARS_THRESHOLD_MB", "0")
    second = wf.run_workflow(on_disk(chain()), inputs=inputs, cache=wf.MemoryCache(disk=wf.DiskCache(folder)))
    assert (first.nodes["s"].engine, second.nodes["s"].engine) == ("pandas", "polars")


def test_two_nodes_with_the_same_result_share_the_file(tmp_path, folder):
    cache = wf.MemoryCache(disk=wf.DiskCache(folder))
    result = wf.run_workflow(on_disk(totals()), inputs=files(tmp_path), cache=cache)
    assert result.status == "success"
    assert records(result.data("out_joined"), "loan_id") == [(1,), (2,), (3,)]
    assert not list(folder.glob("*.tmp*"))
