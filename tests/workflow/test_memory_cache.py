"""What stays in memory, what goes first when there is no room, and that a result that left is still a good one."""

import pandas as pd
import polars as pl
import pytest

from databroom import workflow as wf
from databroom.core import memory
from databroom.workflow import cache as cache_module
from tests.workflow.graphs import operation
from tests.workflow.runs import chain, files, loans, records, totals
from tests.workflow.test_cache import ALL, computed

MB = 2**20


def table(rows=1000, start=0):
    return pd.DataFrame({"x": range(start, start + rows)})


SIZE = table()["x"].to_numpy().nbytes


def test_a_result_that_left_is_still_known_and_only_a_change_makes_it_unknown(tmp_path):
    cache, inputs = wf.MemoryCache(max_bytes=0), files(tmp_path)
    wf.run_workflow(totals(), inputs=inputs, cache=cache, keep="results")
    again = wf.run_workflow(totals(), inputs=inputs, cache=cache, scope="until", targets=["joined"], keep="results")
    # nothing was kept, so what "joined" is made of had to be computed again
    assert "joined" in computed(again) and cache.size_bytes == 0
    known = wf.run_workflow(totals(), inputs=inputs, cache=cache, keep="results").nodes
    assert known["joined"].rows == 3 and [column["name"] for column in known["joined"].columns] == [
        "loan_id", "client_id", "balance", "segment"]
    changed = files(tmp_path, clients="client_id,segment\n10,Other\n20,Other\n")
    after = wf.run_workflow(totals(), inputs=changed, cache=cache, keep="results")
    assert records(after.data("out_totals"), "segment", "total") == [("Other", 600)]


def test_what_nothing_needs_is_not_computed_again(tmp_path):
    """The source left the memory, but what was made from it is there."""
    cache, inputs = wf.MemoryCache(), loans(tmp_path)
    flow = chain(operation("one"), operation("two", "filter_rows", where="balance > 100"))
    first = wf.run_workflow(flow, inputs=inputs, cache=cache, keep="results")
    for key in [key for key, entry in cache._entries.items() if entry.known.rows == 3]:
        cache._drop(key)
    second = wf.run_workflow(flow, inputs=inputs, cache=cache, keep="results")
    assert computed(second) == []
    assert second.kept("s") is None and second.kept("two") == second.kept("out") == "result"
    assert second.nodes["s"].cached and second.nodes["s"].cached_in is None and second.nodes["s"].rows == 3
    assert list(second.data("out")["balance"]) == list(first.data("out")["balance"]) == [200, 300]


def test_only_what_is_needed_is_computed_again(tmp_path):
    cache, inputs = wf.MemoryCache(), files(tmp_path)
    wf.run_workflow(totals(), inputs=inputs, cache=cache, keep="results")
    cache.clear()
    assert computed(wf.run_workflow(totals(), inputs=inputs, cache=cache, keep="results")) == ALL
    document = totals().document
    node = next(node for node in document["definition"]["nodes"] if node["id"] == "by_segment")
    node["config"]["kwargs"]["aggs"][0]["func"] = "max"
    keys = {key for key, entry in cache._entries.items() if "segment" not in [c["name"] for c in entry.known.columns]}
    for key in keys:  # the loans and what comes from them alone
        cache._drop(key)
    result = wf.run_workflow(wf.parse_workflow(document), inputs=inputs, cache=cache, keep="results")
    assert computed(result) == ["by_segment"]


def test_the_rows_of_a_result_that_left_say_so(tmp_path):
    result = wf.run_workflow(totals(), inputs=files(tmp_path), cache=wf.MemoryCache(max_bytes=0), keep="results")
    assert result.kept("joined") == "result"  # the end of a branch
    assert result.kept("positive") is None
    with pytest.raises(wf.WorkflowError) as error:
        result.data("positive")
    assert (error.value.code, error.value.node_id) == ("not_kept", "positive")
    everything = wf.run_workflow(totals(), inputs=files(tmp_path), cache=wf.MemoryCache(max_bytes=0))
    assert {everything.kept(name) for name in everything.nodes} == {"result"} and len(everything.data("positive")) == 3


def test_without_a_cache_what_was_released_is_gone(tmp_path):
    result = wf.run_workflow(totals(), inputs=files(tmp_path), keep="results", scope="until", targets=["joined"])
    assert result.kept("joined") == "result" and result.kept("sLoans") is None


def test_what_a_failed_node_got_is_kept_to_look_at(tmp_path):
    flow = chain(operation("one"), operation("two", "sort_rows", by=["gone"]))
    result = wf.run_workflow(flow, inputs=loans(tmp_path), keep="results")
    assert result.status == "failed" and len(result.data("one")) == 3 and result.kept("two") is None
    with pytest.raises(wf.WorkflowError) as error:
        result.data("two")
    assert error.value.code == "no_data"


def test_keep_is_checked(tmp_path):
    with pytest.raises(wf.WorkflowError) as error:
        wf.run_workflow(chain(), inputs=loans(tmp_path), keep="some")
    assert error.value.code == "invalid_request"


def test_shared_columns_count_once():
    whole = pl.DataFrame({"a": range(10_000), "b": range(10_000)})
    cache = wf.MemoryCache()
    cache._put("whole", whole, False)
    before = cache.size_bytes
    cache._put("part", whole.with_columns(c=pl.lit(1, dtype=pl.Int8)), False)
    assert before <= cache.size_bytes < before + 20_000 + 1000
    cache._drop("whole")
    assert cache.size_bytes >= before - 1000  # "part" still holds the columns
    cache._drop("part")
    assert cache.size_bytes == 0


def test_the_cheapest_to_have_again_goes_first():
    cache = wf.MemoryCache(max_bytes=2 * SIZE)
    cache._put("slow", table(), False, seconds=9.0)
    cache._put("quick", table(start=1), False, seconds=0.01)
    cache._get("quick")  # used later, but it costs nothing to compute
    cache._put("new", table(start=2), False, seconds=1.0)
    assert cache._where("slow") == "memory" and cache._where("quick") is None and cache._where("new") == "memory"
    assert cache._known("quick").rows == 1000


def test_what_is_not_used_any_more_goes_in_the_end():
    cache = wf.MemoryCache(max_bytes=2 * SIZE)
    cache._put("old", table(), False, seconds=3.0)
    for number in range(20):
        cache._put(f"n{number}", table(start=number), False, seconds=1.0)
        cache._get(f"n{number}")
    assert cache._where("old") is None


def test_a_lower_limit_can_be_applied_at_once(tmp_path):
    cache = wf.MemoryCache(disk=wf.DiskCache(tmp_path / "kept"))
    for number in range(3):
        cache._put(f"n{number}", table(start=number), False, seconds=1.0 + number, policy="disk")
    cache.max_bytes, cache.disk.max_bytes = SIZE, 0
    cache.shrink()
    assert 0 < cache.size_bytes <= SIZE and cache._where("n2") == "memory"
    assert cache.disk.usage()["results"] == 0
    wf.MemoryCache().shrink()  # without a disk


def test_the_limit_in_force_is_that_of_the_run(tmp_path):
    cache, inputs = wf.MemoryCache(), files(tmp_path)
    wf.run_workflow(totals(), inputs=inputs, cache=cache)
    assert cache.size_bytes > 0
    wf.run_workflow(chain(), inputs=loans(tmp_path), cache=cache, limits={"memory_mb": 0})
    assert cache.size_bytes == 0
    wf.run_workflow(totals(), inputs=inputs, cache=cache, default_limits={"memory_mb": 1})
    assert 0 < cache.size_bytes <= MB


def test_little_free_memory_makes_room(monkeypatch):
    monkeypatch.setattr(cache_module, "SMALL_BYTES", 0)
    cache = wf.MemoryCache()
    for name in "abc":
        cache._put(name, table(start=ord(name)), False)
    monkeypatch.setattr(memory, "available_memory", lambda: cache_module.RESERVE_BYTES - SIZE)
    cache._put("d", table(start=500), False)
    assert cache.size_bytes == 3 * SIZE and cache._where("a") is None and cache._where("d") == "memory"
    monkeypatch.setattr(memory, "available_memory", lambda: None)  # not known: only the limit counts
    cache._put("e", table(start=600), False)
    assert cache.size_bytes == 4 * SIZE


def test_a_small_cache_is_left_alone_when_memory_is_short(monkeypatch):
    monkeypatch.setattr(memory, "available_memory", lambda: 0)
    cache = wf.MemoryCache()
    cache._put("a", table(), False)
    assert cache._where("a") == "memory"


def test_off_is_computed_every_time_and_so_is_what_comes_from_it(tmp_path):
    cache, inputs = wf.MemoryCache(), loans(tmp_path)
    document = chain(operation("one"), operation("two")).document
    document["definition"]["nodes"][1]["cache"] = "off"
    flow = wf.parse_workflow(document)
    wf.run_workflow(flow, inputs=inputs, cache=cache)
    assert computed(wf.run_workflow(flow, inputs=inputs, cache=cache)) == ["one", "two"]


def test_a_file_that_changes_before_it_is_read_again_is_not_mistaken_for_the_first(tmp_path):
    """The source is known, its rows are gone, and the file is another when they are needed."""
    from databroom.workflow import executor

    cache, inputs = wf.MemoryCache(), loans(tmp_path)
    wf.run_workflow(chain(), inputs=inputs, cache=cache, keep="results")
    for key in list(cache._entries):
        cache._drop(key)
    real, asked = executor.source_key, []

    def then_changed(*args):
        key = real(*args)
        if not asked:
            files(tmp_path, loans="loan_id,client_id,balance\n9,9,9\n")
        asked.append(key)
        return key

    patch = pytest.MonkeyPatch()
    patch.setattr(executor, "source_key", then_changed)
    try:
        result = wf.run_workflow(chain(), inputs=inputs, cache=cache, keep="results")
    finally:
        patch.undo()
    assert result.status == "failed" and "changed" in result.nodes["s"].message
    assert list(wf.run_workflow(chain(), inputs=inputs, cache=cache).data("out")["balance"]) == [9]


def test_free_memory_is_told_on_this_computer():
    from importlib import reload

    fresh = reload(memory)
    found = fresh.available_memory()
    assert found is None or 2**20 < found < 2**50
