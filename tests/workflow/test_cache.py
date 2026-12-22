"""Results are kept by what makes them: what changes recomputes only what depends on it."""

import pandas as pd
import pytest

from databroom import workflow as wf
from tests.workflow.graphs import edge, flow, operation, output, source
from tests.workflow.runs import BIG_CLIENTS, chain, files, records, totals, loans


def computed(result):
    """The nodes that had to be computed."""
    return sorted(node_id for node_id, node in result.nodes.items()
                  if not node.cached and not node_id.startswith("out"))


ALL = ["by_segment", "joined", "positive", "sClients", "sLoans", "unique"]


def test_a_second_run_computes_nothing(tmp_path):
    cache, inputs = wf.MemoryCache(), files(tmp_path)
    first = wf.run_workflow(totals(), inputs=inputs, cache=cache)
    second = wf.run_workflow(totals(), inputs=inputs, cache=cache)
    assert computed(first) == ALL and computed(second) == []
    assert records(second.data("out_totals"), "segment", "total") == records(first.data("out_totals"),
                                                                             "segment", "total")


def test_a_changed_file_recomputes_only_what_depends_on_it(tmp_path):
    cache, inputs = wf.MemoryCache(), files(tmp_path)
    wf.run_workflow(totals(), inputs=inputs, cache=cache)
    files(tmp_path, clients=BIG_CLIENTS)
    result = wf.run_workflow(totals(), inputs=inputs, cache=cache)
    assert computed(result) == ["by_segment", "joined", "sClients", "unique"]
    assert records(result.data("out_totals"), "segment", "total") == [("Private", 400), ("Public", 200)]


def test_a_changed_node_recomputes_only_its_descendants(tmp_path):
    cache, inputs = wf.MemoryCache(), files(tmp_path)
    wf.run_workflow(totals(), inputs=inputs, cache=cache)
    document = totals().document
    node = next(node for node in document["definition"]["nodes"] if node["id"] == "positive")
    node["config"]["kwargs"]["where"] = "balance > 150"
    result = wf.run_workflow(wf.parse_workflow(document), inputs=inputs, cache=cache)
    assert computed(result) == ["by_segment", "joined", "positive"]


def test_how_it_looks_changes_neither_the_digest_nor_the_cache(tmp_path):
    cache, inputs = wf.MemoryCache(), files(tmp_path)
    wf.run_workflow(totals(), inputs=inputs, cache=cache)
    document = totals().document
    document["presentation"] = {"positions": {"joined": {"x": 5, "y": 9}}, "viewport": {"x": 1, "y": 1, "zoom": 2}}
    document["name"] = "Another name"
    document["definition"]["nodes"][0]["label"] = "Loans of May"
    document["export_preferences"] = {"order_mode": "manual"}
    other = wf.parse_workflow(document)
    assert wf.semantic_digest(other) == wf.semantic_digest(totals())
    assert computed(wf.run_workflow(other, inputs=inputs, cache=cache)) == []


def test_the_digest_follows_what_is_computed():
    base = wf.semantic_digest(chain(operation("n", "filter_rows", where="balance > 1")))
    assert base != wf.semantic_digest(chain(operation("n", "filter_rows", where="balance > 2")))
    swapped = totals().document
    for link in swapped["definition"]["edges"]:
        if link["to"]["node"] == "joined":
            link["to"]["port"] = {"left": "right", "right": "left"}[link["to"]["port"]]
    assert wf.semantic_digest(wf.parse_workflow(swapped)) != wf.semantic_digest(totals())


@pytest.mark.parametrize("options", [{"engine": "polars"}, {"mode": "preview"}])
def test_engine_and_preview_results_are_kept_apart(tmp_path, options):
    cache, inputs = wf.MemoryCache(), loans(tmp_path)
    wf.run_workflow(chain(), inputs=inputs, engine="pandas", cache=cache)
    result = wf.run_workflow(chain(), inputs=inputs, **{"engine": "pandas", **options}, cache=cache)
    assert not result.nodes["s"].cached


def test_a_table_given_in_memory_is_never_taken_from_the_cache():
    cache = wf.MemoryCache()
    data = pd.DataFrame({"balance": [1, 2]})
    wf.run_workflow(chain(), inputs={"loans": data}, cache=cache)
    data.loc[0, "balance"] = 50
    result = wf.run_workflow(chain(), inputs={"loans": data}, cache=cache)
    assert not result.nodes["s"].cached and list(result.data("out")["balance"]) == [50, 2]


def test_a_cache_without_room_keeps_nothing(tmp_path):
    cache, inputs = wf.MemoryCache(max_bytes=0), loans(tmp_path)
    wf.run_workflow(chain(), inputs=inputs, cache=cache)
    assert not wf.run_workflow(chain(), inputs=inputs, cache=cache).nodes["s"].cached
    assert cache.size_bytes == 0


def test_a_small_cache_drops_the_least_recently_used():
    table = pd.DataFrame({"x": range(1000)})
    one = int(table["x"].to_numpy().nbytes)
    cache = wf.MemoryCache(max_bytes=2 * one)
    for key in ("a", "b"):
        cache._put(key, table.copy(), False)
    cache._get("a")
    cache._put("c", table.copy(), False)
    assert cache._get("b") is None and cache._get("a") is not None and cache._get("c") is not None
    assert cache.size_bytes == 2 * one
    cache.clear()
    assert cache._get("a") is None and cache.size_bytes == 0


def test_a_source_that_uses_your_own_functions_is_never_kept(tmp_path):
    from databroom.core import custom

    code = "import pandas as pd\n\n\ndef double(df: pd.DataFrame):\n    return df.assign(balance=df['balance'] * 2)\n"
    node = source("s", "loans")
    step = {"function": "custom_function", "kwargs": {"name": "double", "source": code, "params": {}}}
    node["config"]["definition"] = {"path": "loans.csv", "steps": [step]}
    workflow = flow([node, output("out")], [edge("s", "out")])
    files(tmp_path)
    cache = wf.MemoryCache()
    with custom.trusted():
        first = wf.run_workflow(workflow, base_dir=tmp_path, cache=cache)
    assert list(first.data("out")["balance"]) == [200, 400, 600]
    again = wf.run_workflow(workflow, base_dir=tmp_path, cache=cache)  # the code is not allowed here
    assert again.status == "failed" and not again.nodes["s"].cached
