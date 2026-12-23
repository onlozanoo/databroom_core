"""The engine of each node: which setting wins, what is converted and what identifies a result."""

import io

import pandas as pd
import polars as pl
import pytest

from databroom import workflow as wf
from tests.workflow.graphs import codes, concat, edge, flow, operation, output, source
from tests.workflow.runs import CLIENTS, LOANS, chain, files, loans, records, statuses, totals

STEP = operation("big", "filter_rows", where="balance > 100")


def with_engines(workflow, own=None, **nodes):
    """``workflow`` with an engine for it (``own``) and for some of its nodes."""
    document = workflow.document
    if own is not None:
        document["execution"] = {"engine": own}
    for node in document["definition"]["nodes"]:
        if node["id"] in nodes:
            node["config"]["engine"] = nodes[node["id"]]
    return wf.parse_workflow(document)


def tables():

    return {"loans": pd.read_csv(io.StringIO(LOANS)), "clients": pl.read_csv(io.StringIO(CLIENTS))}


@pytest.mark.parametrize("node, dataset, own, run, default, expected", [
    (None, None, None, None, None, ("auto", None)),
    (None, None, None, None, "polars", ("polars", "default")),
    (None, None, "inherit", None, "polars", ("polars", "default")),
    (None, None, "pandas", None, "polars", ("pandas", "workflow")),
    (None, None, "auto", None, "polars", ("auto", "workflow")),
    (None, None, "pandas", "polars", None, ("polars", "workflow")),
    (None, None, "pandas", "inherit", None, ("pandas", "workflow")),
    (None, "polars", "pandas", None, None, ("polars", "dataset")),
    (None, "inherit", "pandas", None, None, ("pandas", "workflow")),
    (None, "polars", "pandas", "pandas", None, ("polars", "dataset")),
    ("pandas", "polars", "polars", None, "polars", ("pandas", "node")),
    ("inherit", None, "polars", None, None, ("polars", "workflow")),
    ("auto", "polars", "polars", None, None, ("auto", "node")),
])
def test_the_closest_setting_wins(node, dataset, own, run, default, expected):
    workflow = with_engines(chain(STEP), own, **({"s": node} if node else {}))
    found = wf.resolve_engines(workflow, engine=run, default_engine=default, dataset_engines={"s": dataset})
    assert (found["s"].engine, found["s"].level) == expected
    assert set(found) == {"s", "big"}  # an output has none


def test_the_engine_of_a_dataset_is_only_for_its_source():
    found = wf.resolve_engines(with_engines(chain(STEP), "pandas"), dataset_engines={"s": "polars"})
    assert (found["s"].engine, found["big"].engine) == ("polars", "pandas")


def test_the_definition_in_a_node_says_the_engine_of_its_data(tmp_path):
    document = chain(STEP).document
    document["definition"]["nodes"][0]["config"]["definition"] = {"path": loans(tmp_path)["loans"],
                                                                  "engine": "polars"}
    workflow = wf.parse_workflow(document)
    assert wf.resolve_engines(workflow)["s"] == wf.EngineChoice("polars", "dataset")
    result = wf.run_workflow(workflow)
    assert [result.nodes[name].engine for name in ("s", "big", "out")] == ["polars"] * 3
    # the file given for it goes on being worked in that engine
    assert wf.run_workflow(workflow, inputs=loans(tmp_path)).nodes["s"].engine == "polars"


def test_a_new_workflow_inherits():
    assert wf.new_workflow("x").document["execution"]["engine"] == "inherit"


def test_a_wrong_engine_is_refused(tmp_path):
    assert codes(with_engines(chain(STEP), big="dask")) == [("invalid_config", "big")]
    assert codes(with_engines(chain(STEP), out="polars")) == [("invalid_config", "out")]
    assert codes(with_engines(chain(STEP), out="inherit", big="inherit")) == []
    for options in ({"engine": "dask"}, {"default_engine": "dask"}):
        with pytest.raises(wf.WorkflowError) as caught:
            wf.run_workflow(chain(STEP), inputs=loans(tmp_path), **options)
        assert caught.value.code == "invalid_request"
    with pytest.raises(wf.WorkflowError) as caught:
        wf.run_workflow(chain(STEP), inputs={"loans": {"path": loans(tmp_path)["loans"], "engine": "dask"}})
    assert (caught.value.code, caught.value.node_id) == ("invalid_config", "s")


def test_auto_keeps_the_engine_of_the_first_input_and_says_what_it_converts():
    result = wf.run_workflow(totals(), inputs=tables())
    assert result.status == "success"
    assert {name: node.engine for name, node in result.nodes.items()} == {
        "sLoans": "pandas", "positive": "pandas", "sClients": "polars", "unique": "polars", "joined": "pandas",
        "by_segment": "pandas", "out_totals": "pandas", "out_joined": "pandas"}
    assert result.nodes["joined"].conversions == [
        {"port": "right", "node": "unique", "from": "polars", "to": "pandas", "rows": 2}]
    assert [name for name, node in result.nodes.items() if node.conversions] == ["joined"]
    joined = next(node for node in result.to_dict()["nodes"] if node["node_id"] == "joined")
    assert joined["conversions"][0]["to"] == "pandas"


def test_the_first_of_several_inputs_is_the_one_in_order():
    nodes = [source("sLoans", "loans"), source("sClients", "clients"), concat("all", align="union"), output("out")]
    edges = [edge("sLoans", "all", "inputs", order=1), edge("sClients", "all", "inputs", order=0), edge("all", "out")]
    result = wf.run_workflow(flow(nodes, edges), inputs=tables())
    assert result.nodes["all"].engine == "polars"
    assert [item["node"] for item in result.nodes["all"].conversions] == ["sLoans"]


def test_an_engine_set_in_a_node_converts_every_input_and_what_follows_keeps_it():
    result = wf.run_workflow(with_engines(totals(), joined="polars"), inputs=tables())
    assert [result.nodes[name].engine for name in ("positive", "joined", "by_segment")] == ["pandas", "polars",
                                                                                           "polars"]
    assert [(item["node"], item["from"]) for item in result.nodes["joined"].conversions] == [("positive", "pandas")]
    assert result.nodes["by_segment"].conversions == []


def test_an_engine_set_in_the_workflow_reaches_every_node():
    result = wf.run_workflow(with_engines(totals(), "polars"), inputs=tables())
    assert {node.engine for node in result.nodes.values()} == {"polars"}
    # the table given to the source was in the other one
    assert result.nodes["sLoans"].conversions == [
        {"port": "dataset", "node": None, "from": "pandas", "to": "polars", "rows": 3}]
    assert [name for name, node in result.nodes.items() if node.conversions] == ["sLoans"]


@pytest.mark.parametrize("mode", ["full", "preview"])
def test_the_result_is_the_same_in_every_mix(tmp_path, mode):
    expected = [("Commercial", 200), ("Retail", 400)]
    for workflow in (with_engines(totals(), "pandas"), with_engines(totals(), "polars"),
                     with_engines(totals(), sLoans="polars", joined="pandas", by_segment="polars")):
        result = wf.run_workflow(workflow, inputs=files(tmp_path), mode=mode)
        assert records(result.data("out_totals"), "segment", "total") == expected
        assert all(node.engine for node in result.nodes.values())


def test_auto_never_changes_engine_because_of_the_size(tmp_path, monkeypatch):
    monkeypatch.setenv("DATABROOM_POLARS_THRESHOLD_MB", "0")  # every file is "large"
    result = wf.run_workflow(chain(STEP), inputs={"loans": tables()["loans"]})
    assert {node.engine for node in result.nodes.values()} == {"pandas"}
    opened = wf.run_workflow(with_engines(chain(STEP), big="pandas"), inputs=loans(tmp_path))
    assert (opened.nodes["s"].engine, opened.nodes["big"].engine) == ("polars", "pandas")


def test_the_engine_is_part_of_what_the_cache_keeps(tmp_path):
    cache, inputs = wf.MemoryCache(), files(tmp_path)

    def cached(workflow, **options):
        result = wf.run_workflow(workflow, inputs=inputs, cache=cache, **options)
        assert set(statuses(result).values()) == {"success"}
        return {name for name, node in result.nodes.items() if node.cached}

    base = with_engines(totals(), "pandas")
    assert cached(base) == set()
    everything = {"sLoans", "sClients", "positive", "unique", "joined", "by_segment"}
    assert cached(base) == everything
    # only the node whose engine changed and what depends on it
    changed = with_engines(totals(), "pandas", joined="polars")
    assert cached(changed) == everything - {"joined", "by_segment"}
    kept = wf.run_workflow(changed, inputs=inputs, cache=cache)
    assert kept.nodes["joined"].cached and len(kept.nodes["joined"].conversions) == 2  # how it was made
    assert cached(base, engine="polars") == set()


def test_the_engine_is_part_of_what_a_workflow_computes():
    digests = [wf.semantic_digest(item) for item in (
        chain(STEP), with_engines(chain(STEP), "inherit"), with_engines(chain(STEP), "polars"),
        with_engines(chain(STEP), big="polars"))]
    assert digests[0] == digests[1] and len(set(digests)) == 3


def test_a_chain_in_one_engine_becomes_a_subpipeline_in_it(tmp_path):
    first, second = (operation(name, "filter_rows", where="balance > 100") for name in ("one", "two"))
    workflow = with_engines(chain(first, second), one="polars", two="polars")
    made, node_id = wf.collapse_to_subpipeline(workflow, ["one", "two"])
    assert wf.run_workflow(made, inputs={"loans": tables()["loans"]}).nodes[node_id].engine == "polars"
    with pytest.raises(wf.WorkflowError) as caught:
        wf.collapse_to_subpipeline(with_engines(chain(first, second), one="polars"), ["one", "two"])
    assert caught.value.code == "mixed_engines"
