"""Turning a chain of nodes into one subpipeline node."""

import pytest

from databroom import workflow as wf
from databroom.core import custom as functions
from tests.workflow.graphs import codes, concat, edge, flow, join, operation, output, source
from tests.workflow.graphs_own import custom, macro, pipeline, subpipeline
from tests.workflow.runs import SUM_BY_SEGMENT, files, records

TOTALS = [("Commercial", 200), ("Retail", 400)]


def monthly(*extra_nodes, extra_edges=(), presentation=None):
    """Loans -> positive -> joined (with the clients) -> by_segment -> out."""
    nodes = [source("sLoans", "loans"), source("sClients", "clients"),
             operation("positive", "filter_rows", where="balance > 0"), join("joined", on=["client_id"]),
             operation("by_segment", "aggregate", **SUM_BY_SEGMENT), output("out"), *extra_nodes]
    edges = [edge("sLoans", "positive"), edge("positive", "joined", "left"), edge("sClients", "joined", "right"),
             edge("joined", "by_segment"), edge("by_segment", "out"), *extra_edges]
    workflow = flow(nodes, edges)
    if presentation is None:
        return workflow
    return wf.parse_workflow({**workflow.document, "presentation": presentation})


CHAIN = ["positive", "joined", "by_segment"]


def node_of(workflow, node_id):
    return next(node for node in workflow.nodes if node["id"] == node_id)


def ports(workflow, node_id):
    return [port["name"] for port in wf.node_ports(node_of(workflow, node_id))["inputs"]]


def refused(workflow, node_ids):
    with pytest.raises(wf.WorkflowError) as caught:
        wf.collapse_to_subpipeline(workflow, node_ids)
    return caught.value.code


@pytest.mark.parametrize("engine", ["pandas", "polars"])
def test_a_chain_becomes_one_node_with_the_same_result(tmp_path, engine):
    collapsed, node_id = wf.collapse_to_subpipeline(monthly(), ["by_segment", "positive", "joined"], label="Totals")
    assert [node["id"] for node in collapsed.nodes] == ["sLoans", "sClients", node_id, "out"]
    node = node_of(collapsed, node_id)
    assert node["kind"] == "subpipeline" and node["label"] == "Totals"
    assert [step["function"] for step in node["config"]["pipeline"]["steps"]] == ["filter_rows", "join", "aggregate"]
    assert ports(collapsed, node_id) == ["input", "ref:clients"]  # the dependency is named and explicit
    assert codes(collapsed) == []
    result = wf.run_workflow(collapsed, inputs=files(tmp_path), engine=engine)
    assert records(result.data("out"), "segment", "total") == TOTALS


def test_the_original_workflow_is_not_changed():
    workflow = monthly()
    before = wf.semantic_digest(workflow)
    wf.collapse_to_subpipeline(workflow, CHAIN)
    assert wf.semantic_digest(workflow) == before and len(workflow.nodes) == 6


def test_positions_groups_and_comments_follow_the_new_node():
    presentation = {"positions": {"positive": {"x": 5, "y": 100}, "joined": {"x": 5, "y": 200},
                                  "sLoans": {"x": 0, "y": 0}},
                    "groups": [{"id": "g", "nodes": CHAIN}],
                    "annotations": [{"id": "c2", "type": "comment", "node": "joined", "text": "why"},
                                    {"id": "n", "type": "note", "text": "free"},
                                    {"id": "c1", "type": "comment", "node": "positive", "text": "only debts"}]}
    collapsed, node_id = wf.collapse_to_subpipeline(monthly(presentation=presentation), CHAIN)
    kept = collapsed.document["presentation"]
    assert kept["positions"] == {"sLoans": {"x": 0, "y": 0}, node_id: {"x": 5, "y": 100}}
    assert kept["groups"][0]["nodes"] == [node_id]
    # a node has one comment: it says what all of them said, in the order of the steps
    assert kept["annotations"] == [{"id": "n", "type": "note", "text": "free"},
                                   {"id": "c1", "type": "comment", "node": node_id, "text": "only debts\n\nwhy"}]


@pytest.mark.parametrize("node_ids", [
    ["positive", "by_segment"],          # not connected to each other
    ["sLoans", "positive"],              # sources and outputs stay outside
    ["by_segment", "out"],
])
def test_only_a_chain_of_steps_can_be_collapsed(node_ids):
    assert refused(monthly(), node_ids) == "not_linear"


def test_a_result_used_outside_the_chain_cannot_be_hidden():
    workflow = monthly(output("joined_out"), extra_edges=[edge("joined", "joined_out")])
    assert refused(workflow, CHAIN) == "not_linear"


def test_the_chain_must_go_on_through_the_main_input():
    nodes = [source("sA"), source("sB"), operation("clean"), join("joined"), output("out")]
    edges = [edge("sA", "joined", "left"), edge("sB", "clean"), edge("clean", "joined", "right"),
             edge("joined", "out")]
    assert refused(flow(nodes, edges), ["clean", "joined"]) == "not_linear"


def test_a_node_that_is_not_ready_is_refused():
    nodes = [source("sA"), join("joined"), output("out")]
    workflow = flow(nodes, [edge("sA", "joined", "left"), edge("joined", "out")])
    assert refused(workflow, ["joined"]) == "missing_input"
    assert refused(monthly(), []) == "invalid_request"
    assert refused(monthly(), ["nothing"]) == "invalid_request"


def test_concat_keeps_the_names_it_writes(tmp_path):
    nodes = [source("sA", "loans"), source("sB", "loans"), operation("clean"),
             concat("both", source_column="origin"), output("out")]
    edges = [edge("sA", "clean"), edge("clean", "both", "inputs", order=0, source_port="result"),
             edge("sB", "both", "inputs", order=1),
             edge("both", "out")]
    workflow = flow(nodes, edges)
    inputs = {"loans": files(tmp_path)["loans"]}
    collapsed, _ = wf.collapse_to_subpipeline(workflow, ["clean", "both"])
    before = wf.run_workflow(workflow, inputs=inputs).data("out")
    after = wf.run_workflow(collapsed, inputs=inputs).data("out")
    assert records(before, "loan_id", "origin") == records(after, "loan_id", "origin")


def test_subpipelines_custom_functions_and_macros_become_its_steps(tmp_path):
    inner = subpipeline("part", pipeline(("join", {"other": "people", "on": ["client_id"]})))
    nodes = [source("sLoans", "loans"), source("sClients", "clients"), custom("mine"), macro("tidy"), inner,
             output("out")]
    edges = [edge("sLoans", "mine"), edge("mine", "tidy"), edge("tidy", "part"),
             edge("sClients", "part", "ref:people"), edge("part", "out", source_port="result")]
    workflow = flow(nodes, edges)
    collapsed, node_id = wf.collapse_to_subpipeline(workflow, ["mine", "tidy", "part"])
    steps = node_of(collapsed, node_id)["config"]["pipeline"]["steps"]
    assert [step["function"] for step in steps] == ["custom_function", "macro", "join"]
    assert ports(collapsed, node_id) == ["input", "ref:people"]
    with functions.trusted():
        before = wf.run_workflow(workflow, inputs=files(tmp_path)).data("out")
        after = wf.run_workflow(collapsed, inputs=files(tmp_path)).data("out")
    assert records(before, "loan_id", "segment", "balance") == records(after, "loan_id", "segment", "balance")


def test_two_datasets_cannot_take_the_same_name():
    first = subpipeline("one", pipeline(("join", {"other": "people", "on": ["client_id"]})))
    second = subpipeline("two", pipeline(("join", {"other": "people", "on": ["segment"]})))
    nodes = [source("sA"), source("sB"), source("sC"), first, second, output("out")]
    edges = [edge("sA", "one"), edge("sB", "one", "ref:people"), edge("one", "two", source_port="result"),
             edge("sC", "two", "ref:people"), edge("two", "out", source_port="result")]
    assert refused(flow(nodes, edges), ["one", "two"]) == "conflicting_datasets"
