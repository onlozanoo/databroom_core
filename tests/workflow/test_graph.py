"""Structure, ports, types and cycles of a workflow graph, and the order its nodes run in."""

import json
from pathlib import Path

import pytest

from databroom import workflow as wf
from tests.workflow.graphs import codes, concat, diamond, edge, flow, join, operation, output, source

FIXTURE = Path(__file__).resolve().parents[1] / "fixtures" / "workflows" / "minimal.json"


def test_valid_graphs_have_no_problems():
    for workflow in (diamond(), wf.load_workflow(FIXTURE), wf.new_workflow("empty")):
        assert wf.check_graph(workflow) == []
        assert wf.validate_graph(workflow) is None


def test_validate_raises_the_first_problem():
    workflow = flow([source("s1"), output("o")], [])
    with pytest.raises(wf.WorkflowError) as error:
        wf.validate_graph(workflow)
    assert (error.value.code, error.value.node_id) == ("missing_input", "o")
    assert "'input'" in error.value.message


@pytest.mark.parametrize("nodes, edges, expected", [
    ([source("s1"), output("o")], [edge("s9", "o"), edge("s1", "o", edge_id="ok")], ("unknown_node", None)),
    ([source("s1"), output("o")], [edge("s1", "o"), edge("s1", "missing", edge_id="bad")], ("unknown_node", None)),
    ([source("s1"), output("o")], [edge("s1", "o", source_port="rows")], ("unknown_port", "s1")),
    ([source("s1"), output("o")], [edge("s1", "o", "data")], ("unknown_port", "o")),
    ([source("s1"), operation("a"), output("o")], [edge("s1", "a"), edge("a", "o"), edge("o", "a", edge_id="x")],
     ("unknown_port", "o")),
    ([source("s1"), source("s2"), output("o")], [edge("s1", "o"), edge("s2", "o", edge_id="second")],
     ("port_in_use", "o")),
])
def test_wrong_connections(nodes, edges, expected):
    assert expected in codes(flow(nodes, edges))


def test_a_missing_input_is_reported_per_port():
    workflow = flow([source("s1"), join("j"), output("o")], [edge("s1", "j", "right"), edge("j", "o")])
    problems = wf.check_graph(workflow)
    assert [(p.code, p.node_id) for p in problems] == [("missing_input", "j")]
    assert "'left'" in problems[0].message


def test_concat_needs_two_inputs_in_an_explicit_order():
    one = flow([source("s1"), concat("c")], [edge("s1", "c", "inputs")])
    assert codes(one) == [("missing_input", "c")]
    unordered = flow([source("s1"), source("s2"), concat("c")],
                     [edge("s1", "c", "inputs"), edge("s2", "c", "inputs", edge_id="b")])
    assert codes(unordered) == [("ambiguous_order", "c")]
    ordered = flow([source("s1"), source("s2"), concat("c")],
                   [edge("s2", "c", "inputs", order=1), edge("s1", "c", "inputs", order=0)])
    assert codes(ordered) == []
    twice = flow([source("s1"), concat("c")],
                 [edge("s1", "c", "inputs", order=0), edge("s1", "c", "inputs", order=1)])
    assert codes(twice) == []


def test_the_inputs_of_a_node_come_in_the_edges_order():
    workflow = flow([source("s1"), source("s2"), source("s3"), concat("c")],
                    [edge("s1", "c", "inputs", order=2), edge("s2", "c", "inputs", order=0),
                     edge("s3", "c", "inputs", order=1)])
    assert [e["from"]["node"] for e in wf.input_edges(workflow, "c")["inputs"]] == ["s2", "s3", "s1"]


def test_a_cycle_names_its_nodes():
    workflow = flow([source("s1"), join("a"), operation("b"), operation("c"), output("o")],
                    [edge("s1", "a", "left"), edge("c", "a", "right"), edge("a", "b"), edge("b", "c"),
                     edge("c", "o")])
    problems = wf.check_graph(workflow)
    assert [(p.code, p.node_id) for p in problems] == [("cycle", "a"), ("cycle", "b"), ("cycle", "c")]
    assert "a → b → c → a" in problems[0].message
    with pytest.raises(wf.WorkflowError) as error:
        wf.plan_nodes(workflow)
    assert error.value.code == "cycle"


def test_a_node_connected_to_itself_is_a_cycle():
    assert codes(flow([operation("a")], [edge("a", "a")])) == [("cycle", "a")]


def test_a_scalar_does_not_connect_to_a_dataset(monkeypatch):
    from databroom.workflow import registry

    number = registry.NodeType("number", lambda node: ([], [registry.Port("value", "float")]))
    monkeypatch.setitem(registry.NODE_TYPES, "number", number)
    workflow = flow([{"id": "n", "kind": "number", "config": {}}, output("o")],
                    [edge("n", "o", source_port="value")])
    assert codes(workflow) == [("incompatible_type", "o")]


@pytest.mark.parametrize("node, code", [
    ({"id": "a", "kind": "unheard_of", "config": {}}, "unsupported_node"),
    ({"id": "a", "kind": "source", "config": {}}, "invalid_config"),
    ({"id": "a", "kind": "source", "config": {"source": " "}}, "invalid_config"),
    ({"id": "a", "kind": "output", "config": {}}, "invalid_config"),
    ({"id": "a", "kind": "operation", "config": {}}, "invalid_config"),
    (operation("a", "no_such_operation"), "unknown_operation"),
    (operation("a", "custom_function", name="f", source="def f(df): return df"), "unknown_operation"),
    (operation("a", "join"), "invalid_config"),  # join is a combine node
    (operation("a", "drop_duplicates", "combine"), "invalid_config"),
    (operation("a", "filter_rows"), "invalid_config"),  # a required parameter is missing
    (operation("a", "filter_rows", where="a > 1", other="x"), "invalid_config"),  # unknown parameter
    (operation("a", "sort_rows", by=["a"], nulls_last="sometimes"), "invalid_config"),  # wrong type
    (operation("a", "aggregate", aggs=[], output="r"), "invalid_config"),  # the port is the output
    (join("a", other="clients"), "invalid_config"),  # datasets come from connections
    ({"id": "a", "kind": "operation", "config": {"operation": "drop_duplicates", "args": {}}}, "invalid_config"),
    ({**operation("a", "filter_rows", where="a > 1"), "bindings": {"where": {"parameter": "p"}}}, "invalid_config"),
    ({**operation("a", "filter_rows", where="a > b"), "bindings": {"b": {"parameter": "p"}}}, "unknown_parameter"),
    ({"id": "a", "kind": "subpipeline", "config": {}}, "invalid_config"),
    ({"id": "a", "kind": "subpipeline", "config": {"pipeline": {"format": "databroom-pipeline", "version": 2,
                                                               "steps": []}}}, "invalid_config"),
    ({"id": "a", "kind": "subpipeline", "config": {"pipeline": {"format": "databroom-pipeline", "version": 2,
                                                               "steps": [{"function": "nothing"}]}}},
     "unknown_operation"),
])
def test_wrong_nodes(node, code):
    assert (code, "a") in codes(flow([node], []))


def test_a_node_with_a_wrong_setup_does_not_add_port_problems():
    workflow = flow([source("s1"), operation("a", "no_such_operation"), output("o")],
                    [edge("s1", "a"), edge("a", "o")])
    assert codes(workflow) == [("unknown_operation", "a")]


def test_problems_of_some_nodes_only():
    """An unfinished branch does not stop another one from running."""
    workflow = flow([source("s1"), operation("a"), output("o"), join("j")], [edge("s1", "a"), edge("a", "o")])
    assert codes(workflow) == [("missing_input", "j"), ("missing_input", "j")]
    assert codes(workflow, node_ids=wf.plan_nodes(workflow, scope="until", targets=["o"])) == []


def test_the_order_is_topological_and_does_not_depend_on_how_the_file_lists_the_nodes():
    workflow = diamond()
    order = wf.plan_nodes(workflow)
    assert order == ("sA", "C", "P", "sB", "D", "J", "E", "F")
    document = workflow.document
    document["definition"]["nodes"].reverse()
    document["definition"]["edges"].reverse()
    assert wf.plan_nodes(wf.parse_workflow(document)) == order


@pytest.mark.parametrize("scope, targets, nodes", [
    ("all", [], {"sA", "sB", "C", "D", "J", "E", "F", "P"}),
    ("until", ["J"], {"sA", "sB", "C", "D", "J"}),
    ("selection", ["C", "D"], {"sA", "sB", "C", "D"}),
    ("selection", ["E", "F"], {"sA", "sB", "C", "D", "J", "E", "F"}),
    ("branch", ["C"], {"sA", "sB", "C", "D", "J", "E", "F"}),  # D is needed by J
    ("branch", ["P"], {"sA", "P"}),
])
def test_scopes(scope, targets, nodes):
    order = wf.plan_nodes(diamond(), scope=scope, targets=targets)
    assert set(order) == nodes and len(order) == len(nodes)
    for item in diamond().edges:
        if item["to"]["node"] in order:
            assert order.index(item["from"]["node"]) < order.index(item["to"]["node"])


def test_descendants():
    assert wf.descendants(diamond(), ["C"]) == frozenset({"J", "E", "F"})
    assert wf.descendants(diamond(), ["F"]) == frozenset()


@pytest.mark.parametrize("options, code", [
    ({"scope": "until"}, "invalid_request"),
    ({"scope": "all", "targets": ["J"]}, "invalid_request"),
    ({"scope": "some", "targets": ["J"]}, "invalid_request"),
    ({"scope": "until", "targets": ["nothing"]}, "unknown_node"),
])
def test_wrong_requests(options, code):
    with pytest.raises(wf.WorkflowError) as error:
        wf.plan_nodes(diamond(), **options)
    assert error.value.code == code


def test_an_edge_to_a_missing_node_cannot_be_planned():
    with pytest.raises(wf.WorkflowError) as error:
        wf.plan_nodes(flow([source("s1")], [edge("s1", "gone")]))
    assert error.value.code == "unknown_node"


def test_problems_say_which_edge():
    problem = wf.check_graph(flow([source("s1"), output("o")], [edge("s1", "o", "data", edge_id="e9")]))[0]
    assert problem.edge_id == "e9"


def test_the_diamond_fixture_is_plain_json():
    assert json.loads(json.dumps(diamond().document)) == diamond().document


def found(workflow):
    return sorted((problem.code, problem.edge_id) for problem in wf.check_graph(workflow))


def waiting(node_id="f", name="filter_rows", kind="operation"):
    """A node just placed: its operation is chosen, its parameters are not."""
    return operation(node_id, name, kind)


def test_the_connections_of_a_node_still_without_parameters_are_checked():
    two = [source("s_a"), source("s_b"), waiting()]
    graph = flow(two, [edge("s_a", "f", edge_id="first"), edge("s_b", "f", edge_id="second")])
    assert found(graph) == [("invalid_config", None), ("port_in_use", "second")]
    graph = flow(two, [edge("s_a", "f", "left", edge_id="first")])
    assert ("unknown_port", "first") in found(graph)
    assert found(flow(two, [edge("s_a", "f")])) == [("invalid_config", None)]


def test_a_reference_of_a_check_without_parameters_is_not_called_unknown():
    graph = flow([source("s_a"), source("s_b"), waiting("v", "validate", "validation")],
                 [edge("s_a", "v"), edge("s_b", "v", "ref:b")])
    assert found(graph) == [("invalid_config", None)]


def test_a_source_or_output_without_a_name_still_has_its_port():
    nameless, unnamed = source("s_a"), output("o")
    nameless["config"], unnamed["config"] = {}, {}
    graph = flow([nameless, source("s_b"), unnamed],
                 [edge("s_a", "o", edge_id="first"), edge("s_b", "o", edge_id="second")])
    assert found(graph) == [("invalid_config", None), ("invalid_config", None), ("port_in_use", "second")]
