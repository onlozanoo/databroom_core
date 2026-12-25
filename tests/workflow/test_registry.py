"""The node types and port types, derived from the operation registry."""

import json

import pytest

from databroom import workflow as wf
from databroom.core import guides, registry
from databroom.workflow import registry as nodes
from tests.workflow.graphs import codes, edge, flow, operation, output, source
from tests.workflow.graphs_own import DOUBLE, custom, macro, subpipeline


def catalog():
    return {item["kind"]: item for item in wf.describe_nodes()}


def operations():
    return {spec["name"]: {**spec, "kind": kind} for kind, item in catalog().items()
            for spec in item.get("operations", [])}


def names(ports):
    return [port["name"] for port in ports]


def test_the_catalog_is_json_and_has_the_node_kinds():
    json.dumps([wf.describe_nodes(), wf.port_types()])
    assert set(catalog()) == {"source", "operation", "combine", "validation", "custom",
                               "subpipeline", "value", "if", "switch", "select", "assert", "output", "for_each",
                               "loop_input", "collection", "show"}
    places = {kind: item["places"] for kind, item in catalog().items()}
    assert {kind for kind, own in places.items() if own == ["workflow"]} == {"source", "for_each"}
    assert {kind for kind, own in places.items() if own == ["loop"]} == {"loop_input", "collection"}


def test_every_catalog_operation_is_in_the_kind_its_registry_kind_says():
    found = operations()
    assert set(found) == set(registry.names())
    kinds = {"transform": "operation", "integration": "combine", "validation": "validation"}
    assert all(item["kind"] == kinds[registry.get(name).kind] for name, item in found.items())


def test_ports():
    found = operations()
    assert names(found["join"]["inputs"]) == ["left", "right"]
    assert names(found["reconcile"]["inputs"]) == ["left", "right"]
    concat = found["concat"]["inputs"]
    assert names(concat) == ["inputs"] and concat[0]["variadic"] and concat[0]["min"] == 2
    assert names(found["filter_rows"]["inputs"]) == ["input"]
    assert names(found["validate"]["inputs"]) == ["input"]
    assert names(found["filter_rows"]["outputs"]) == ["result"]
    assert names(catalog()["source"]["outputs"]) == ["dataset"] and catalog()["source"]["inputs"] == []
    assert names(catalog()["output"]["inputs"]) == ["input"] and catalog()["output"]["outputs"] == []
    assert all(port["type"] == "dataset" for item in found.values() for port in item["inputs"] + item["outputs"])


def test_referential_checks_add_a_port_per_dataset():
    checks = [{"type": "referential", "columns": ["client"], "other": "clients"},
              {"type": "not_null", "column": "client"}]
    node = operation("v", "validate", "validation", checks=checks)
    assert names(wf.node_ports(node)["inputs"]) == ["input", "ref:clients"]
    workflow = flow([source("s1"), node], [edge("s1", "v")])
    assert codes(workflow) == [("missing_input", "v")]
    workflow = flow([source("s1"), source("s2"), node], [edge("s1", "v"), edge("s2", "v", "ref:clients")])
    assert codes(workflow) == []


def pipeline(*steps, **datasets):
    return {"format": "databroom-pipeline", "version": 2, "datasets": datasets,
            "steps": [{"function": name, "kwargs": kwargs} for name, kwargs in steps]}


def test_a_subpipeline_declares_the_datasets_it_needs():
    document = pipeline(
        ("aggregate", {"aggs": [], "output": "totals"}),
        ("join", {"other": "totals", "on": ["k"]}),        # made by the step before: no port
        ("join", {"other": "clients", "on": ["k"]}),       # not in the file: a port
        ("join", {"other": "rates", "on": ["k"]}),         # a pinned snapshot: no port
        ("concat", {"others": ["clients", "extra"]}),
        rates={"path": "rates.parquet", "file_type": "parquet", "sha256": "0" * 64},
        extra={"path": "extra.csv", "file_type": "csv"},   # a path that can change: a port
    )
    node = {"id": "p", "kind": "subpipeline", "config": {"pipeline": document}}
    assert names(wf.node_ports(node)["inputs"]) == ["input", "ref:clients", "ref:extra"]


def test_engines_determinism_effects_and_translations():
    found = operations()
    assert all(item["engines"] == ["pandas", "polars"] and item["deterministic"] and item["effects"] == []
               for item in found.values())
    assert found["filter_rows"]["translations"] == ["broom", "pandas", "polars", "r", "tsql"]
    assert "tsql" not in found["edit_cells"]["translations"]
    assert catalog()["source"]["effects"] == ["reads_file"] and catalog()["output"]["effects"] == ["writes_file"]


@pytest.mark.parametrize("guide", guides.GUIDES_LIST, ids=lambda g: g.name)
def test_every_language_that_translates_an_example_is_declared(guide):
    declared = set(operations()[guide.name]["translations"])
    for scenario in guide.scenarios:
        if scenario.fails:
            continue
        code = guides.generated_code(guides.run(guide.name, scenario.params).broom)
        works = {language for language, item in code.items() if item["code"] and not item["problem"]}
        assert works <= declared, scenario.label


def test_port_types():
    types = {item["name"]: item["accepts"] for item in wf.port_types()}
    single = {"float", "integer", "string", "bool", "date"}
    assert set(types) == {"dataset", *single, *(f"list<{kind}>" for kind in single),
                          *(f"dict<{key},{kind}>" for key in single for kind in single)}
    assert types["float"] == ["float", "integer"] and types["dataset"] == ["dataset"]
    assert types["list<float>"] == ["list<float>", "list<integer>"] and types["list<integer>"] == ["list<integer>"]
    assert types["dict<date,float>"] == ["dict<date,float>", "dict<date,integer>"]


def test_a_new_port_type_needs_no_change_in_the_checks(monkeypatch):
    monkeypatch.setattr(nodes, "PORT_TYPES", dict(nodes.PORT_TYPES))
    monkeypatch.setattr(nodes, "NODE_TYPES", dict(nodes.NODE_TYPES))
    nodes.register_port_type("report")
    nodes.register_node_type(nodes.NodeType("audit", lambda node: ([], [nodes.Port("report", "report")])))
    nodes.register_node_type(nodes.NodeType("print", lambda node: ([nodes.Port("input", "report")], [])))
    made = [{"id": "a", "kind": "audit", "config": {}}, {"id": "p", "kind": "print", "config": {}}, output("o")]
    good = flow(made[:2], [edge("a", "p", source_port="report")])
    assert codes(good) == []
    wrong = flow(made, [edge("a", "p", source_port="report"), edge("a", "o", source_port="report")])
    assert codes(wrong) == [("incompatible_type", "o")]


@pytest.mark.parametrize("other", [5, ["a", "b"], "not an alias"])
def test_a_referential_check_needs_a_dataset_name(other):
    node = operation("v", "validate", "validation",
                     checks=[{"type": "referential", "columns": ["client"], "other": other}])
    assert ("invalid_config", "v") in codes(flow([node], []))


def test_positional_parameters_give_the_same_ports():
    checks = [{"type": "referential", "columns": ["client"], "other": "clients"}]
    node = {"id": "v", "kind": "validation", "config": {"operation": "validate", "args": [checks]}}
    assert names(wf.node_ports(node)["inputs"]) == ["input", "ref:clients"]
    step = {"function": "validate", "args": [checks]}
    node = {"id": "p", "kind": "subpipeline",
            "config": {"pipeline": {"format": "databroom-pipeline", "version": 2, "steps": [step]}}}
    assert names(wf.node_ports(node)["inputs"]) == ["input", "ref:clients"]


def test_each_operation_says_which_parameters_its_node_is_configured_with():
    found = operations()
    assert found["filter_rows"]["params"] == ["where", "keep"]
    assert "other" not in found["join"]["params"]  # it comes from a connection
    assert "how" in found["join"]["params"]
    assert "output" not in found["aggregate"]["params"]  # the result of a node is its port
    for name, entry in found.items():
        spec = registry.get(name)
        kwargs = {param: None for param in entry["params"]}
        assert set(kwargs) <= set(spec.param_names), name


@pytest.mark.parametrize("node, problem", [
    ({"id": "a", "kind": "custom", "config": {}}, "'operation' is one of"),
    ({"id": "a", "kind": "custom", "config": {"operation": "drop_duplicates"}}, "'operation' is one of"),
    (custom("a", source="def broken(:"), "syntax error"),
    (custom("a", name="other"), "no function called 'other'"),
    (custom("a", factor="many"), "'factor'"),
    (custom("a", unknown=1), "unknown"),
    (macro("a", definition={"format": "databroom-macro", "name": "empty", "steps": []}), "no steps"),
    (macro("a", nothing=1), "nothing"),
])
def test_wrong_custom_nodes(node, problem):
    with pytest.raises(wf.WorkflowError) as caught:
        wf.node_ports(node)
    assert caught.value.code == "invalid_config" and problem in caught.value.message


def test_reading_a_custom_node_never_runs_its_code():
    source_code = "raise SystemExit('ran')\n" + DOUBLE
    assert names(wf.node_ports(custom("a", source=source_code))["inputs"]) == ["input"]
    assert names(wf.node_ports(macro("m"))["outputs"]) == ["result"]


def test_custom_and_subpipeline_nodes_keep_their_ports_while_wrong():
    broken = {"id": "a", "kind": "custom", "config": {}}
    workflow = flow([source("s1"), broken, output("o")], [edge("s1", "a"), edge("a", "o")])
    assert codes(workflow) == [("invalid_config", "a")]


def test_a_snapshot_without_a_path_is_refused():
    node = subpipeline("p", pipeline(("join", {"other": "r", "on": ["k"]}), r={"sha256": "0" * 64}))
    assert ("invalid_config", "p") in codes(flow([node], []))
    step = pipeline(("subpipeline", {}))
    assert ("unknown_operation", "p") in codes(flow([subpipeline("p", step)], []))  # pipelines cannot nest
