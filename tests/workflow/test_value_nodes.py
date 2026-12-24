"""Nodes that take one value out of a table, and the nodes that use it: a dependency like any other connection."""

import pandas as pd
import polars as pl
import pytest

from databroom import workflow as wf
from tests.workflow.bound import beside, bound, declared, given, node_of, of, over, param, value
from tests.workflow.graphs import codes, edge, flow, operation, output, source
from tests.workflow.runs import chain, loans, records, statuses
from tests.workflow.test_cache import computed

TABLE = {"n": [3, 1, 2, None], "x": [0.5, 2.5, None, 2.5], "t": ["b", "a", None, "c"], "b": [True, None, False, True],
         "d": ["2024-03-01", "2024-01-31", None, "2024-02-29"], "empty": [None] * 4}


def table(engine):
    data = pd.DataFrame(TABLE)
    data["d"], data["empty"] = pd.to_datetime(data["d"]), data["empty"].astype("float64")
    return data if engine == "pandas" else pl.DataFrame(TABLE).with_columns(
        pl.col("d").str.to_date("%Y-%m-%d"), pl.col("empty").cast(pl.Float64))


def alone(node, engine="pandas", data=None):
    """The run of a node "v" that takes its value out of ``data``, and of one that uses it."""
    user = bound(operation("n", "derive", expressions={"got": "v"}), v=of("v"))
    return wf.run_workflow(beside(user, node), inputs={"loans": table(engine) if data is None else data})


@pytest.mark.parametrize("engine", ["pandas", "polars"])
@pytest.mark.parametrize("measure, column, kind, expected", [
    ("max", "n", "integer", 3), ("min", "n", "float", 1), ("sum", "n", "integer", 6), ("mean", "n", "float", 2),
    ("median", "x", "float", 2.5), ("max", "t", "string", "c"), ("min", "d", "date", "2024-01-31"),
    ("max", "d", "date", "2024-03-01"), ("size", None, "integer", 4), ("count", "t", "integer", 3),
    ("nunique", "x", "integer", 2), ("first", "t", "string", "b"), ("last", "x", "float", 2.5),
    ("count", "empty", "integer", 0), ("first", "b", "bool", True),
])
def test_a_node_takes_one_value_out_of_a_table(engine, measure, column, kind, expected):
    result = alone(value("v", measure, kind, column), engine)
    assert result.status == "success", {node.node_id: node.message for node in result.nodes.values()}
    assert result.nodes["v"].value == expected and result.nodes["n"].values == {"v": expected}
    assert type(result.nodes["v"].value) is (float if kind == "float" else type(expected))
    assert (result.nodes["v"].rows, [column["name"] for column in result.nodes["v"].columns]) == (1, ["value"])
    got = result.data("out")["got"].to_list()
    assert len(got) == 4 and len(set(got)) == 1
    assert str(got[0])[:10] == expected if kind == "date" else got[0] == expected
    assert next(node for node in result.to_dict()["nodes"] if node["node_id"] == "v")["value"] == expected


@pytest.mark.parametrize("engine", ["pandas", "polars"])
@pytest.mark.parametrize("measure, column, kind, said", [
    ("only", "n", "integer", "4 rows"), ("max", "empty", "float", "no value"), ("mean", "x", "integer", "integer"),
    ("max", "t", "float", "float"), ("max", "nope", "float", "nope"), ("max", "n", "string", "string"),
    ("max", "n", "date", "date"), ("sum", "t", "float", "t"), ("first", "b", "integer", "integer"),
])
def test_a_value_that_is_not_there_or_is_not_of_its_type_fails(engine, measure, column, kind, said):
    result = alone(value("v", measure, kind, column), engine)
    assert statuses(result) == {"s": "success", "v": "failed", "n": "blocked", "out": "blocked"}
    assert said in result.nodes["v"].message


def test_a_date_with_a_time_is_not_a_date():
    data = pd.DataFrame({"d": pd.to_datetime(["2024-01-31 10:30"])})
    result = alone(value("v", "only", "date", "d"), data=data)
    assert result.nodes["v"].status == "failed" and "time" in result.nodes["v"].message


@pytest.mark.parametrize("engine", ["pandas", "polars"])
def test_the_only_value_of_a_table_of_one_row(engine):
    data = table(engine).head(1)
    assert alone(value("v", "only", "float", "x"), data=data).nodes["n"].values == {"v": 0.5}


def test_the_table_of_one_value_is_a_table(tmp_path):
    workflow = flow([source("s", "loans"), value("v")], [edge("s", "v")])
    result = wf.run_workflow(workflow, inputs=loans(tmp_path))
    assert result.data("v").to_dict("list") == {"value": [300.0]}


@pytest.mark.parametrize("config", [
    {}, {"measure": "max", "type": "float"}, {"column": "a", "type": "float"}, {"column": "a", "measure": "max"},
    {"column": "a", "measure": "best", "type": "float"}, {"column": "a", "measure": "max", "type": "number"},
    {"column": "a", "measure": "mean", "type": "string"}, {"column": "a", "measure": "count", "type": "bool"},
    {"column": 3, "measure": "max", "type": "float"},
])
def test_a_wrong_configuration(config):
    workflow = flow([source("s"), {"id": "v", "kind": "value", "config": config}], [edge("s", "v")])
    assert codes(workflow) == [("invalid_config", "v")]


def test_a_table_cannot_take_its_place_when_it_fails():
    for fallback in ("input", "connection"):
        node = {**value("v"), "on_error": {"fallback": fallback}}
        assert ("invalid_config", "v") in codes(flow([source("s"), node], [edge("s", "v")]))
    node = {**value("v"), "on_error": {"retries": 1}}
    assert codes(flow([source("s"), node], [edge("s", "v")])) == []


# -- the connection -----------------------------------------------------------------------------------------------

@pytest.mark.parametrize("target, code", [
    ({"node": "nope"}, "unknown_node"), ({"node": "v", "port": "result"}, "unknown_port"),
    ({"node": "s", "port": "dataset"}, "incompatible_type"), ({"node": "v"}, None),
])
def test_a_binding_goes_to_a_node_that_gives_a_value(target, code):
    workflow = beside(over(min_balance=target), value("v"))
    assert codes(workflow) == ([] if code is None else [(code, "n")])


@pytest.mark.parametrize("kind, fits", [("integer", True), ("float", False), ("string", False)])
def test_the_type_of_a_value_has_to_be_the_one_it_goes_into(kind, fits):
    node = bound(operation("n", "math_transform", column="balance", function="round"), digits=of("v"))
    assert codes(beside(node, value("v", "max", kind))) == ([] if fits else [("incompatible_type", "n")])


def test_a_value_does_not_go_where_a_table_does():
    workflow = flow([source("s"), value("v"), output("o")], [edge("s", "v"), edge("v", "o", source_port="value")])
    assert codes(workflow) == [("incompatible_type", "o")]


def test_values_make_cycles_too():
    first, second = over("balance > low", low=of("v")), value("v")
    workflow = flow([source("s"), first, second, output("o")], [edge("s", "n"), edge("n", "v"), edge("n", "o")])
    assert codes(workflow) == [("cycle", "n"), ("cycle", "v")]
    with pytest.raises(wf.WorkflowError) as error:
        wf.plan_nodes(workflow)
    assert error.value.code == "cycle"
    itself = flow([source("s"), over("balance > low", low=of("n"))], [edge("s", "n")])
    assert ("cycle", "n") in codes(itself)


def test_what_gives_a_value_goes_first():
    workflow = beside(over("balance > low", low=of("z")), value("z"))
    assert wf.plan_nodes(workflow) == ("s", "z", "n", "out")
    assert wf.plan_nodes(workflow, scope="until", targets=["n"]) == ("s", "z", "n")
    assert wf.plan_nodes(workflow, scope="branch", targets=["z"]) == ("s", "z", "n", "out")
    assert wf.descendants(workflow, ["z"]) == {"n", "out"}
    before = wf.node_digests(workflow)
    after = wf.node_digests(beside(over("balance > low", low=of("z")), value("z", "min")))
    assert sorted(node_id for node_id in before if before[node_id] != after[node_id]) == ["n", "out", "z"]


# -- running ------------------------------------------------------------------------------------------------------

@pytest.mark.parametrize("engine", ["pandas", "polars"])
@pytest.mark.parametrize("parallel", [1, 4])
def test_values_and_parameters_go_together(tmp_path, engine, parallel):
    node = over("balance < high and balance > `balance` * 0 + low", high=of("top"), low=param("low"))
    workflow = beside(node, value("top"), parameters=[declared("low", default=100)])
    options = {"engine": engine, "limits": {"parallel": parallel}}
    assert given(tmp_path, workflow, **options) == [2]
    assert given(tmp_path, workflow, parameters={"low": 0}, **options) == [1, 2]


def test_a_column_written_as_one_stays_a_column_when_values_come_from_both(tmp_path):
    node = over("`balance` >= balance and `low` > low", balance=of("top"), low=param("low"))
    first = operation("with_low", "derive", expressions={"low": "loan_id"})
    workflow = flow([source("s", "loans"), first, value("top"), node, output("out")],
                    [edge("s", "with_low"), edge("s", "top"), edge("with_low", "n"), edge("n", "out")],
                    [declared("low", default=1)])
    assert given(tmp_path, workflow) == [3]


@pytest.mark.parametrize("keep", ["all", "results"])
@pytest.mark.parametrize("memory", [None, 0])
def test_a_value_is_known_without_computing_it_again(tmp_path, keep, memory):
    workflow, inputs, cache = beside(over(min_balance=of("v")), value("v", "mean")), loans(tmp_path), wf.MemoryCache()
    options = {"inputs": inputs, "cache": cache, "keep": keep, "limits": {"memory_mb": memory}}
    first, second = wf.run_workflow(workflow, **options), wf.run_workflow(workflow, **options)
    assert computed(first) == ["n", "s", "v"]
    # with no memory, a run that keeps every table has to make it again
    assert second.nodes["v"].cached is not (keep == "all" and memory == 0) and second.nodes["v"].value == 200
    assert second.nodes["n"].values == {"min_balance": 200} == first.nodes["n"].values
    document = workflow.document
    next(node for node in document["definition"]["nodes"] if node["id"] == "n")["config"]["kwargs"]["keep"] = False
    changed = wf.run_workflow(wf.parse_workflow(document), **options)
    assert changed.nodes["v"].cached == second.nodes["v"].cached and not changed.nodes["n"].cached
    assert [row[0] for row in records(changed.data("out"), "loan_id")] == [1, 2]


def test_a_value_kept_on_disk_is_used_by_the_next_session(tmp_path):
    workflow, inputs = beside(over(min_balance=of("v")), {**value("v", "mean"), "cache": "disk"}), loans(tmp_path)

    def run():
        return wf.run_workflow(workflow, inputs=inputs, cache=wf.MemoryCache(disk=wf.DiskCache(tmp_path / "cache")))

    assert not run().nodes["v"].cached
    again = run()
    assert again.nodes["v"].cached and again.nodes["n"].values == {"min_balance": 200}
    assert again.status == "success"


def test_a_value_of_a_sample_is_approximate(tmp_path):
    result = wf.run_workflow(beside(over(min_balance=of("v")), value("v")), inputs=loans(tmp_path), mode="preview",
                             sample_rows=2)
    assert result.nodes["v"].value == 200 and result.nodes["v"].approximate and result.nodes["n"].approximate
    alone_ = wf.run_workflow(chain(operation("n", "filter_rows", where="balance > 1")), inputs=loans(tmp_path),
                             mode="preview", sample_rows=2)
    assert not alone_.nodes["n"].approximate


def test_a_value_that_fails_stops_only_what_uses_it(tmp_path):
    workflow = beside(over(min_balance=of("v")), value("v", column="nope"))
    document = workflow.document
    document["definition"]["nodes"].append(output("rest"))
    document["definition"]["edges"].append(edge("s", "rest"))
    result = wf.run_workflow(wf.parse_workflow(document), inputs=loans(tmp_path), error_policy="fail_branch")
    assert result.status == "partial"
    assert statuses(result) == {"s": "success", "v": "failed", "n": "blocked", "out": "blocked", "rest": "success"}


def test_the_engine_of_a_node_is_not_the_one_of_its_values(tmp_path):
    engines = {**value("v"), "config": {**value("v")["config"], "engine": "polars"}}
    result = wf.run_workflow(beside(over(min_balance=of("v")), engines), inputs=loans(tmp_path), engine="pandas")
    assert result.nodes["v"].engine == "polars" and result.nodes["n"].engine == "pandas"
    assert result.nodes["n"].conversions == [] and result.nodes["out"].rows == 0


@pytest.mark.parametrize("kind, measure, column", [
    ("float", "mean", "balance"), ("integer", "max", "loan_id"), ("string", "max", "name"), ("date", "max", "day"),
    ("bool", "first", "ok"),
])
@pytest.mark.parametrize("engine", ["pandas", "polars"])
def test_a_frozen_value_is_the_one_it_was(tmp_path, kind, measure, column, engine):
    data = pd.DataFrame({"loan_id": [1, 2], "balance": [1.0, 2.0], "name": ["a", "b"], "ok": [True, False],
                         "day": pd.to_datetime(["2024-01-31", "2024-02-29"])})
    data.to_parquet(tmp_path / "loans.parquet")
    user = bound(operation("n", "derive", expressions={"got": "v"}), v=of("v"))
    workflow = beside(user, value("v", measure, kind, column))
    inputs = {"loans": str(tmp_path / "loans.parquet")}
    result = wf.run_workflow(workflow, inputs=inputs, engine=engine)
    frozen = wf.set_snapshot(workflow, "v", wf.take_snapshot(result, "v", tmp_path / "kept"))
    assert codes(frozen) == [] and wf.snapshot_states(frozen, inputs=inputs)["v"].outdated is False
    data.assign(balance=9.0, loan_id=9, name="z", ok=False).to_parquet(tmp_path / "loans.parquet")
    for cache in (None, wf.MemoryCache()):
        for _ in range(2):
            again = wf.run_workflow(frozen, inputs=inputs, engine=engine, cache=cache)
            assert again.status == "success", again.nodes["n"].message
            assert again.nodes["n"].values == result.nodes["n"].values
    assert wf.snapshot_states(frozen, inputs=inputs)["v"].outdated is True


def test_what_a_node_would_give_depends_on_its_values(tmp_path):
    inputs = loans(tmp_path)
    one, other = (beside(over(min_balance=of("v")), value("v", measure)) for measure in ("min", "max"))
    prints = [wf.node_fingerprint(workflow, "n", inputs=inputs) for workflow in (one, other, one)]
    assert prints[0] and prints[0] == prints[2] != prints[1]


def test_a_value_node_stays_outside_a_subpipeline():
    workflow = flow([source("s"), operation("a"), value("v")], [edge("s", "a"), edge("a", "v")])
    with pytest.raises(wf.WorkflowError) as error:
        wf.collapse_to_subpipeline(workflow, ["a", "v"])
    assert error.value.code == "not_linear"


def test_an_interface_can_offer_the_node():
    item = next(item for item in wf.describe_nodes() if item["kind"] == "value")
    assert [port["name"] for port in item["inputs"]] == ["input"] and item["outputs"][0]["name"] == "value"
    assert item["measures"][0] == {"name": "only", "types": list(wf.PARAMETER_TYPES), "column": True}
    assert {"name": "size", "types": ["float", "integer"], "column": False} in item["measures"]
    assert wf.node_ports(value("v", kind="date"))["outputs"][0]["type"] == "date"
    # the ports of a node do not depend on where its values come from
    assert wf.node_ports(over())["inputs"][0]["name"] == "input" and node_of(chain(over()))["bindings"]


def test_a_value_of_a_sample_makes_approximate_what_uses_it(tmp_path):
    """The table of the node is whole, but the value it is filtered with is not that of all the rows."""
    few = pd.DataFrame({"x": [150, 250]})
    many = pd.DataFrame({"balance": [100, 200, 300, 400]})
    workflow = flow([source("s1"), source("s2"), value("v"), over("x < low", low=of("v")), output("out")],
                    [edge("s1", "v"), edge("s2", "n"), edge("n", "out")])
    result = wf.run_workflow(workflow, inputs={"s1": many, "s2": few}, mode="preview", sample_rows=2)
    assert not result.nodes["s2"].sample and result.nodes["n"].sample and result.nodes["n"].approximate
    whole = wf.run_workflow(workflow, inputs={"s1": many, "s2": few})
    assert not whole.nodes["n"].sample and (result.nodes["n"].rows, whole.nodes["n"].rows) == (1, 2)


def test_a_parameter_of_the_operation_that_comes_from_a_node(tmp_path):
    node = bound(operation("n", "math_transform", column="balance", function="round"), digits=of("v"))
    workflow = beside(node, value("v", "size", "integer", None))
    for mode in ("full", "preview"):
        result = wf.run_workflow(workflow, inputs=loans(tmp_path), mode=mode, sample_rows=2)
        assert result.status == "success" and result.nodes["n"].values == {"digits": 3 if mode == "full" else 2}
