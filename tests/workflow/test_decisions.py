"""``if`` and ``switch``: which branch runs, and what is left out."""

import threading

import pandas as pd
import polars as pl
import pytest

from databroom import workflow as wf
from tests.workflow.bound import declared, of, param, value
from tests.workflow.branching import (ROWS, assert_, branch, by_conditions, by_value, failed, if_, measured, ran, run)
from tests.workflow.graphs import codes, edge, flow, join, operation, output, source
from tests.workflow.runs import loans, statuses

TABLE = {"loan_id": [1, 2, 3], "balance": [100.0, 200.0, 300.0], "segment": ["Retail"] * 3}


def data(engine="pandas", **columns):
    return pd.DataFrame({**TABLE, **columns}) if engine == "pandas" else pl.DataFrame({**TABLE, **columns})


def two_ways(node, parameters=()):
    """The loans go through ``node`` ("d"), to "yes" or to "no", and each one to an output of its own."""
    ports = ("true", "false") if node["kind"] == "if" else [f"case:{case['id']}" for case in node["config"]["cases"]]
    ends = ["yes", "no", "third"][:len(ports)]
    return flow([source("s", "loans"), node, *[operation(end) for end in ends],
                 *[output(f"out_{end}") for end in ends]],
                [edge("s", "d"), *[branch("d", port, end) for port, end in zip(ports, ends)],
                 *[edge(end, f"out_{end}") for end in ends]], parameters)


# -- if -----------------------------------------------------------------------------------------------------------

@pytest.mark.parametrize("engine", ["pandas", "polars"])
@pytest.mark.parametrize("condition, bindings, chosen", [
    ("n_rows > 0", {"n_rows": ROWS}, "true"), ("n_rows > 3", {"n_rows": ROWS}, "false"),
    ("top >= 300 and mean < 500", {"top": measured("max", "balance"), "mean": measured("mean", "balance")}, "true"),
    ("segment == 'Retail'", {"segment": measured("first", "segment", "string")}, "true"),
    ("total > limit", {"total": measured("sum", "balance"), "limit": {"value": 1000}}, "false"),
])
def test_it_chooses_one_of_its_two_outputs(engine, condition, bindings, chosen):
    result = run(two_ways(if_("d", condition, **bindings)), {"loans": data(engine)})
    one, other = ("yes", "no") if chosen == "true" else ("no", "yes")
    assert ran(result) == {"success": {"s", "d", one, f"out_{one}"}, "skipped": {other, f"out_{other}"}}
    assert result.status == "success" and result.nodes["d"].decision == {"port": chosen, "also": []}
    assert result.nodes[other].omitted_by == {"node": "d", "port": chosen}
    assert result.outputs == {f"out_{one}": f"out_{one}"} and result.skipped_outputs == {f"out_{other}": f"out_{other}"}
    assert result.data(f"out_{one}")["loan_id"].to_list() == [1, 2, 3]
    assert result.nodes["d"].rows == 3 and result.data("d").shape == (3, 3)
    with pytest.raises(wf.WorkflowError, match="'d' chose another branch"):
        result.data(other)


def test_its_condition_can_use_parameters_and_values_of_other_nodes():
    node = if_("d", "top > limit * 2", top=of("v"), limit=param("limit"))
    workflow = flow([source("s", "loans"), value("v"), node, output("yes"), output("no")],
                    [edge("s", "v"), edge("s", "d"), branch("d", "true", "yes"), branch("d", "false", "no")],
                    [declared("limit", default=100)])
    result = run(workflow, {"loans": data()})
    assert result.outputs == {"yes": "yes"} and result.nodes["d"].values == {"limit": 100, "top": 300.0}
    assert run(workflow, {"loans": data()}, parameters={"limit": 150}).outputs == {"no": "no"}


def test_an_output_may_not_be_connected():
    workflow = flow([source("s", "loans"), if_("d", "n_rows > 10"), output("out")], [
        edge("s", "d"), branch("d", "true", "out")])
    result = run(workflow, {"loans": data()})
    assert result.status == "success" and statuses(result) == {"s": "success", "d": "success", "out": "skipped"}


@pytest.mark.parametrize("condition, bindings, said", [
    ("limit > 5", {"limit": param("limit")}, "'limit' has no value"),
    ("not (limit > 5)", {"limit": param("limit")}, "'limit' has no value"),
    ("n_rows / 0 > 1", {"n_rows": ROWS}, "gives no value"),
    ("top > 5", {"top": measured("max", "balance")}, "no value"),
    ("top > 5", {"top": measured("max", "nope")}, "nope"),
])
def test_what_cannot_be_told_is_not_taken_for_false(condition, bindings, said):
    workflow = two_ways(if_("d", condition, **bindings), [declared("limit", nullable=True)])
    empty = data().head(0) if "top" in bindings else data()
    result = run(workflow, {"loans": empty})
    assert said in failed(result, "d") and result.status == "failed"


def test_a_missing_value_can_be_said_what_to_do_with():
    node = if_("d", "is_null(limit) or limit > 5", limit=param("limit"))
    result = run(two_ways(node, [declared("limit", nullable=True)]), {"loans": data()})
    assert result.nodes["d"].decision["port"] == "true"


def test_when_it_fails_its_branches_are_blocked_and_not_skipped():
    result = run(two_ways(if_("d", "top > 5", top=measured("max", "nope"))), {"loans": data()},
                 error_policy="fail_branch")
    assert ran(result) == {"success": {"s"}, "failed": {"d"}, "blocked": {"yes", "no", "out_yes", "out_no"}}


@pytest.mark.parametrize("node, code", [
    (if_("d", ""), "invalid_config"), (if_("d", "n_rows"), None), (if_("d", "n_rows + 1"), "invalid_config"),
    (if_("d", "balance > 5"), "invalid_config"), (if_("d", "n_rows >"), "invalid_config"),
    (if_("d", "n_rows > 1", n_rows=ROWS, other=ROWS), "invalid_config"),
    (if_("d", "n_rows > 1", n_rows=measured("size", kind="string")), "invalid_config"),
    (if_("d", "n_rows > 1", n_rows=measured("max")), "invalid_config"),
    (if_("d", "n_rows > 1", n_rows=measured("best", "a")), "invalid_config"),
    (if_("d", "name > 1", name=measured("first", "a", "string")), "incompatible_type"),
    ({**if_("d"), "on_error": {"retries": 1}}, "invalid_config"),
    ({**if_("d"), "snapshot": {"path": "a.parquet", "sha256": "0" * 64}}, "invalid_config"),
    ({**if_("d"), "config": {"condition": "n_rows > 0", "engine": "polars"}}, "invalid_config"),
])
def test_a_wrong_configuration(node, code):
    workflow = flow([source("s"), node], [edge("s", "d")])
    found = [item for item in codes(workflow)]
    assert found == ([] if code is None else [(code, "d")])


@pytest.mark.parametrize("node", [
    if_("d", "n_rows >", n_rows=ROWS), by_conditions("d", {"n_rows": ROWS}, a="n_rows > 1", b="n_rows = 2"),
    assert_("d", {"type": "table", "expr": "n_rows >", "severity": "critical"}, n_rows=ROWS)])
def test_what_cannot_be_read_is_said_before_its_values(node):
    problem, = wf.check_graph(flow([source("s"), node], [edge("s", "d")]))
    assert problem.code == "invalid_config" and "yntax" in problem.message and "nothing uses" not in problem.message


def test_a_measure_is_only_for_nodes_that_look_at_their_table():
    node = {**operation("n", "filter_rows", where="balance > top"), "bindings": {"top": measured("max", "balance")}}
    assert codes(flow([source("s"), node], [edge("s", "n")])) == [("invalid_config", "n")]


# -- switch by value ------------------------------------------------------------------------------------------------

@pytest.mark.parametrize("segment, chosen", [("Retail", "case:a"), ("SME", "case:b"), ("Corporate", "case:b"),
                                             ("retail", "other"), ("Private", "other")])
def test_by_value_it_compares_as_they_are(segment, chosen):
    node = by_value("d", param("segment"), a=["Retail"], b=["SME", "Corporate"])
    workflow = flow([source("s", "loans"), node, output("a"), output("b"), output("rest")], [
        edge("s", "d"), branch("d", "case:a", "a"), branch("d", "case:b", "b"), branch("d", "other", "rest")],
        [declared("segment", "string")])
    result = run(workflow, {"loans": data()}, parameters={"segment": segment})
    assert result.nodes["d"].decision == {"port": chosen, "also": []}
    assert set(result.outputs) == {{"case:a": "a", "case:b": "b", "other": "rest"}[chosen]}
    assert result.nodes["d"].values == {"value": segment}


@pytest.mark.parametrize("kind, values, given, chosen", [
    ("integer", [1, 2], 2, "case:a"), ("bool", [True], True, "case:a"), ("bool", [True], False, "other"),
    ("date", ["2026-01-31"], "2026-01-31", "case:a"),
])
def test_by_value_of_every_type(kind, values, given, chosen):
    node = by_value("d", param("p"), a=values)
    workflow = flow([source("s", "loans"), node, output("a"), output("rest")],
                    [edge("s", "d"), branch("d", "case:a", "a"), branch("d", "other", "rest")], [declared("p", kind)])
    assert run(workflow, {"loans": data()}, parameters={"p": given}).nodes["d"].decision["port"] == chosen


def test_by_value_of_a_measure_and_nothing_connected_to_other():
    node = by_value("d", measured("first", "segment", "string"), a=["SME"], b=["Private"])
    result = run(two_ways(node), {"loans": data()})
    assert "'other'" in failed(result, "d") and "'Retail'" in failed(result, "d")
    assert result.nodes["d"].values == {"value": "Retail"}


def test_by_value_of_nothing():
    node = by_value("d", param("p"), a=["x"])
    workflow = flow([source("s", "loans"), node, output("rest")], [edge("s", "d"), branch("d", "other", "rest")],
                    [declared("p", "string", nullable=True)])
    assert "no value" in failed(run(workflow, {"loans": data()}), "d")


@pytest.mark.parametrize("cases, bound, code", [
    ({"a": ["x"], "b": ["y", "x"]}, "string", "invalid_config"), ({"a": ["x", "x"]}, "string", "invalid_config"),
    ({"a": []}, "string", "invalid_config"), ({}, "string", "invalid_config"),
    ({"a": [1.5]}, "string", "invalid_config"), ({"a": [1]}, "string", "invalid_config"),
    ({"a": ["x"]}, "integer", "invalid_config"), ({"a": ["x", 1]}, "string", "invalid_config"),
    ({"a": ["2026-13-01"]}, "date", "invalid_config"), ({"a": [1]}, "float", "incompatible_type"),
    ({"a": [1], "b": [True]}, "integer", "invalid_config"),
])
def test_wrong_cases_of_values(cases, bound, code):
    workflow = flow([source("s"), by_value("d", param("p"), **cases)], [edge("s", "d")], [declared("p", bound)])
    assert (code, "d") in codes(workflow)


def test_the_choices_of_a_parameter_without_a_case_are_said():
    node = by_value("d", param("p"), a=["x"], b=["y"])
    workflow = flow([source("s"), node], [edge("s", "d")], [declared("p", "string", choices=["x", "y", "z"])])
    assert codes(workflow) == []
    notice, = wf.graph_notices(workflow)
    assert (notice.code, notice.node_id) == ("choices_without_case", "d") and notice.values == ("z",)
    assert "'z'" in notice.message
    assert wf.graph_notices(two_ways(if_("d"))) == []


# -- switch by conditions --------------------------------------------------------------------------------------------

RANGES = {"low": "total < 100", "middle": "total < 1000", "high": "total >= 500"}


@pytest.mark.parametrize("balance, chosen, also", [
    ([10.0, 20.0, 30.0], "case:low", ["case:middle"]), ([100.0, 200.0, 300.0], "case:middle", ["case:high"]),
    ([100.0, 100.0, 200.0], "case:middle", []), ([1000.0, 0.5, 0.0], "case:high", []),
])
def test_the_first_condition_that_is_met_wins(balance, chosen, also):
    node = by_conditions("d", {"total": measured("sum", "balance")}, **RANGES)
    result = run(two_ways(node), {"loans": data(balance=balance)})
    assert result.nodes["d"].decision == {"port": chosen, "also": also}


def test_a_condition_that_cannot_be_told_stops_it_only_before_the_winner():
    parameters = [declared("p", nullable=True)]
    bindings = {"n_rows": ROWS, "p": param("p")}
    first = by_conditions("d", bindings, a="p > 1", b="n_rows > 0")
    assert "case 'a'" in failed(run(two_ways(first, parameters), {"loans": data()}), "d")
    later = by_conditions("d", bindings, a="n_rows > 0", b="p > 1")
    assert run(two_ways(later, parameters), {"loans": data()}).nodes["d"].decision == {"port": "case:a", "also": []}


def test_no_condition_is_met():
    node = by_conditions("d", {"n_rows": ROWS}, a="n_rows > 5")
    assert "'other'" in failed(run(two_ways(node), {"loans": data()}), "d")
    workflow = flow([source("s", "loans"), node, output("rest")], [edge("s", "d"), branch("d", "other", "rest")])
    assert run(workflow, {"loans": data()}).outputs == {"rest": "rest"}


@pytest.mark.parametrize("cases", [
    {"a": "n_rows > 1", "b": "n_rows  >  1"}, {"a": "n_rows"[:0]}, {"a": "n_rows > 1", "b": "nope > 1"},
])
def test_wrong_cases_of_conditions(cases):
    assert codes(flow([source("s"), by_conditions("d", {"n_rows": ROWS}, **cases)], [edge("s", "d")])) == [
        ("invalid_config", "d")]


@pytest.mark.parametrize("config", [
    {}, {"mode": "other", "cases": []}, {"mode": "value", "cases": [{"values": ["x"]}]},
    {"mode": "value", "cases": [{"id": "a", "values": ["x"]}, {"id": "a", "values": ["y"]}]},
    {"mode": "value", "cases": [{"id": "a", "label": 3, "values": ["x"]}]}, {"mode": "value", "cases": "x"},
])
def test_a_switch_wrongly_configured(config):
    node = {"id": "d", "kind": "switch", "config": config, "bindings": {"value": param("p")}}
    assert ("invalid_config", "d") in codes(flow([source("s"), node], [edge("s", "d")], [declared("p", "string")]))


def test_a_connection_from_a_case_that_is_not_there():
    workflow = flow([source("s"), by_value("d", param("p"), a=["x"]), output("out")],
                    [edge("s", "d"), branch("d", "case:gone", "out")], [declared("p", "string")])
    assert codes(workflow) == [("unknown_port", "d"), ("missing_input", "out")]


# -- what is left out -----------------------------------------------------------------------------------------------

def with_a_join():
    """"other" only feeds the branch "true" of the decision, and "both" also something else."""
    return flow([source("s", "loans"), source("sOther", "other"), source("sBoth", "both"), operation("clean"),
                 if_("d", "n_rows > 10"), join("j", on=["loan_id"]), join("j2", on=["loan_id"], suffix="_b"),
                 output("out"), output("always")],
                [edge("s", "d"), edge("sOther", "clean"), branch("d", "true", "j", "left"), edge("clean", "j", "right"),
                 edge("j", "j2", "left"), edge("sBoth", "j2", "right", "dataset"), edge("j2", "out"),
                 edge("sBoth", "always", source_port="dataset")])


@pytest.mark.parametrize("parallel", [1, 4])
def test_what_only_feeds_a_branch_left_out_is_not_computed(parallel):
    inputs = {"loans": data(), "other": data()[["loan_id"]], "both": data()[["loan_id"]]}
    result = run(with_a_join(), inputs, limits={"parallel": parallel})
    assert ran(result) == {"success": {"s", "d", "sBoth", "always"}, "skipped": {"sOther", "clean", "j", "j2", "out"}}
    assert {node.omitted_by["node"] for node in result.nodes.values() if node.status == "skipped"} == {"d"}
    order = wf.plan_nodes(with_a_join())
    assert order.index("d") < order.index("sOther") and order.index("sBoth") < order.index("always")


def test_the_file_of_a_branch_left_out_may_not_be_there(tmp_path):
    nodes = with_a_join().document
    for node in nodes["definition"]["nodes"]:
        if node["id"] == "sOther":
            node["config"]["definition"] = {"path": "gone.csv"}
    workflow = wf.parse_workflow(nodes)
    inputs = {"loans": data(), "both": data()[["loan_id"]]}
    assert run(workflow, inputs, base_dir=tmp_path).status == "success"
    result = run(workflow, {**inputs, "loans": pd.concat([data()] * 4)}, base_dir=tmp_path)
    assert "gone.csv" in failed(result, "sOther")


def test_two_decisions_that_only_feed_the_same_join_do_not_wait_for_each_other():
    workflow = flow([source("s1"), source("s2"), if_("d1"), if_("d2", "n_rows > 10"), join("j", on=["loan_id"]),
                     output("out")],
                    [edge("s1", "d1"), edge("s2", "d2"), branch("d1", "true", "j", "left"),
                     branch("d2", "true", "j", "right"), edge("j", "out")])
    for parallel in (1, 4):
        result = run(workflow, {"s1": data(), "s2": data()}, limits={"parallel": parallel})
        assert result.status == "success" and result.nodes["out"].status == "skipped"
        assert result.nodes["out"].omitted_by == {"node": "d2", "port": "false"}


def test_a_decision_inside_a_branch_left_out():
    workflow = flow([source("s", "loans"), if_("d", "n_rows > 10"), if_("inner"), output("a"), output("b"),
                     output("c")],
                    [edge("s", "d"), branch("d", "true", "inner"), branch("d", "false", "c"),
                     branch("inner", "true", "a"), branch("inner", "false", "b")])
    result = run(workflow, {"loans": data()})
    assert statuses(result) == {"s": "success", "d": "success", "c": "success", "inner": "skipped", "a": "skipped",
                                "b": "skipped"}
    assert result.nodes["a"].omitted_by == {"node": "d", "port": "false"}


def test_a_value_taken_in_a_branch_left_out_leaves_out_what_uses_it():
    user = {**operation("n", "filter_rows", where="balance > top"), "bindings": {"top": of("v")}}
    workflow = flow([source("s", "loans"), if_("d", "n_rows > 10"), value("v"), user, output("out")],
                    [edge("s", "d"), branch("d", "true", "v"), edge("s", "n"), edge("n", "out")])
    result = run(workflow, {"loans": data()})
    assert ran(result) == {"success": {"s", "d"}, "skipped": {"v", "n", "out"}}


def test_a_target_in_a_branch_left_out_is_skipped_in_a_full_run():
    result = run(two_ways(if_("d")), {"loans": data()}, scope="until", targets=["no"])
    assert result.status == "success" and result.nodes["no"].status == "skipped"


def test_the_nodes_of_a_branch_are_not_tried_again_nor_replaced():
    nodes = [source("s", "loans"), source("s2", "loans"), if_("d", "n_rows > 10"),
             {**operation("n"), "on_error": {"retries": 3, "fallback": "connection"}}, output("out")]
    workflow = flow(nodes, [edge("s", "d"), branch("d", "true", "n"), edge("s2", "n", "fallback"), edge("n", "out")])
    result = run(workflow, {"loans": data()})
    assert result.nodes["n"].status == "skipped" and result.nodes["n"].failures == []
    assert result.nodes["s2"].status == "skipped"


def test_an_alternative_in_a_branch_left_out_cannot_be_used():
    broken = {**operation("n", "filter_rows", where="nope > 1"), "on_error": {"fallback": "connection"}}
    workflow = flow([source("s", "loans"), if_("d", "n_rows > 10"), broken, output("out")],
                    [edge("s", "d"), edge("s", "n"), branch("d", "true", "n", "fallback"), edge("n", "out")])
    assert "chose another branch" in failed(run(workflow, {"loans": data()}), "n")


# -- frozen nodes ---------------------------------------------------------------------------------------------------

def test_freezing_a_node_does_not_take_it_out_of_its_branch(tmp_path):
    workflow = two_ways(if_("d", "n_rows > limit", n_rows=ROWS, limit=param("limit")), [declared("limit", default=0)])
    first = run(workflow, {"loans": data()})
    frozen = wf.set_snapshot(workflow, "yes", wf.take_snapshot(first, "yes", tmp_path))
    assert run(frozen, {"loans": data()}).outputs == {"out_yes": "out_yes"}
    other = run(frozen, {"loans": data()}, parameters={"limit": 10})
    assert ran(other) == {"success": {"s", "d", "no", "out_no"}, "skipped": {"yes", "out_yes"}}
    until = run(frozen, {"loans": data()}, parameters={"limit": 10}, scope="until", targets=["out_yes"])
    assert set(until.nodes) == {"s", "d", "yes", "out_yes"} and until.nodes["yes"].status == "skipped"


# -- previews -------------------------------------------------------------------------------------------------------

def test_a_preview_says_that_it_decided_on_the_first_rows():
    result = run(two_ways(if_("d", "n_rows > 2")), {"loans": data()}, mode="preview", sample_rows=2)
    assert result.nodes["d"].decision["port"] == "false" and [item["code"] for item in result.warnings] == [
        "decided_on_sample"]
    assert run(two_ways(if_("d")), {"loans": data()}, mode="preview", sample_rows=5).warnings == []
    by_parameter = two_ways(if_("d", "p > 1", p=param("p")), [declared("p", default=2)])
    assert run(by_parameter, {"loans": data()}, mode="preview", sample_rows=2).warnings == []


def test_a_preview_of_one_node_shows_it_as_if_it_had_been_chosen():
    workflow = two_ways(if_("d"))
    result = run(workflow, {"loans": data()}, mode="preview", scope="until", targets=["no"])
    assert statuses(result) == {"s": "success", "d": "success", "no": "success"}
    assert result.nodes["no"].omitted_by == {"node": "d", "port": "true"} and result.nodes["d"].omitted_by is None
    assert result.nodes["d"].decision["port"] == "true" and len(result.data("no")) == 3
    assert run(workflow, {"loans": data()}, mode="preview").nodes["no"].status == "skipped"


def test_a_preview_inside_two_branches_left_out():
    workflow = flow([source("s", "loans"), if_("d", "n_rows > 10"), if_("inner", "n_rows > 20"), operation("n"),
                     source("s2", "loans"), join("j", on=["loan_id"])],
                    [edge("s", "d"), branch("d", "true", "inner"), branch("inner", "true", "n"),
                     edge("n", "j", "left"), edge("s2", "j", "right")])
    result = run(workflow, {"loans": data()}, mode="preview", scope="until", targets=["j"])
    assert set(statuses(result).values()) == {"success"}
    assert result.nodes["j"].omitted_by == {"node": "d", "port": "false"}
    assert result.nodes["inner"].omitted_by == {"node": "d", "port": "false"} and result.nodes["s2"].omitted_by is None


def test_a_preview_of_what_needs_both_branches_leaves_it_out():
    workflow = flow([source("s", "loans"), if_("d"), join("j", on=["loan_id"])],
                    [edge("s", "d"), branch("d", "true", "j", "left"), branch("d", "false", "j", "right")])
    result = run(workflow, {"loans": data()}, mode="preview", scope="until", targets=["j"])
    assert result.nodes["j"].status == "skipped"


# -- cache ----------------------------------------------------------------------------------------------------------

def test_a_decision_is_not_made_again(tmp_path):
    workflow, cache = two_ways(if_("d", "top > 5", top=measured("max", "balance"))), wf.MemoryCache()
    inputs = loans(tmp_path)
    first, second = run(workflow, inputs, cache=cache), run(workflow, inputs, cache=cache)
    assert not first.nodes["d"].cached and second.nodes["d"].cached and second.nodes["yes"].cached
    assert second.nodes["d"].decision == first.nodes["d"].decision and second.nodes["d"].values == {"top": 300.0}
    assert statuses(first) == statuses(second)


def test_a_branch_is_computed_again_only_when_its_data_is_other(tmp_path):
    cache, inputs = wf.MemoryCache(), loans(tmp_path)
    parameters = [declared("p", default=1)]
    workflow = two_ways(if_("d", "n_rows > p", n_rows=ROWS, p=param("p")), parameters)
    run(workflow, inputs, cache=cache)
    again = run(workflow, inputs, cache=cache, parameters={"p": 2})
    assert not again.nodes["d"].cached and again.nodes["yes"].cached
    other = run(workflow, inputs, cache=cache, parameters={"p": 30})
    assert other.nodes["yes"].status == "skipped" and other.nodes["no"].cached  # it does the same as "yes"


def test_a_decision_is_known_from_the_disk(tmp_path):
    inputs = loans(tmp_path)
    for expected in (False, True):
        cache = wf.MemoryCache(disk=wf.DiskCache(tmp_path / "cache"))
        result = run(two_ways(if_("d", "top > 5", top=measured("max", "balance"))), inputs, cache=cache, keep="results")
        assert result.nodes["d"].cached is expected and len(result.data("out_yes")) == 3


def test_a_changed_decision_makes_old_what_is_after_it():
    one, other = two_ways(if_("d")), two_ways(if_("d", "n_rows > 1"))
    before, after = wf.node_digests(one), wf.node_digests(other)
    assert {node_id for node_id in before if before[node_id] != after[node_id]} == {"d", "yes", "no", "out_yes",
                                                                                  "out_no"}
    assert wf.semantic_digest(one) != wf.semantic_digest(other)


def test_its_nodes_run_in_several_threads():
    names, wait = set(), threading.Barrier(2, timeout=20)

    def progress(node_id, status):
        names.add((node_id, status))

    workflow = two_ways(if_("d"))
    result = run(workflow, {"loans": data()}, limits={"parallel": 4}, progress=progress)
    assert result.status == "success" and ("no", "skipped") in names and ("no", "running") not in names
    wait.abort()


def test_the_record_of_a_run_says_what_was_decided():
    import json

    said = json.loads(json.dumps(run(two_ways(if_("d")), {"loans": data()}).to_dict()))
    nodes = {node["node_id"]: node for node in said["nodes"]}
    assert nodes["d"]["decision"] == {"port": "true", "also": []} and nodes["no"]["status"] == "skipped"
    assert nodes["no"]["omitted_by"] == {"node": "d", "port": "true"}
    assert said["skipped_outputs"] == {"out_no": "out_no"}
