"""``assert``: the rules a table has to meet for the workflow to go on with it."""

import json
import re
from pathlib import Path

import pandas as pd
import polars as pl
import pytest

from databroom import workflow as wf
from tests.workflow.bound import declared, of, param, value
from tests.workflow.branching import ROWS, assert_, branch, failed, if_, measured, ran, run
from tests.workflow.graphs import codes, edge, flow, operation, output, source

ENGINES = ["pandas", "polars"]
NOT_NULL = {"type": "not_null", "column": "x"}
HAS_ROWS = {"type": "table", "name": "has rows", "expr": "n_rows > 0", "severity": "critical"}


def data(engine="pandas", **columns):
    table = {"k": [1, 2, 3, 4, 4], "x": [1.0, 2.0, None, 4.0, 5.0], "t": ["a", "b", "c", "d", None], **columns}
    return pd.DataFrame(table) if engine == "pandas" else pl.DataFrame(table)


def checked(*checks, parameters=(), more=(), **bindings):
    """The table goes through an assert ("a") to the output "out", and its report to the output "report"."""
    return flow([source("s"), assert_("a", *checks, **bindings), output("out"), output("report")],
                [edge("s", "a"), edge("a", "out", source_port="data"), edge("a", "report", source_port="report"),
                 *more], parameters)


def results(result):
    return [(item["name"], item["severity"], item["n_failed"]) for item in result.nodes["a"].checks]


@pytest.mark.parametrize("engine", ENGINES)
def test_a_table_that_meets_its_rules_goes_on_as_it_is(engine):
    table = data(engine)
    result = run(checked({"type": "not_null", "column": "k"}, HAS_ROWS, n_rows=ROWS), {"s": table})
    assert result.status == "success" and result.warnings == [] and result.data("out").equals(table)
    assert results(result) == [("not_null_k", None, 0), ("has rows", None, None)]
    report = result.data("report")
    assert list(report.columns) == ["check", "type", "columns", "severity", "passed", "n_rows", "n_failed",
                                    "pct_failed", "reason"]
    assert report["check"].to_list() == ["not_null_k", "has rows"] and report["passed"].to_list() == [True, True]
    assert result.nodes["report"].engine == engine and result.nodes["a"].values == {"n_rows": 5}


@pytest.mark.parametrize("engine", ENGINES)
@pytest.mark.parametrize("limits, severity", [
    (None, "critical"), ({"critical": 0}, "critical"), ({"critical": 20}, None), ({"critical": 19.9}, "critical"),
    ({"warning": 10, "critical": 30}, "warning"), ({"warning": 10, "critical": 15}, "critical"),
    ({"warning": 20, "critical": 30}, None), ({"warning": 0}, "warning"), ({"info": 0}, "info"), ({"info": 50}, None),
])
def test_one_or_two_limits(engine, limits, severity):
    rule = NOT_NULL if limits is None else {**NOT_NULL, "limits": limits}
    result = run(checked(rule), {"s": data(engine)})
    assert results(result) == [("not_null_x", severity, 1)]
    assert (result.nodes["a"].status == "failed") == (severity == "critical")
    assert [item["code"] for item in result.warnings] == (["check_warning"] if severity == "warning" else [])


def test_a_critical_rule_stops_it_once_all_are_checked():
    workflow = checked(NOT_NULL, {"type": "unique", "columns": ["k"], "limits": {"warning": 0}},
                       {"type": "range", "column": "k", "max": 3, "limits": {"info": 0}})
    result = run(workflow, {"s": data()}, error_policy="fail_branch")
    assert result.status == "failed" and ran(result) == {"success": {"s"}, "failed": {"a"},
                                                         "blocked": {"out", "report"}}
    node = result.nodes["a"]
    assert node.code == "checks_failed" and "'not_null_x' (1 of 5 rows, 20 %)" in node.message
    assert results(result) == [("not_null_x", "critical", 1), ("unique_1", "warning", 2), ("range_k", "info", 2)]
    assert result.data("a", port="report")["passed"].to_list() == [False] * 3  # it is there to be seen
    assert len(result.data("s")) == 5


def test_an_error_is_not_a_rule_that_is_not_met():
    workflow = checked({**HAS_ROWS, "expr": "n_rows > top"}, n_rows=ROWS, top=of("v"), more=[edge("s", "v")])
    document = workflow.document
    document["definition"]["nodes"].append(value("v", column="nope"))
    result = run(wf.parse_workflow(document), {"s": data()}, error_policy="fail_branch")
    assert result.nodes["a"].status == "blocked"


@pytest.mark.parametrize("engine", ENGINES)
@pytest.mark.parametrize("rule, said", [
    ({"type": "not_null", "column": "gone"}, "gone"), ({"type": "range", "column": "t", "min": 3}, "checked"),
    ({"type": "table", "expr": "top > 1"}, "gone"), ({"type": "rule", "expr": "gone > 1"}, "gone"),
])
def test_a_rule_that_cannot_be_checked_is_not_met_and_the_others_are_checked(engine, rule, said):
    if rule["type"] != "table":
        rule = {**rule, "limits": {"warning": 1, "critical": 90}}
    bindings = {"top": measured("max", "gone")} if rule["type"] == "table" else {}
    result = run(checked(rule, {"type": "not_null", "column": "k"}, **bindings), {"s": data(engine)})
    first, second = result.nodes["a"].checks
    assert (first["passed"], first["severity"], first["n_failed"]) == (False, "critical", None)
    assert said in first["reason"] and second["passed"] and said in failed(result, "a")


@pytest.mark.parametrize("engine", ENGINES)
def test_an_empty_table(engine):
    unique = {"type": "unique", "columns": ["k"]}
    empty = data(engine).head(0)
    assert run(checked(unique), {"s": empty}).status == "success"
    result = run(checked(unique, HAS_ROWS, n_rows=ROWS), {"s": empty})
    assert "'has rows' (n_rows = 0)" in failed(result, "a")


@pytest.mark.parametrize("engine", ENGINES)
def test_every_type_of_rule(engine):
    table = data(engine, start=["2026-01-01"] * 5, end=["2026-01-02"] * 5, other=[1.0, 2.0, None, 4.0, 5.5])
    rules = [
        {"type": "not_null", "columns": ["k", "x"]}, {"type": "completeness", "column": "x", "threshold": 0.8},
        {"type": "unique", "columns": ["k"]}, {"type": "in_set", "column": "t", "values": ["a", "b", "c"]},
        {"type": "range", "column": "k", "min": 2}, {"type": "regex", "column": "t", "pattern": "[a-c]"},
        {"type": "dtype", "column": "k", "expected": "text"}, {"type": "rule", "expr": "k > x"},
        {"type": "temporal_order", "start": "start", "end": "end"}, {"type": "monotonic", "column": "k"},
        {"type": "compare", "a": "x", "b": "other", "tolerance": 0.1},
        {"type": "referential", "columns": ["k"], "other": "known"},
    ]
    rules = [rule if "threshold" in rule else {**rule, "limits": {"info": 0}} for rule in rules]
    workflow = flow([source("s"), source("s2"), assert_("a", *rules)], [
        edge("s", "a"), edge("s2", "a", "ref:known")])
    result = run(workflow, {"s": table, "s2": pd.DataFrame({"k": [1, 2, 3]})})
    assert result.status == "success", result.nodes["a"].message
    assert [item["n_failed"] for item in result.nodes["a"].checks] == [0, 1, 1, 2, 1, 1, 1, 5, 5, 0, 0, 1, 2]
    assert [item["check"] for item in result.nodes["a"].checks] == [0, 0, *range(1, 12)]
    assert (result.nodes["a"].conversions != []) == (engine == "polars")


def test_its_rules_can_use_values():
    rules = [{"type": "range", "column": "k", "max": {"expr": "limit"}, "limits": {"info": 0}},
             {"type": "rule", "expr": "x <= mean * 2", "limits": {"info": 0}},
             {"type": "table", "expr": "mean < limit", "severity": "warning"}]
    workflow = checked(*rules, limit=param("limit"), mean=measured("mean", "x"),
                       parameters=[declared("limit", "integer", default=2)])
    result = run(workflow, {"s": data()})
    assert results(result) == [("range_k", "info", 3), ("rule_1", "info", 1), ("table_3", "warning", None)]
    assert result.nodes["a"].values == {"limit": 2, "mean": 3.0}
    assert "mean = 3.0" in result.warnings[0]["message"]


@pytest.mark.parametrize("engine", ENGINES)
def test_the_rows_that_fail_can_be_seen(engine):
    rules = [NOT_NULL, {"type": "table", "expr": "n_rows > 1"}, {"type": "not_null", "columns": ["x", "t"]},
             {"type": "rule", "expr": "k < top"}, {"type": "not_null", "column": "gone"}]
    result = run(checked(*rules, n_rows=ROWS, top=measured("max", "k", "integer")), {"s": data(engine)})
    assert result.nodes["a"].status == "failed"

    def rows(*args, **options):
        return result.failing_rows("a", *args, **options)["k"].to_list()

    assert rows(0) == [3] and rows(2) == [3, 4] and rows(2, "t") == [4] and rows(3) == [4, 4]
    assert rows(3, offset=1) == [4] and list(result.failing_rows("a", 0).columns) == ["k", "x", "t"]
    for wrong in (1, 4, 5, -1):
        with pytest.raises(wf.WorkflowError) as raised:
            rows(wrong)
        assert raised.value.code == "invalid_request"
    with pytest.raises(wf.WorkflowError):
        result.failing_rows("s", 0)


def test_the_rows_that_fail_stay_with_the_results():
    workflow = flow([source("s"), operation("n"), assert_("a", {**NOT_NULL, "limits": {"warning": 0}}), output("out")],
                    [edge("s", "n"), edge("n", "a"), edge("a", "out", source_port="data")])
    result = run(workflow, {"s": data()}, keep="results")
    assert len(result.failing_rows("a", 0)) == 1


# -- what follows ---------------------------------------------------------------------------------------------------

def test_a_preview_marks_what_would_stop_and_goes_on():
    result = run(checked(NOT_NULL), {"s": data()}, mode="preview", sample_rows=4)
    assert result.status == "success" and len(result.data("out")) == 4
    warning, = result.warnings
    assert warning["code"] == "checks_failed" and warning["node_id"] == "a" and "full run" in warning["message"]
    assert result.nodes["report"].approximate and not result.nodes["out"].approximate


def test_another_table_can_take_its_place():
    node = {**assert_("a", NOT_NULL), "on_error": {"fallback": "connection"}}
    workflow = flow([source("s"), source("s2"), node, output("out"), output("report")],
                    [edge("s", "a"), edge("s2", "a", "fallback"), edge("a", "out", source_port="data"),
                     edge("a", "report", source_port="report")])
    result = run(workflow, {"s": data(), "s2": data().dropna()})
    assert result.status == "success" and len(result.data("out")) == 3
    assert result.nodes["a"].fallback == {"kind": "connection", "node": "s2"}
    assert result.data("report")["n_failed"].to_list() == [1]


@pytest.mark.parametrize("rule", [{"retries": 1}, {"fallback": "input"}, {"retries": 1, "fallback": "connection"}])
def test_it_is_not_tried_again_nor_goes_on_with_what_it_refused(rule):
    workflow = flow([source("s"), {**assert_("a", NOT_NULL), "on_error": rule}], [edge("s", "a")])
    assert ("invalid_config", "a") in codes(workflow)


def test_the_report_can_go_on_alone_and_be_joined():
    workflow = flow([source("s"), assert_("a", {**NOT_NULL, "limits": {"info": 0}}),
                     operation("bad", "filter_rows", where="not passed"), output("out")],
                    [edge("s", "a"), edge("a", "bad", source_port="report"), edge("bad", "out")])
    assert codes(workflow) == []
    assert run(workflow, {"s": data()}).data("out")["check"].to_list() == ["not_null_x"]


def test_a_decision_can_look_at_the_report():
    workflow = flow([source("s"), assert_("a", {**NOT_NULL, "limits": {"info": 0}}),
                     if_("d", "failed > 0", failed=measured("sum", "n_failed", "integer")), output("out")],
                    [edge("s", "a"), edge("a", "d", source_port="report"), branch("d", "true", "out")])
    assert run(workflow, {"s": data()}).nodes["d"].values == {"failed": 1}


# -- cache and snapshots --------------------------------------------------------------------------------------------

@pytest.mark.parametrize("on_disk", [False, True])
def test_its_rules_are_not_checked_again(tmp_path, on_disk, monkeypatch):
    from databroom.workflow import checks

    data().to_csv(tmp_path / "s.csv", index=False)
    asked = []
    original = checks.run_checks
    monkeypatch.setattr(checks, "run_checks", lambda *args: asked.append(1) or original(*args))

    def cache():
        return wf.MemoryCache(disk=wf.DiskCache(tmp_path / "cache"))

    kept = cache()
    for workflow, times in ((checked({**NOT_NULL, "limits": {"warning": 0}}), 1), (checked(NOT_NULL), 2)):
        first = run(workflow, {"s": str(tmp_path / "s.csv")}, cache=kept)
        kept = cache() if on_disk else kept
        again = run(workflow, {"s": str(tmp_path / "s.csv")}, cache=kept, keep="results")
        assert len(asked) == times and first.nodes["a"].status == again.nodes["a"].status
        assert json.dumps(first.nodes["a"].checks) == json.dumps(again.nodes["a"].checks)
        assert again.data("a", port="report").equals(first.data("a", port="report"))


def test_other_rules_do_not_make_old_what_was_made_of_the_table(tmp_path):
    data().to_csv(tmp_path / "s.csv", index=False)
    inputs = {"s": str(tmp_path / "s.csv")}

    def workflow(limit):
        return flow([source("s"), assert_("a", {**NOT_NULL, "limits": {"critical": limit}}), operation("n")],
                    [edge("s", "a"), edge("a", "n", source_port="data")])

    cache = wf.MemoryCache()
    first = run(workflow(30), inputs, cache=cache)
    assert run(workflow(40), inputs, cache=cache).nodes["n"].cached
    snapshot = wf.take_snapshot(first, "n", tmp_path / "kept")
    states = wf.snapshot_states(wf.set_snapshot(workflow(40), "n", snapshot), inputs=inputs)
    assert states["n"].outdated is False


def test_its_report_can_be_published(tmp_path):
    result = run(checked({**NOT_NULL, "limits": {"warning": 0}}), {"s": data()})
    written = wf.publish_outputs(result, {"report": tmp_path / "report.csv", "out": tmp_path / "out.parquet"})
    assert pd.read_csv(written["report"])["severity"].to_list() == ["warning"]
    kept = wf.publish_table(result, "report", tmp_path)
    assert kept["rows"] == 1


@pytest.mark.parametrize("rules, bindings", [
    ([], {}), ("x", {}), ([{"type": "nope"}], {}), ([{**NOT_NULL, "extra": 1}], {}), (["x"], {}),
    ([{**NOT_NULL, "max_failed_pct": 3}], {}), ([{**NOT_NULL, "limits": {}}], {}),
    ([{**NOT_NULL, "limits": {"warning": 5, "critical": 5}}], {}), ([{**NOT_NULL, "limits": {"critical": 101}}], {}),
    ([{**NOT_NULL, "limits": {"info": 1, "critical": 5}}], {}), ([{**NOT_NULL, "limits": {"critical": "5"}}], {}),
    ([{**NOT_NULL, "limits": {"other": 5}}], {}), ([{**NOT_NULL, "name": 3}], {}),
    ([{"type": "completeness", "column": "x", "threshold": 0.5, "limits": {"critical": 5}}], {}),
    ([{"type": "table", "expr": "n_rows > 0"}], {}), ([{"type": "table", "expr": "n_rows"[:0]}], {}),
    ([{**HAS_ROWS, "severity": "high"}], {"n_rows": ROWS}),
    ([{**HAS_ROWS, "limits": {"critical": 1}}], {"n_rows": ROWS}),
    ([NOT_NULL], {"n_rows": ROWS}), ([{"type": "referential", "columns": ["k"]}], {}),
])
def test_a_wrong_configuration(rules, bindings):
    node = {"id": "a", "kind": "assert", "config": {"checks": rules}, "bindings": bindings}
    assert codes(flow([source("s"), node], [edge("s", "a")]))[0] == ("invalid_config", "a")


def test_the_catalog_says_what_its_rules_can_say():
    item = next(item for item in wf.describe_nodes() if item["kind"] == "assert")
    assert {check["type"] for check in item["checks"]} >= {"not_null", "table", "referential"}
    assert [port["name"] for port in item["outputs"]] == ["data", "report"]
    assert item["severities"] == ["info", "warning", "critical"]
    assert wf.node_bindings(assert_("a", HAS_ROWS, {"type": "rule", "expr": "k > 1"}))["names"] == ["k", "n_rows"]


def test_the_nodes_of_the_documentation_are_right():
    text = (Path(__file__).parents[2] / "docs" / "workflows.md").read_text(encoding="utf-8")
    nodes = [json.loads(block) for block in re.findall(r"```json\n(\{\"id\".*?)```", text, re.DOTALL)]
    kinds = [node["kind"] for node in nodes if "kind" in node]
    assert {"if", "switch", "select", "assert"} <= set(kinds)
    for node in nodes:
        if node.get("kind") in ("if", "switch", "select", "assert"):
            assert wf.node_ports(node)["outputs"]
