"""What happens when a node fails: stop, go on with the rest, try again or use an alternative, and what is written
down of each run."""

import json
import os

import jsonschema
import pytest

from databroom import workflow as wf
from databroom.core import custom
from databroom.workflow import executor
from tests.workflow.graphs import codes, edge, flow, join, operation, output, source
from tests.workflow.runs import chain, files, loans, records, statuses, totals

BROKEN = "balance > 'x'"  # it is right until it looks at the data


def with_rule(node, **rule):
    return {**node, "on_error": rule}


def with_policy(workflow, policy):
    document = workflow.document
    document["execution"] = {"error_policy": policy}
    return wf.parse_workflow(document)


def two_branches(where=BROKEN):
    """The loans go to a branch that fails and to one that does not."""
    return flow([source("s", "loans"), operation("bad", "filter_rows", where=where), operation("after"),
                 operation("good"), output("out_bad"), output("out_good")],
                [edge("s", "bad"), edge("bad", "after"), edge("after", "out_bad"), edge("s", "good"),
                 edge("good", "out_good")])


@pytest.fixture
def flaky(monkeypatch):
    """``flaky(n)``: reading the source ``s`` fails ``n`` times first. Returns the list of the times it was read."""
    def make(times, error=PermissionError(13, "in use")):
        read, load = [], executor.load_source

        def loading(source, *args, **kwargs):
            read.extend([1] if source.node_id == "s" else [])
            if source.node_id == "s" and len(read) <= times:
                try:
                    raise error
                except Exception as exc:
                    raise ValueError(f"Error loading CSV: {exc}") from exc  # as Broom does
            return load(source, *args, **kwargs)
        monkeypatch.setattr(executor, "load_source", loading)
        return read
    return make


# -- stop or go on -----------------------------------------------------------------------------------------

def test_the_first_failure_stops_everything_unless_told_otherwise(tmp_path):
    result = wf.run_workflow(two_branches(), inputs=loans(tmp_path), limits={"parallel": 1})  # "good" would be running
    assert (result.status, result.outputs, result.error_policy) == ("failed", {}, "fail_fast")
    assert statuses(result) == {"s": "success", "bad": "failed", "after": "blocked", "out_bad": "blocked",
                                "good": "not_run", "out_good": "not_run"}


@pytest.mark.parametrize("engine", ["pandas", "polars"])
def test_fail_branch_goes_on_with_what_does_not_depend_on_it(tmp_path, engine):
    result = wf.run_workflow(with_policy(two_branches(), "fail_branch"), inputs=loans(tmp_path), engine=engine)
    assert statuses(result) == {"s": "success", "bad": "failed", "after": "blocked", "out_bad": "blocked",
                                "good": "success", "out_good": "success"}
    assert (result.status, result.outputs) == ("partial", {"out_good": "out_good"})
    assert result.nodes["bad"].message and result.data("out_good").shape[0] == 3
    with pytest.raises(wf.WorkflowError) as error:
        result.data("out_bad")
    assert error.value.code == "no_data"


def test_the_run_can_say_the_policy(tmp_path):
    result = wf.run_workflow(two_branches(), inputs=loans(tmp_path), error_policy="fail_branch")
    assert (result.status, result.error_policy) == ("partial", "fail_branch")
    with pytest.raises(wf.WorkflowError) as error:
        wf.run_workflow(two_branches(), inputs=loans(tmp_path), error_policy="ignore")
    assert error.value.code == "invalid_request"


def test_a_node_that_joins_both_branches_is_blocked(tmp_path):
    nodes = [source("s", "loans"), operation("bad", "filter_rows", where=BROKEN), operation("good"),
             join("both", on=["loan_id"]), output("out")]
    edges = [edge("s", "bad"), edge("s", "good"), edge("bad", "both", "left"), edge("good", "both", "right"),
             edge("both", "out")]
    result = wf.run_workflow(with_policy(flow(nodes, edges), "fail_branch"), inputs=loans(tmp_path))
    assert result.status == "failed"  # no branch got to its end
    assert (statuses(result)["both"], result.outputs) == ("blocked", {})


def test_two_failures_are_both_reported(tmp_path):
    document = two_branches().document
    document["definition"]["nodes"][3] = operation("good", "filter_rows", where=BROKEN)
    result = wf.run_workflow(wf.parse_workflow(document), inputs=loans(tmp_path), error_policy="fail_branch")
    assert result.status == "failed" and {"bad", "good"} == {
        node.node_id for node in result.nodes.values() if node.status == "failed" and node.message}


def test_cancelling_stops_fail_branch_too(tmp_path):
    done = []
    result = wf.run_workflow(two_branches(), inputs=loans(tmp_path), error_policy="fail_branch",
                             progress=lambda node, status: done.append(status), cancel=lambda: "failed" in done)
    assert (result.status, result.outputs) == ("cancelled", {})


# -- trying again --------------------------------------------------------------------------------------------

def reading(**rule):
    document = chain(operation("a")).document
    document["definition"]["nodes"][0] = with_rule(source("s", "loans"), wait_seconds=0, **rule)
    return wf.parse_workflow(document)


def test_a_file_in_use_is_read_again(tmp_path, flaky):
    read, seen = flaky(2), []
    result = wf.run_workflow(reading(retries=2), inputs=loans(tmp_path),
                             progress=lambda node, status: seen.append((node, status)))
    assert result.status == "success" and len(read) == 3
    failures = result.nodes["s"].failures
    assert [item["type"] for item in failures] == ["PermissionError"] * 2 and "in use" in failures[0]["message"]
    assert result.nodes["s"].code is None and result.nodes["a"].failures == []
    assert [status for node, status in seen if node == "s"] == ["running", "retrying", "retrying", "success"]


def test_it_gives_up_after_the_retries(tmp_path, flaky):
    read = flaky(9)
    result = wf.run_workflow(reading(retries=2), inputs=loans(tmp_path))
    assert result.status == "failed" and len(read) == 3 and len(result.nodes["s"].failures) == 3
    assert result.nodes["s"].code == "execution_failed" and result.nodes["a"].status == "blocked"


def test_nothing_is_tried_again_without_asking(tmp_path, flaky):
    read = flaky(1)
    assert wf.run_workflow(chain(operation("a")), inputs=loans(tmp_path)).status == "failed" and len(read) == 1


def test_an_error_of_the_data_is_not_tried_again(tmp_path):
    result = wf.run_workflow(chain(with_rule(operation("a", "filter_rows", where=BROKEN), retries=5, wait_seconds=60)),
                             inputs=loans(tmp_path))
    assert result.status == "failed" and len(result.nodes["a"].failures) == 1 and result.seconds < 30


def test_cancelling_while_it_waits(tmp_path, flaky):
    flaky(9)
    waiting = []
    document = reading(retries=3).document
    document["definition"]["nodes"][0]["on_error"]["wait_seconds"] = 300
    result = wf.run_workflow(wf.parse_workflow(document), inputs=loans(tmp_path),
                             progress=lambda node, status: waiting.append(status),
                             cancel=lambda: "retrying" in waiting)
    assert result.status == "cancelled" and result.seconds < 30
    assert result.nodes["s"].status == "cancelled" and len(result.nodes["s"].failures) == 1


CODE = "import pandas as pd\n\n\ndef shaky(df: pd.DataFrame) -> pd.DataFrame:\n    raise ValueError('service down')\n"


def shaky(**rule):
    node = {"id": "f", "kind": "custom", "config": {"operation": "custom_function",
                                                    "kwargs": {"name": "shaky", "source": CODE}}}
    return chain(with_rule(node, wait_seconds=0, **rule))


def test_own_code_is_repeated_only_with_the_word_of_its_author(tmp_path):
    assert codes(shaky(retries=2)) == [("invalid_config", "f")]
    assert codes(shaky(retries=2, safe_to_repeat=True)) == [] == codes(shaky(retries=0))
    ran = []

    def runner(table, source, params, name):
        ran.append(name)
        if len(ran) < 3:
            raise custom.CustomFunctionError("service down")
        return table
    with custom.use_runner(runner):
        result = wf.run_workflow(shaky(retries=2, safe_to_repeat=True), inputs=loans(tmp_path))
    assert result.status == "success" and len(ran) == 3


def test_code_that_is_not_allowed_is_not_tried_again(tmp_path):
    result = wf.run_workflow(shaky(retries=5, safe_to_repeat=True), inputs=loans(tmp_path))
    assert result.status == "failed" and len(result.nodes["f"].failures) == 1


def test_own_code_in_the_history_of_a_source_needs_it_too(tmp_path):
    steps = [{"function": "custom_function", "kwargs": {"name": "shaky", "source": CODE}}]
    given = {"loans": {"path": loans(tmp_path)["loans"], "steps": steps}}
    with pytest.raises(wf.WorkflowError) as error:
        wf.run_workflow(reading(retries=1), inputs=given)
    assert (error.value.code, error.value.node_id) == ("invalid_config", "s")
    assert wf.run_workflow(reading(retries=1, safe_to_repeat=True), inputs=given).status == "failed"


# -- an alternative ------------------------------------------------------------------------------------------

@pytest.mark.parametrize("engine", ["pandas", "polars"])
def test_a_step_can_be_passed_over(tmp_path, engine):
    flow_ = chain(with_rule(operation("a", "filter_rows", where=BROKEN), fallback="input"), operation("b"))
    result = wf.run_workflow(flow_, inputs=loans(tmp_path), engine=engine)
    node = result.nodes["a"]
    assert (result.status, node.status, node.fallback) == ("success", "success", {"kind": "input", "node": "s"})
    assert len(node.failures) == 1 and node.failures[0]["message"]  # it is never silent
    assert records(result.data("b"), "loan_id") == [(1,), (2,), (3,)] and node.engine == engine
    assert result.outputs == {"out": "out"}


def with_backup(where="balance > 0", rule=None, backup=None):
    """``a`` works on the loans; when it fails, the rows of ``backup`` take its place."""
    nodes = [source("s", "loans"), source("s2", "clients"),
             with_rule(operation("a", "filter_rows", where=where), **(rule or {"fallback": "connection"})),
             backup or operation("backup"), operation("b"), output("out")]
    return flow(nodes, [edge("s", "a"), edge("s2", "backup"), edge("backup", "a", "fallback"), edge("a", "b"),
                        edge("b", "out")])


def test_another_node_can_give_the_result(tmp_path):
    fine = wf.run_workflow(with_backup(), inputs=files(tmp_path))
    assert fine.nodes["a"].fallback is None and fine.data("out").shape[0] == 3
    used = wf.run_workflow(with_backup(BROKEN), inputs=files(tmp_path))
    assert used.nodes["a"].fallback == {"kind": "connection", "node": "backup"} and used.status == "success"
    assert records(used.data("out"), "segment") == [("Commercial",), ("Retail",)]


def test_a_source_can_have_an_alternative_after_its_retries(tmp_path, flaky):
    read = flaky(9)
    nodes = [with_rule(source("s", "loans"), retries=1, wait_seconds=0, fallback="connection"),
             source("s2", "clients"), output("out")]
    result = wf.run_workflow(flow(nodes, [edge("s2", "s", "fallback"), edge("s", "out")]), inputs=files(tmp_path))
    assert len(read) == 2 == len(result.nodes["s"].failures) and list(result.nodes) == ["s2", "s", "out"]
    assert result.nodes["s"].fallback == {"kind": "connection", "node": "s2"}
    assert records(result.data("out"), "segment") == [("Commercial",), ("Retail",)]


def test_a_failed_alternative_matters_only_when_it_is_needed(tmp_path):
    backup = operation("backup", "filter_rows", where="segment > 3")
    fine = wf.run_workflow(with_backup(backup=backup), inputs=files(tmp_path), error_policy="fail_branch")
    assert statuses(fine)["a"] == "success" and fine.status == "partial"
    needed = wf.run_workflow(with_backup(BROKEN, backup=backup), inputs=files(tmp_path), error_policy="fail_branch")
    assert needed.nodes["a"].status == "failed" and "backup" in needed.nodes["a"].message
    assert needed.status == "failed"
    stopped = wf.run_workflow(with_backup(backup=backup), inputs=files(tmp_path))  # a failure like any other
    assert stopped.status == "failed" and stopped.nodes["backup"].status == "failed"


def test_an_alternative_is_never_kept_as_the_result_of_the_node(tmp_path):
    cache, given = wf.MemoryCache(), files(tmp_path)
    broken = chain(with_rule(operation("a", "filter_rows", where=BROKEN), fallback="input"), operation("b"))
    for _ in range(2):
        result = wf.run_workflow(broken, inputs={"loans": given["loans"]}, cache=cache)
        assert result.nodes["a"].fallback and not result.nodes["a"].cached
    assert result.nodes["b"].cached  # what follows is known by the rows it was given
    clean = chain(operation("a", "filter_rows", where="balance > 100"), operation("b"))
    assert wf.run_workflow(clean, inputs={"loans": given["loans"]}, cache=cache).data("b").shape[0] == 2


def test_a_preview_says_what_its_alternative_is(tmp_path):
    result = wf.run_workflow(chain(with_rule(operation("a", "filter_rows", where=BROKEN), fallback="input")),
                             inputs=loans(tmp_path), mode="preview", sample_rows=2)
    assert result.nodes["a"].sample and not result.nodes["a"].approximate and result.nodes["a"].rows == 2


def test_an_alternative_in_the_other_engine_is_converted(tmp_path):
    document = with_backup(BROKEN).document
    document["definition"]["nodes"][2]["config"]["engine"] = "polars"
    result = wf.run_workflow(wf.parse_workflow(document), inputs=files(tmp_path), engine="pandas")
    node = result.nodes["a"]
    assert node.engine == "polars" and {"port": "fallback", "node": "backup", "from": "pandas", "to": "polars",
                                        "rows": 2} in node.conversions


# -- the graph and the file ----------------------------------------------------------------------------------

@pytest.mark.parametrize("nodes, edges, expected", [
    ([with_rule(source("s"), fallback="input")], [], ("invalid_config", "s")),
    ([source("s"), with_rule(output("o"), retries=1)], [edge("s", "o")], ("invalid_config", "o")),
    ([source("s"), with_rule(operation("a"), fallback="connection")], [edge("s", "a")], ("missing_input", "a")),
    ([source("s"), operation("a")], [edge("s", "a"), edge("s", "a", "fallback")], ("unknown_port", "a")),
    ([source("s"), with_rule(operation("a"), fallback="connection"), operation("b")],
     [edge("s", "a"), edge("a", "b"), edge("b", "a", "fallback")], ("cycle", "a")),
])
def test_rules_that_cannot_be(nodes, edges, expected):
    assert codes(flow(nodes, edges))[0] == expected


def test_the_alternative_is_a_port_and_part_of_what_is_run():
    workflow = with_backup()
    assert {"name": "fallback", "type": "dataset", "required": True, "variadic": False, "min": 1} in \
        wf.node_ports(workflow.nodes[2])["inputs"]
    assert "backup" in wf.plan_nodes(workflow, scope="until", targets=["a"])


@pytest.mark.parametrize("rule", [
    [], {"retries": -1}, {"retries": 11}, {"retries": 1.5}, {"retries": True}, {"wait_seconds": -1},
    {"wait_seconds": 301}, {"wait_seconds": "1"}, {"safe_to_repeat": 1}, {"fallback": "empty"},
])
def test_a_wrong_rule_is_refused(rule):
    document = chain(operation("a")).document
    document["definition"]["nodes"][1]["on_error"] = rule
    with pytest.raises(wf.WorkflowError) as error:
        wf.parse_workflow(document)
    assert (error.value.code, error.value.node_id) == ("invalid_format", "a")
    with pytest.raises(jsonschema.ValidationError):
        jsonschema.validate(document, wf.workflow_schema())


def test_rules_are_kept_and_unknown_policies_refused(tmp_path):
    document = chain(with_rule(operation("a"), retries=2, wait_seconds=0.5, fallback="input", note="x")).document
    document["execution"] = {"error_policy": "fail_branch"}
    wf.save_workflow(wf.parse_workflow(document), tmp_path / "w.json")
    assert wf.load_workflow(tmp_path / "w.json").document == document
    document["execution"]["error_policy"] = "ignore"
    with pytest.raises(wf.WorkflowError):
        wf.parse_workflow(document)


def test_only_an_alternative_changes_what_is_computed():
    plain, waits, other = (chain(node, operation("b")) for node in (
        operation("a"), with_rule(operation("a"), retries=3), with_rule(operation("a"), fallback="input")))
    assert wf.semantic_digest(plain) == wf.semantic_digest(waits) != wf.semantic_digest(other)
    before, after = wf.node_digests(plain), wf.node_digests(other)
    assert wf.node_digests(waits) == before
    assert {node for node in before if before[node] != after[node]} == {"a", "b", "out"}


def test_nodes_with_a_rule_are_not_put_in_a_subpipeline():
    workflow = chain(with_rule(operation("a"), retries=1), operation("b"))
    with pytest.raises(wf.WorkflowError) as error:
        wf.collapse_to_subpipeline(workflow, ["a", "b"])
    assert (error.value.code, error.value.node_id) == ("own_error_rule", "a")
    assert wf.collapse_to_subpipeline(chain(with_rule(operation("a"), retries=0), operation("b")), ["a", "b"])


def test_a_join_passed_over_gives_its_left_side(tmp_path):
    nodes = [source("s", "loans"), source("s2", "clients"), with_rule(join("j", on=["nothing"]), fallback="input"),
             output("out")]
    workflow = flow(nodes, [edge("s2", "j", "right"), edge("s", "j", "left"), edge("j", "out")])
    result = wf.run_workflow(workflow, inputs=files(tmp_path))
    assert result.nodes["j"].fallback == {"kind": "input", "node": "s"} and result.data("out").shape == (3, 3)


# -- publishing and the record -------------------------------------------------------------------------------

def test_a_partial_run_is_written_only_when_asked(tmp_path):
    result = wf.run_workflow(two_branches(), inputs=loans(tmp_path), error_policy="fail_branch")
    target = tmp_path / "good.csv"
    with pytest.raises(wf.WorkflowError) as error:
        wf.publish_outputs(result, {"out_good": target})
    assert error.value.code == "not_publishable" and not target.exists() and result.artifacts == []
    with pytest.raises(wf.WorkflowError) as error:
        wf.publish_outputs(result, {"out_bad": tmp_path / "bad.csv"}, allow_partial=True)
    assert error.value.code == "unknown_output"
    wf.publish_outputs(result, {"out_good": target}, allow_partial=True)
    assert target.exists() and [(item["node_id"], item["path"]) for item in result.artifacts] == [
        ("out_good", str(target))]
    failed = wf.run_workflow(two_branches(), inputs=loans(tmp_path))
    with pytest.raises(wf.WorkflowError):
        wf.publish_outputs(failed, {"out_good": target}, overwrite=True, allow_partial=True)


def test_the_record_of_a_run(tmp_path):
    given = files(tmp_path)
    steps = [{"function": "drop_duplicates", "kwargs": {}}]
    result = wf.run_workflow(totals(), inputs={"loans": {"path": given["loans"], "steps": steps},
                                               "clients": given["clients"]}, engine="polars", cache=wf.MemoryCache())
    wf.publish_outputs(result, {"out_totals": tmp_path / "t.csv"})
    record = json.loads(json.dumps(result.to_dict()))
    assert record["digest"] == wf.semantic_digest(totals()) and record["engine"] == "polars"
    assert record["started_at"].endswith("+00:00") and record["error_policy"] == "fail_fast"
    read = record["sources"]["sClients"]
    (file,) = read["files"]
    assert file["path"] == given["clients"] and file["bytes"] == os.path.getsize(given["clients"]) and file["modified"]
    assert read["steps"] == 0 and record["sources"]["sLoans"]["steps"] == 1 and len(read["digest"]) == 64
    assert record["artifacts"][0]["path"] == str(tmp_path / "t.csv") and record["artifacts"][0]["written_at"]
    assert all("fallback" in node and "failures" in node for node in record["nodes"])


def test_the_record_of_a_table_given_in_memory(tmp_path):
    import pandas as pd
    result = wf.run_workflow(chain(operation("a")), inputs={"loans": pd.DataFrame({"a": [1]})})
    assert result.to_dict()["sources"] == {"s": {"files": [], "steps": 0, "digest": None}}


# -- a file that is not there --------------------------------------------------------------------------------

def test_a_missing_file_is_refused_unless_something_was_said_for_it(tmp_path):
    given = files(tmp_path)
    os.remove(given["loans"])
    for cache in (None, wf.MemoryCache()):
        with pytest.raises(wf.WorkflowError) as error:
            wf.run_workflow(chain(), inputs={"loans": given["loans"]}, cache=cache)
        assert (error.value.code, error.value.node_id) == ("unresolved_source", "s")
        used = wf.run_workflow(flow([with_rule(source("s", "loans"), fallback="connection"), source("s2", "clients"),
                                     output("out")], [edge("s2", "s", "fallback"), edge("s", "out")]),
                               inputs=given, cache=cache)
        assert used.nodes["s"].fallback["node"] == "s2" and used.nodes["s"].failures[0]["type"] == "FileNotFoundError"
        assert used.to_dict()["sources"]["s"]["digest"] is None  # that of what it gave is not its own
        assert (used.to_dict()["sources"]["s2"]["digest"] is None) == (cache is None)
        assert used.to_dict()["sources"]["s"]["files"] == [{"path": given["loans"], "bytes": None, "modified": None}]
        others = flow([source("s", "loans"), source("s2", "clients"), output("out"), output("out2")],
                      [edge("s", "out"), edge("s2", "out2")])
        partial = wf.run_workflow(others, inputs=given, cache=cache, error_policy="fail_branch")
        assert (partial.status, partial.outputs) == ("partial", {"out2": "out2"})


def test_a_file_that_comes_back_is_read(tmp_path):
    given = loans(tmp_path)
    away = given["loans"] + ".away"
    os.rename(given["loans"], away)

    def progress(node, status):
        if status == "retrying":
            os.rename(away, given["loans"])
    result = wf.run_workflow(reading(retries=1), inputs=given, cache=wf.MemoryCache(), progress=progress)
    assert result.status == "success" and len(result.nodes["s"].failures) == 1
    assert result.sources["s"]["files"][0]["bytes"] == os.path.getsize(given["loans"])
