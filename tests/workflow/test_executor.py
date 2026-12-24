"""Running a workflow: sources, scopes, preview and full runs, failures and cancellation."""

import copy

import pandas as pd
import polars as pl
import pytest

from databroom import workflow as wf
from databroom.core import engine as eng
from databroom.core.snapshots import write_snapshot
from databroom.workflow import registry as node_kinds
from tests.workflow.graphs import concat, edge, flow, operation, output, source
from tests.workflow.runs import chain, files, records, statuses, totals, loans

BIG = operation("big", "filter_rows", where="balance > 250")


def error_of(workflow, **options):
    with pytest.raises(wf.WorkflowError) as caught:
        wf.run_workflow(workflow, **options)
    return caught.value.code, caught.value.node_id


def test_a_preview_is_a_sample_and_a_full_run_is_not(tmp_path):
    inputs = loans(tmp_path)
    preview = wf.run_workflow(chain(BIG), inputs=inputs, mode="preview", sample_rows=2)
    full = wf.run_workflow(chain(BIG), inputs=inputs)
    assert preview.status == full.status == "success"
    assert (preview.mode, full.mode) == ("preview", "full")
    assert preview.nodes["out"].sample and preview.nodes["big"].sample and not full.nodes["out"].sample
    assert len(preview.data("out")) == 0  # the only loan over 250 is the third one
    assert records(full.data("out"), "loan_id") == [(3,)]
    assert full.nodes["out"].rows == 1 and full.nodes["out"].columns[0]["name"] == "loan_id"


def test_a_preview_of_all_the_rows_is_not_marked_as_a_sample(tmp_path):
    result = wf.run_workflow(chain(BIG), inputs=loans(tmp_path), mode="preview", sample_rows=3)
    assert result.mode == "preview" and not result.nodes["out"].sample


@pytest.mark.parametrize("engine", ["pandas", "polars"])
def test_both_engines_give_the_same_rows(tmp_path, engine):
    result = wf.run_workflow(chain(BIG), inputs=loans(tmp_path), engine=engine)
    assert result.nodes["out"].engine == engine and eng.detect_backend(result.data("out")) == engine
    assert records(result.data("out"), "loan_id", "balance") == [(3, 300)]


def test_the_engine_of_the_workflow_is_used_unless_the_run_says_another(tmp_path):
    flow_ = wf.parse_workflow({**chain().document, "execution": {"engine": "polars"}})
    inputs = loans(tmp_path)
    assert wf.run_workflow(flow_, inputs=inputs).nodes["out"].engine == "polars"
    assert wf.run_workflow(flow_, inputs=inputs, engine="pandas").nodes["out"].engine == "pandas"


@pytest.mark.parametrize("make", [pd.DataFrame, pl.DataFrame])
def test_a_table_can_be_an_input_and_is_never_changed(make):
    data = make({"balance": [100, 300]})
    before = data.clone() if isinstance(data, pl.DataFrame) else data.copy()
    result = wf.run_workflow(chain(BIG), inputs={"s": data})  # by node id
    result.data("s")[0:1]
    assert records(result.data("out"), "balance") == [(300,)]
    assert eng.shape(data) == (2, 1) and records(data, "balance") == records(before, "balance")


def test_the_data_of_a_result_is_a_copy(tmp_path):
    result = wf.run_workflow(chain(), inputs=loans(tmp_path))
    copied = result.data("out")
    copied["balance"] = 0
    assert records(result.data("out"), "balance") == [(100,), (200,), (300,)]
    assert records(result.data("out", offset=1, limit=1), "loan_id") == [(2,)]
    with pytest.raises(wf.WorkflowError, match="no data"):
        result.data("nope")


def test_a_source_can_have_its_history_and_a_path_relative_to_the_workflow(tmp_path):
    files(tmp_path)
    step = {"function": "filter_rows", "kwargs": {"where": "balance > 150"}}
    node = source("s", "loans")
    node["config"]["definition"] = {"path": "loans.csv", "steps": [step, {**step, "enabled": False,
                                                                          "kwargs": {"where": "balance > 9000"}}]}
    workflow = flow([node, output("out")], [edge("s", "out")])
    result = wf.run_workflow(workflow, base_dir=tmp_path)
    assert records(result.data("out"), "loan_id") == [(2,), (3,)]
    node["config"]["state"] = "original"  # the file as it is, without its history
    workflow = flow([node, output("out")], [edge("s", "out")])
    assert wf.run_workflow(workflow, base_dir=tmp_path).nodes["out"].rows == 3


def test_history_steps_can_use_other_datasets(tmp_path):
    files(tmp_path)
    node = source("s", "loans")
    node["config"]["definition"] = {
        "path": "loans.csv", "datasets": {"clients": {"path": "clients.csv"}},
        "steps": [{"function": "join", "kwargs": {"other": "clients", "on": ["client_id"]}}]}
    result = wf.run_workflow(flow([node, output("out")], [edge("s", "out")]), base_dir=tmp_path)
    assert records(result.data("out"), "loan_id", "segment") == [(1, "Retail"), (2, "Commercial"), (3, "Retail")]


def test_a_snapshot_is_read_only_if_it_is_the_recorded_one(tmp_path):
    info = write_snapshot(pd.DataFrame({"balance": [1, 300]}), str(tmp_path / "frozen.parquet"))
    assert wf.run_workflow(chain(BIG), inputs={"loans": info}).nodes["out"].rows == 1
    write_snapshot(pd.DataFrame({"balance": [500, 600]}), str(tmp_path / "frozen.parquet"))
    result = wf.run_workflow(chain(BIG), inputs={"loans": info})
    assert result.status == "failed" and result.nodes["s"].code == "execution_failed"
    assert statuses(result) == {"s": "failed", "big": "blocked", "out": "blocked"}


def test_nothing_runs_when_an_input_cannot_be_found(tmp_path):
    inputs = files(tmp_path)
    assert error_of(totals(), inputs={"loans": inputs["loans"]}) == ("unresolved_source", "sClients")
    assert error_of(chain(), inputs={"loans": str(tmp_path / "gone.csv")}) == ("unresolved_source", "s")
    assert error_of(chain(), inputs={**inputs, "loan": "typo"}) == ("invalid_request", None)


@pytest.mark.parametrize("options", [
    {"mode": "sample"}, {"mode": "preview", "sample_rows": 0}, {"engine": "duckdb"}, {"scope": "some"},
])
def test_wrong_requests_are_refused(tmp_path, options):
    assert error_of(chain(), inputs=loans(tmp_path), **options)[0] == "invalid_request"


def test_only_what_the_scope_needs_has_to_be_right(tmp_path):
    loans = files(tmp_path)["loans"]
    workflow = totals()  # no clients: the loans side still runs
    result = wf.run_workflow(workflow, inputs={"loans": loans}, scope="until", targets=["positive"])
    assert statuses(result) == {"sLoans": "success", "positive": "success"} and result.outputs == {}
    broken = flow([source("s", "loans"), operation("bad", "nope"), output("out")], [edge("s", "out")])
    assert wf.run_workflow(broken, inputs={"loans": loans}, scope="until", targets=["out"]).status == "success"
    assert error_of(broken, inputs={"loans": loans}) == ("unknown_operation", "bad")


def test_kinds_that_cannot_run_yet_are_refused_before_anything_runs(tmp_path, monkeypatch):
    # every built-in kind runs: a registered one that does not is still refused
    monkeypatch.setattr(node_kinds, "NODE_TYPES", dict(node_kinds.NODE_TYPES))
    node_kinds.register_node_type(node_kinds.NodeType(
        "later", lambda node: ([node_kinds.Port("input")], [node_kinds.RESULT])))
    check = {"id": "check", "kind": "later", "config": {}}
    workflow = flow([source("s", "loans"), check, output("out")], [edge("s", "check"), edge("check", "out")])
    assert error_of(workflow, inputs=loans(tmp_path)) == ("unsupported_capability", "check")


def test_a_failing_node_stops_the_run(tmp_path):
    workflow = flow(
        [source("s", "loans"), operation("bad", "filter_rows", where="nope > 1"), output("out"),
         operation("z_later", "drop_duplicates"), output("z_out")],
        [edge("s", "bad"), edge("bad", "out"), edge("s", "z_later"), edge("z_later", "z_out")])
    result = wf.run_workflow(workflow, inputs=loans(tmp_path), limits={"parallel": 1})  # "z_later" has not begun
    assert result.status == "failed" and result.outputs == {}
    assert statuses(result) == {"s": "success", "bad": "failed", "out": "blocked", "z_later": "not_run",
                                "z_out": "not_run"}
    failed = result.nodes["bad"]
    assert failed.code == "execution_failed" and "nope" in failed.message


def test_a_file_that_cannot_be_read_fails_its_node(tmp_path):
    (tmp_path / "loans.parquet").write_bytes(b"not parquet")
    result = wf.run_workflow(chain(), inputs={"loans": str(tmp_path / "loans.parquet")})
    assert statuses(result) == {"s": "failed", "out": "blocked"}


def test_a_cancelled_run_stops_before_the_next_node(tmp_path):
    asked = []

    def cancel():
        asked.append(True)
        return len(asked) > 1  # the source runs, then it is given up

    result = wf.run_workflow(chain(BIG), inputs=loans(tmp_path), cancel=cancel)
    assert result.status == "cancelled" and result.outputs == {}
    assert statuses(result) == {"s": "success", "big": "cancelled", "out": "cancelled"}


def test_a_run_cancelled_at_the_end_is_not_a_success(tmp_path):
    finished = []

    def cancel():
        finished.append(True)
        return len(finished) > 3  # after the last of the three nodes

    result = wf.run_workflow(chain(BIG), inputs=loans(tmp_path), cancel=cancel)
    assert result.status == "cancelled"


def test_the_order_of_a_concat_is_the_order_of_its_connections(tmp_path):
    (tmp_path / "a.csv").write_text("x\n1\n", encoding="utf-8")
    (tmp_path / "b.csv").write_text("x\n2\n", encoding="utf-8")
    inputs = {"a": str(tmp_path / "a.csv"), "b": str(tmp_path / "b.csv")}

    def stacked(first, second):
        workflow = flow([source("sA", "a"), source("sB", "b"), concat("all"), output("out")],
                        [edge(first, "all", "inputs", order=0), edge(second, "all", "inputs", order=1),
                         edge("all", "out")])
        return list(wf.run_workflow(workflow, inputs=inputs).data("out")["x"])

    assert stacked("sA", "sB") == [1, 2]
    assert stacked("sB", "sA") == [2, 1]


def test_positional_parameters_run_too(tmp_path):
    node = {"id": "order", "kind": "operation", "config": {"operation": "sort_rows", "args": [["balance"], True]}}
    result = wf.run_workflow(chain(node), inputs=loans(tmp_path))
    assert list(result.data("out")["balance"]) == [300, 200, 100]


def test_a_result_as_data(tmp_path):
    import json

    result = wf.run_workflow(chain(BIG), inputs=loans(tmp_path))
    data = json.loads(json.dumps(result.to_dict()))
    assert data["status"] == "success" and data["mode"] == "full" and data["scope"] == "all"
    assert data["run_id"] == result.run_id and data["workflow_id"] == result.workflow_id
    assert data["outputs"] == {"out": "out"} and [node["node_id"] for node in data["nodes"]] == ["s", "big", "out"]
    assert data["nodes"][-1]["rows"] == 1


def test_the_workflow_is_not_changed_by_running_it(tmp_path):
    workflow = totals()
    before = copy.deepcopy(workflow.document)
    wf.run_workflow(workflow, inputs=files(tmp_path))
    assert workflow.document == before


EDIT = {"edits": [{"row": 2, "column": "balance", "old": 300, "new": 999}]}


@pytest.mark.parametrize("function, params, balances", [
    ("edit_cells", EDIT, [100, 200, 999]),
    ("remove_rows", {"rows": [2]}, [100, 200]),
])
def test_a_preview_skips_the_manual_changes_of_rows_it_does_not_have(tmp_path, function, params, balances):
    files(tmp_path)
    history = source("s", "loans")
    history["config"]["definition"] = {"path": "loans.csv", "steps": [{"function": function, "kwargs": params}]}
    as_history = flow([history, output("out")], [edge("s", "out")])
    for workflow in (as_history, chain(operation("manual", function, **params))):
        inputs = None if workflow is as_history else loans(tmp_path)
        preview = wf.run_workflow(workflow, inputs=inputs, base_dir=tmp_path, mode="preview", sample_rows=2)
        assert preview.status == "success" and list(preview.data("out")["balance"]) == [100, 200]
        full = wf.run_workflow(workflow, inputs=inputs, base_dir=tmp_path)
        assert list(full.data("out")["balance"]) == balances


def test_an_input_that_is_none_of_the_accepted_shapes(tmp_path):
    assert error_of(chain(), inputs={"loans": 5}) == ("invalid_request", "s")
    assert error_of(chain(), inputs={"loans": {"file": "loans.csv"}}) == ("invalid_request", "s")
    node = source("s", "loans")
    node["config"]["definition"] = {"path": "loans.csv", "steps": "all"}
    files(tmp_path)
    assert error_of(flow([node, output("out")], [edge("s", "out")]), base_dir=tmp_path) == ("invalid_config", "s")


def test_a_pickle_is_never_read_from_a_workflow(tmp_path):
    pd.DataFrame({"balance": [1]}).to_pickle(tmp_path / "loans.pkl")
    node = source("s", "loans")
    node["config"]["definition"] = {"path": "loans.pkl", "read_options": {"trust_pickle": True}}
    result = wf.run_workflow(flow([node, output("out")], [edge("s", "out")]), base_dir=tmp_path)
    assert result.status == "failed" and "trust" in result.nodes["s"].message


@pytest.mark.parametrize("window", [{"offset": -1}, {"limit": -1}])
def test_a_window_outside_the_data_is_refused(tmp_path, window):
    result = wf.run_workflow(chain(), inputs=loans(tmp_path))
    with pytest.raises(wf.WorkflowError, match="0 or more"):
        result.data("out", **window)


def with_history():
    node = source("s", "loans")
    node["config"]["definition"] = {"path": "loans.csv",
                                    "steps": [{"function": "filter_rows", "kwargs": {"where": "balance > 150"}}]}
    return flow([node, output("out")], [edge("s", "out")])


@pytest.mark.parametrize("given", ["file", "table"])
def test_other_data_for_a_source_goes_through_its_history(tmp_path, given):
    files(tmp_path)
    data = pd.DataFrame({"loan_id": [7, 8], "balance": [10, 900]})
    data.to_csv(tmp_path / "may.csv", index=False)
    value = str(tmp_path / "may.csv") if given == "file" else data
    result = wf.run_workflow(with_history(), inputs={"loans": value}, base_dir=tmp_path)
    assert records(result.data("out"), "loan_id") == [(8,)]


def test_a_definition_given_as_input_replaces_the_history_too(tmp_path):
    files(tmp_path)
    given = {"path": str(tmp_path / "loans.csv")}
    assert wf.run_workflow(with_history(), inputs={"loans": given}, base_dir=tmp_path).nodes["out"].rows == 3
