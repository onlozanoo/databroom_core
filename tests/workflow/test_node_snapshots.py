"""Frozen nodes: a node that gives a table kept in a file instead of computing it, and says when it is outdated."""

import copy
import json
import os
import shutil

import pandas as pd
import pytest

from databroom import workflow as wf
from tests.workflow.branching import ROWS, assert_, by_conditions, if_
from tests.workflow.graphs import codes, edge, flow, operation, output, source
from tests.workflow.runs import BIG_CLIENTS, LOANS, SUM_BY_SEGMENT, chain, files, loans, records, statuses, totals

ENGINES = ("pandas", "polars")


def changed(workflow, node_id=None, **config):
    """``workflow`` with ``config`` over that of a node, or, without a node, with those keys in the document."""
    document = workflow.document
    if node_id is None:
        document.update(config)
    else:
        next(node for node in document["definition"]["nodes"] if node["id"] == node_id)["config"].update(config)
    return wf.parse_workflow(document)


def on_node(workflow, node_id, **keys):
    document = workflow.document
    next(node for node in document["definition"]["nodes"] if node["id"] == node_id).update(keys)
    return wf.parse_workflow(document)


def frozen(workflow, node_id, inputs, tmp_path, **options):
    """``workflow`` with the node frozen at what it gives now."""
    result = wf.run_workflow(workflow, inputs=inputs, scope="until", targets=[node_id], **options)
    assert result.status == "success", statuses(result)
    snapshot = wf.take_snapshot(result, node_id, tmp_path / "snapshots", base_dir=tmp_path)
    return wf.set_snapshot(workflow, node_id, snapshot)


def outdated(workflow, inputs, tmp_path):
    return {node_id: state.outdated for node_id, state in
            wf.snapshot_states(workflow, inputs=inputs, base_dir=tmp_path).items()}


# -- a frozen node ----------------------------------------------------------------------------------------------

def test_a_snapshot_says_what_it_is_and_where_it_comes_from(tmp_path):
    inputs = files(tmp_path)
    result = wf.run_workflow(totals(), inputs=inputs)
    snapshot = wf.take_snapshot(result, "joined", tmp_path / "snapshots", base_dir=tmp_path)
    assert snapshot["path"] == f"snapshots/{snapshot['sha256']}.parquet" and (tmp_path / snapshot["path"]).is_file()
    assert (snapshot["rows"], snapshot["columns"], snapshot["file_type"]) == (3, 4, "parquet")
    assert snapshot["engine"] == result.nodes["joined"].engine and snapshot["taken_at"].endswith("+00:00")
    assert snapshot["origin"]["run_id"] == result.run_id and len(snapshot["origin"]["fingerprint"]) == 64
    json.dumps(snapshot)
    # the same data is the same file, and nothing else is left in the folder
    assert wf.take_snapshot(result, "joined", tmp_path / "snapshots")["path"] == str(tmp_path / snapshot["path"])
    assert os.listdir(tmp_path / "snapshots") == [f"{snapshot['sha256']}.parquet"]


@pytest.mark.parametrize("engine", ENGINES)
def test_it_stays_as_it_was_when_its_origin_changes(tmp_path, engine):
    inputs = files(tmp_path)
    before = wf.run_workflow(totals(), inputs=inputs, engine=engine)
    kept = frozen(totals(), "joined", inputs, tmp_path, engine=engine)
    files(tmp_path, loans=LOANS + "4,20,1000\n", clients=BIG_CLIENTS)
    after = wf.run_workflow(kept, inputs=inputs, engine=engine, base_dir=tmp_path)
    columns = ("segment", "total")
    assert records(after.data("out_totals"), *columns) == records(before.data("out_totals"), *columns)
    live = wf.run_workflow(wf.set_snapshot(kept, "joined", None), inputs=inputs, engine=engine, base_dir=tmp_path)
    assert records(live.data("out_totals"), *columns) == [("Private", 400), ("Public", 1200)]
    assert wf.set_snapshot(kept, "joined", None) == totals()


@pytest.mark.parametrize("taken", ENGINES)
@pytest.mark.parametrize("used", ENGINES)
def test_both_engines_give_the_same_from_a_snapshot(tmp_path, taken, used):
    inputs = files(tmp_path)
    kept = frozen(totals(), "joined", inputs, tmp_path, engine=taken)
    result = wf.run_workflow(kept, inputs=inputs, engine=used, base_dir=tmp_path)
    assert result.nodes["joined"].engine == used
    assert records(result.data("out_totals"), "segment", "total") == [("Commercial", 200), ("Retail", 400)]


def test_it_is_worked_in_the_engine_it_was_taken_in_unless_another_is_set(tmp_path):
    inputs = files(tmp_path)
    for engine in ENGINES:
        kept = frozen(totals(), "joined", inputs, tmp_path, engine=engine)
        assert wf.run_workflow(kept, inputs=inputs, base_dir=tmp_path).nodes["joined"].engine == engine
    assert wf.run_workflow(changed(kept, "joined", engine="pandas"), inputs=inputs,
                           base_dir=tmp_path).nodes["joined"].engine == "pandas"


def test_what_only_feeds_a_frozen_node_does_not_run(tmp_path):
    inputs = files(tmp_path)
    kept = frozen(totals(), "joined", inputs, tmp_path)
    assert wf.plan_nodes(kept) == ("joined", "by_segment", "out_joined", "out_totals")
    os.remove(inputs["loans"])  # not even its files have to be there
    result = wf.run_workflow(kept, base_dir=tmp_path)
    assert result.status == "success" and set(statuses(result)) == {"joined", "by_segment", "out_joined", "out_totals"}
    node = result.nodes["joined"]
    assert (node.rows, node.sample, node.snapshot["taken_at"]) == (3, False, _snapshot(kept, "joined")["taken_at"])
    assert result.to_dict()["nodes"][0]["snapshot"]["sha256"] == _snapshot(kept, "joined")["sha256"]
    assert result.nodes["by_segment"].snapshot is None and wf.run_workflow(
        totals(), inputs=files(tmp_path)).nodes["joined"].snapshot is None


def _snapshot(workflow, node_id):
    return next(node for node in workflow.nodes if node["id"] == node_id)["snapshot"]


def test_what_something_else_uses_still_runs(tmp_path):
    inputs = files(tmp_path)
    flow_ = flow([*totals().nodes, output("out_loans")], [*totals().edges, edge("positive", "out_loans")])
    kept = frozen(flow_, "joined", inputs, tmp_path)
    assert wf.plan_nodes(kept) == ("joined", "by_segment", "out_joined", "out_totals", "sLoans", "positive",
                                   "out_loans")
    assert wf.run_workflow(kept, inputs=inputs, base_dir=tmp_path).status == "success"


def test_each_scope_stops_at_a_frozen_node(tmp_path):
    kept = frozen(totals(), "joined", files(tmp_path), tmp_path)
    assert wf.plan_nodes(kept, scope="until", targets=["out_joined"]) == ("joined", "out_joined")
    assert wf.plan_nodes(kept, scope="until", targets=["positive"]) == ("sLoans", "positive")  # asked for, it runs
    assert wf.plan_nodes(kept, scope="branch", targets=["sLoans"]) == ("sLoans", "positive")   # nothing follows it now
    assert wf.descendants(kept, ["sLoans"]) == {"positive"}
    assert wf.descendants(kept, ["joined"]) == {"by_segment", "out_joined", "out_totals"}


def test_a_frozen_source_reads_its_snapshot(tmp_path):
    inputs = files(tmp_path)
    kept = frozen(totals(), "sLoans", inputs, tmp_path)
    files(tmp_path, loans="loan_id,client_id,balance\n9,20,5\n")
    result = wf.run_workflow(kept, inputs={"clients": inputs["clients"]}, base_dir=tmp_path)
    assert records(result.data("out_totals"), "segment", "total") == [("Commercial", 200), ("Retail", 400)]
    with pytest.raises(wf.WorkflowError) as raised:  # said, instead of reading something else than asked
        wf.run_workflow(kept, inputs=inputs, base_dir=tmp_path)
    assert raised.value.code == "invalid_request" and "snapshot" in raised.value.message


@pytest.mark.parametrize("engine", ENGINES)
def test_a_preview_reads_its_first_rows(tmp_path, engine):
    inputs = files(tmp_path)
    kept = frozen(totals(), "joined", inputs, tmp_path, engine=engine)
    small = wf.run_workflow(kept, mode="preview", sample_rows=2, base_dir=tmp_path)
    node = small.nodes["joined"]
    assert (node.rows, node.sample, node.approximate) == (2, True, False)
    assert small.nodes["by_segment"].approximate
    whole = wf.run_workflow(kept, mode="preview", sample_rows=3, base_dir=tmp_path)
    assert not whole.nodes["joined"].sample


def test_a_snapshot_that_changed_or_is_missing_is_never_used(tmp_path):
    inputs = files(tmp_path)
    kept = frozen(totals(), "joined", inputs, tmp_path)
    path = tmp_path / _snapshot(kept, "joined")["path"]
    pd.DataFrame({"segment": ["x"], "balance": [1]}).to_parquet(path)
    result = wf.run_workflow(kept, base_dir=tmp_path)
    assert result.status == "failed" and "not the one that was recorded" in result.nodes["joined"].message
    path.unlink()
    with pytest.raises(wf.WorkflowError) as raised:
        wf.run_workflow(kept, base_dir=tmp_path)
    assert (raised.value.code, raised.value.node_id) == ("snapshot_missing", "joined")
    assert wf.run_workflow(kept, base_dir=tmp_path, error_policy="fail_branch").nodes["joined"].status == "failed"
    assert wf.snapshot_states(kept, inputs=inputs, base_dir=tmp_path)["joined"].missing


def test_its_own_rule_and_its_functions_wait_until_it_is_live(tmp_path):
    inputs = loans(tmp_path)
    code = {"name": "f", "params": {},
            "source": "import pandas as pd\n\ndef f(df: pd.DataFrame):\n    raise ValueError('it ran')\n"}
    live = chain(operation("f", "drop_duplicates"))
    kept = frozen(live, "f", inputs, tmp_path)
    document = on_node(kept, "f", kind="custom", config={"operation": "custom_function", "kwargs": code},
                       on_error={"fallback": "input"})
    result = wf.run_workflow(document, base_dir=tmp_path)  # nobody allowed that code: it does not run
    assert result.status == "success" and result.nodes["f"].fallback is None


def test_the_cache_keeps_it_apart_and_never_on_disk(tmp_path):
    inputs = files(tmp_path)
    kept = frozen(changed(totals(), execution={"cache_policy": "disk"}), "joined", inputs, tmp_path)
    cache = wf.MemoryCache(disk=wf.DiskCache(tmp_path / "cache"))
    wf.run_workflow(kept, base_dir=tmp_path, cache=cache)
    again = wf.run_workflow(kept, base_dir=tmp_path, cache=cache)
    assert all(node.cached for node in again.nodes.values() if node.node_id in ("joined", "by_segment"))
    assert cache.disk.usage()["results"] == 1  # by_segment: the snapshot is a file already
    cache.clear(), cache.disk.clear()
    assert wf.run_workflow(kept, base_dir=tmp_path, cache=cache).status == "success"


def test_the_file_moves_with_its_workflow(tmp_path):
    inputs = files(tmp_path)
    kept = frozen(totals(), "joined", inputs, tmp_path)
    away = tmp_path / "away"
    shutil.copytree(tmp_path / "snapshots", away / "snapshots")
    wf.save_workflow(kept, away / "flow.json")
    shutil.rmtree(tmp_path / "snapshots")
    assert wf.run_workflow(wf.load_workflow(away / "flow.json"), base_dir=away).status == "success"


# -- what it can be taken from ----------------------------------------------------------------------------------

def refused(result, node_id, tmp_path):
    with pytest.raises(wf.WorkflowError) as raised:
        wf.take_snapshot(result, node_id, tmp_path / "snapshots")
    assert not (tmp_path / "snapshots").exists() or not os.listdir(tmp_path / "snapshots")
    return raised.value.code


def test_it_is_taken_from_a_complete_result_only(tmp_path):
    inputs = files(tmp_path)
    assert refused(wf.run_workflow(totals(), inputs=inputs, mode="preview"), "joined", tmp_path) == "invalid_request"
    full = wf.run_workflow(totals(), inputs=inputs)
    assert refused(full, "out_joined", tmp_path) == "invalid_request"  # the node before it is what can be frozen
    assert refused(full, "nothing", tmp_path) == "no_data"
    failed = wf.run_workflow(chain(operation("f", "filter_rows", where="missing > 0")), inputs=loans(tmp_path))
    assert refused(failed, "f", tmp_path) == "no_data"


@pytest.mark.parametrize("node", [
    if_("d"), by_conditions("d", {"n_rows": ROWS}, a="n_rows > 0"),
    assert_("d", {"type": "table", "expr": "n_rows > 0", "severity": "critical"}, n_rows=ROWS)])
def test_a_node_that_looks_at_its_table_each_time_is_not_frozen(tmp_path, node):
    result = wf.run_workflow(flow([source("s", "loans"), node], [edge("s", "d")]), inputs=loans(tmp_path))
    assert result.status == "success" and refused(result, "d", tmp_path) == "invalid_request"


def test_it_is_not_taken_from_an_alternative(tmp_path):
    broken = operation("f", "filter_rows", where="missing > 0")
    broken["on_error"] = {"fallback": "input"}
    result = wf.run_workflow(chain(broken, operation("g")), inputs=loans(tmp_path))
    assert result.status == "success"
    assert refused(result, "f", tmp_path) == refused(result, "g", tmp_path) == "fallback_used"
    assert wf.take_snapshot(result, "s", tmp_path / "snapshots")["rows"] == 3


def test_it_is_not_taken_when_a_file_changed_since(tmp_path):
    inputs = files(tmp_path)
    result = wf.run_workflow(totals(), inputs=inputs)
    (tmp_path / "clients.csv").write_text(BIG_CLIENTS + "30,Other\n", encoding="utf-8")
    assert refused(result, "joined", tmp_path) == "changed"
    assert wf.take_snapshot(result, "positive", tmp_path / "snapshots")["rows"] == 3  # it does not come from it


def test_a_table_in_memory_can_be_frozen_without_a_fingerprint(tmp_path):
    table = pd.DataFrame({"a": [1, 1, 2]})
    result = wf.run_workflow(chain(operation("f")), inputs={"loans": table})
    snapshot = wf.take_snapshot(result, "f", tmp_path / "snapshots", base_dir=tmp_path)
    assert snapshot["origin"]["fingerprint"] is None
    kept = wf.set_snapshot(chain(operation("f")), "f", snapshot)
    assert records(wf.run_workflow(kept, base_dir=tmp_path).data("out"), "a") == [(1,), (2,)]
    assert outdated(kept, {"loans": table}, tmp_path) == {"f": None}


# -- outdated ---------------------------------------------------------------------------------------------------

def test_it_is_outdated_when_what_it_would_give_changed(tmp_path):
    inputs = files(tmp_path)
    kept = frozen(totals(), "joined", inputs, tmp_path)
    assert outdated(kept, inputs, tmp_path) == {"joined": False}
    assert outdated(changed(kept, "positive", kwargs={"where": "balance > 150"}), inputs, tmp_path) == {"joined": True}
    assert outdated(changed(kept, "joined", kwargs={"on": ["client_id"], "how": "inner"}), inputs,
                    tmp_path) == {"joined": True}
    assert outdated(changed(kept, "by_segment", kwargs={**SUM_BY_SEGMENT, "group_by": ["client_id"]}), inputs,
                    tmp_path) == {"joined": False}  # what follows it is not what it is made from
    files(tmp_path, clients=BIG_CLIENTS)
    assert outdated(kept, inputs, tmp_path) == {"joined": True}
    files(tmp_path)  # the same content again, although it was written later
    assert outdated(kept, inputs, tmp_path) == {"joined": False}


def test_names_notes_engines_and_rules_do_not_make_it_outdated(tmp_path):
    inputs = files(tmp_path)
    kept = frozen(totals(), "joined", inputs, tmp_path)
    other = on_node(changed(kept, "positive", engine="polars"), "joined", label="All of them", cache="off",
                    on_error={"fallback": "input"})
    other = changed(other, name="Other", execution={"engine": "polars"},
                    presentation={"positions": {"joined": {"x": 1, "y": 2}}})
    assert outdated(other, inputs, tmp_path) == {"joined": False}
    text = json.dumps(kept.document).replace('"positive"', '"p2"').replace('"joined"', '"j2"')
    assert outdated(wf.parse_workflow(json.loads(text)), inputs, tmp_path) == {"j2": False}


def test_the_history_of_a_source_counts_by_what_it_does(tmp_path):
    path = loans(tmp_path)["loans"]
    first = {"function": "filter_rows", "kwargs": {"where": "balance > 100"}}
    history = {"path": path, "steps": [first]}
    kept = frozen(chain(operation("f")), "f", {"loans": history}, tmp_path)

    def now(*steps):
        return outdated(kept, {"loans": {**history, "steps": list(steps)}}, tmp_path)["f"]

    assert now({**first, "comment": "only the large ones", "id": "st_1", "enabled": True},
               {"function": "drop_duplicates", "enabled": False}) is False
    assert now() is True and now(first, {"function": "drop_duplicates"}) is True


def test_what_cannot_be_told_is_said(tmp_path):
    inputs = files(tmp_path)
    kept = frozen(totals(), "joined", inputs, tmp_path)
    assert outdated(kept, {"loans": inputs["loans"]}, tmp_path) == {"joined": None}  # clients is not given
    os.remove(inputs["loans"])
    assert outdated(kept, inputs, tmp_path) == {"joined": None}
    assert outdated(on_node(kept, "joined", snapshot={**_snapshot(kept, "joined"), "origin": {}}), files(tmp_path),
                    tmp_path) == {"joined": None}


def test_a_table_kept_elsewhere_can_be_given_as_what_a_node_gives_now(tmp_path):
    inputs = files(tmp_path)
    now = wf.node_fingerprint(totals(), "joined", inputs=inputs)
    kept = frozen(totals(), "joined", inputs, tmp_path)
    assert _snapshot(kept, "joined")["origin"]["fingerprint"] == now
    assert wf.node_fingerprint(kept, "joined", inputs=inputs) == now  # what it would give if it were live
    assert wf.node_fingerprint(totals(), "joined") is None  # nobody said where its data is
    with pytest.raises(wf.WorkflowError) as raised:
        wf.node_fingerprint(totals(), "nothing")
    assert raised.value.code == "unknown_node"


def test_a_snapshot_after_another_depends_on_its_content(tmp_path):
    inputs = files(tmp_path)
    kept = frozen(frozen(totals(), "positive", inputs, tmp_path), "joined", inputs, tmp_path, base_dir=tmp_path)
    assert outdated(kept, inputs, tmp_path) == {"positive": False, "joined": False}
    files(tmp_path, loans=LOANS + "4,20,1000\n")
    assert outdated(kept, inputs, tmp_path) == {"positive": True, "joined": False}  # it still gets the same
    assert outdated(wf.set_snapshot(kept, "positive", None), inputs, tmp_path) == {"joined": True}


def test_only_what_follows_a_change_is_old(tmp_path):
    """§15: a change of a node reaches its transitive descendants only, and a frozen one stops it."""
    before = totals()
    after = changed(before, "positive", kwargs={"where": "balance > 150"})

    def old(one, other):
        first, second = wf.node_digests(one), wf.node_digests(other)
        return {node_id for node_id in second if first.get(node_id) != second[node_id]}

    assert old(before, after) == {"positive"} | wf.descendants(before, ["positive"])
    kept = frozen(before, "joined", files(tmp_path), tmp_path)
    assert old(kept, changed(kept, "positive", kwargs={"where": "balance > 150"})) == {"positive"}
    assert old(before, kept) == {"joined"} | wf.descendants(before, ["joined"])  # they take other data now
    assert wf.semantic_digest(before) != wf.semantic_digest(kept)


def test_an_independent_branch_is_not_computed_again(tmp_path):
    inputs, cache = files(tmp_path), wf.MemoryCache()
    wf.run_workflow(totals(), inputs=inputs, cache=cache)
    after = wf.run_workflow(changed(totals(), "positive", kwargs={"where": "balance > 150"}), inputs=inputs,
                            cache=cache)
    assert {node_id for node_id, node in after.nodes.items() if not node.cached and node_id[:3] != "out"} == {
        "positive", "joined", "by_segment"}


# -- the document -----------------------------------------------------------------------------------------------

def test_a_wrong_snapshot_is_refused():
    good = {"path": "a.parquet", "sha256": "0" * 64}
    assert on_node(totals(), "joined", snapshot={**good, "later": 1}).nodes[4]["snapshot"]["later"] == 1
    for wrong in (None, "a.parquet", {}, {"path": "a.parquet"}, {**good, "path": " "}, {**good, "sha256": "abc"},
                  {**good, "origin": 3}):
        with pytest.raises(wf.WorkflowError) as raised:
            on_node(totals(), "joined", snapshot=wrong)
        assert (raised.value.code, raised.value.node_id) == ("invalid_format", "joined")
    assert codes(on_node(totals(), "out_joined", snapshot=good)) == [("invalid_config", "out_joined")]


def test_a_frozen_node_is_still_checked():
    """It can go back to live at any time: what is wrong with it is said meanwhile."""
    good = {"path": "a.parquet", "sha256": "0" * 64}
    assert codes(flow([on_node(totals(), "positive", snapshot=good).nodes[2], output("o")],
                      [edge("positive", "o")])) == [("missing_input", "positive")]


def test_a_frozen_node_does_not_go_into_a_subpipeline(tmp_path):
    kept = frozen(chain(operation("f"), operation("g")), "f", loans(tmp_path), tmp_path)
    with pytest.raises(wf.WorkflowError) as raised:
        wf.collapse_to_subpipeline(kept, ["f", "g"])
    assert (raised.value.code, raised.value.node_id) == ("frozen_node", "f")


def test_setting_a_snapshot_changes_nothing_else():
    good = {"path": "a.parquet", "sha256": "0" * 64}
    before = totals().document
    one = wf.set_snapshot(totals(), "joined", good)
    good["path"] = "other"  # it keeps its own copy
    assert _snapshot(one, "joined")["path"] == "a.parquet"
    rest = copy.deepcopy(one.document)
    del rest["definition"]["nodes"][4]["snapshot"]
    assert rest == before
    with pytest.raises(wf.WorkflowError) as raised:
        wf.set_snapshot(totals(), "nothing", good)
    assert raised.value.code == "unknown_node"


# -- the states of a source --------------------------------------------------------------------------------------

STEPS = [{"id": "st_1", "function": "filter_rows", "kwargs": {"where": "balance > 100"}},
         {"id": "st_2", "function": "drop_duplicates", "kwargs": {}, "enabled": False},
         {"id": "st_3", "function": "sort_rows", "kwargs": {"by": ["loan_id"], "descending": True}},
         {"id": "st_4", "function": "join", "kwargs": {"other": "clients", "on": ["client_id"]}}]


def at(state, **definition):
    node = {"id": "s", "kind": "source", "config": {"source": "loans", "state": state}}
    if definition:
        node["config"]["definition"] = definition
    return flow([node, output("out")], [edge("s", "out")])


@pytest.mark.parametrize("engine", ENGINES)
def test_a_source_can_stay_at_a_step_of_its_history(tmp_path, engine):
    paths = files(tmp_path)
    given = {"path": paths["loans"], "steps": STEPS, "datasets": {"clients": {"path": paths["clients"]}}}

    def ids(state, inputs=None, **definition):
        table = wf.run_workflow(at(state, **definition), inputs=inputs, engine=engine).data("out")
        return [int(value) for value in table["loan_id"]], "segment" in list(table.columns)

    for told in ({"inputs": {"loans": given}}, given):
        assert ids("current", **told) == ids(None, **told) == ([3, 2], True)
        assert ids("original", **told) == ([1, 2, 3], False)
        assert ids({"step": "st_1"}, **told) == ids({"step": "st_2"}, **told) == ([2, 3], False)
        assert ids({"step": "st_3"}, **told) == ([3, 2], False)


def test_what_a_later_step_reads_is_not_needed(tmp_path):
    paths = files(tmp_path)
    given = {"path": paths["loans"], "steps": STEPS, "datasets": {"clients": {"path": str(tmp_path / "gone.csv")}}}
    for state in ("original", {"step": "st_3"}):
        assert wf.run_workflow(at(state), inputs={"loans": given}).status == "success"
    with pytest.raises(wf.WorkflowError) as raised:
        wf.run_workflow(at("current"), inputs={"loans": given})
    assert raised.value.code == "unresolved_source"


def test_a_step_that_is_not_there_is_never_taken_for_another(tmp_path):
    path = loans(tmp_path)["loans"]
    for given in (path, {"path": path, "steps": STEPS[:1]}):
        with pytest.raises(wf.WorkflowError) as raised:
            wf.run_workflow(at({"step": "st_9"}), inputs={"loans": given})
        assert (raised.value.code, raised.value.node_id) == ("unresolved_source", "s")
        assert "st_9" in raised.value.message


def test_the_state_of_a_source_is_checked():
    for wrong in ("yesterday", 3, {}, {"step": ""}, {"step": 2}):
        assert codes(at(wrong)) == [("invalid_config", "s")]
    for right in (None, "current", "original", {"step": "st_1"}):
        assert codes(at(right)) == []


def test_only_the_steps_it_goes_through_make_it_old(tmp_path):
    path, cache = loans(tmp_path)["loans"], wf.MemoryCache()

    def cached(*steps):
        given = {"loans": {"path": path, "steps": list(steps)}}
        return wf.run_workflow(at({"step": "st_1"}), inputs=given, cache=cache).nodes["s"].cached

    assert not cached(*STEPS[:3])
    assert cached(STEPS[0], {**STEPS[2], "kwargs": {"by": ["balance"]}})  # a later one changed
    assert not cached({**STEPS[0], "kwargs": {"where": "balance > 0"}})   # it follows the ones before
