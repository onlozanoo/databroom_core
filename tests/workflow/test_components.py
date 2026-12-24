"""Nodes made from a component (a pipeline, a function or a macro kept elsewhere): an independent copy, pinned at a
version or always at the latest one. A version is told by its content, nothing incompatible is dropped, and a run says
which one it used."""

import copy
import json

import pytest

from databroom import workflow as wf
from databroom.core import custom as own_code
from databroom.core.snapshots import write_snapshot
from tests.workflow.graphs import codes, edge, flow, output, source
from tests.workflow.graphs_own import DOUBLE, TIDY, custom, macro, pipeline, subpipeline
from tests.workflow.runs import chain, files, loans, records, statuses

ABOVE_100 = pipeline(("filter_rows", {"where": "balance > 100"}))
ABOVE_200 = pipeline(("filter_rows", {"where": "balance > 200"}))
ENRICH = pipeline(("join", {"other": "clients", "on": ["client_id"]}))
TRIPLE = DOUBLE.replace("factor: int = 2", "times: int = 3, note: str = \"\"").replace("* factor", "* times")
FUNCTION = {"operation": "custom_function", "kwargs": {"name": "double", "source": DOUBLE}}
OTHER_FUNCTION = {"operation": "custom_function", "kwargs": {"name": "double", "source": TRIPLE}}
MACRO = {"operation": "macro", "kwargs": {"definition": TIDY}}


def content(document):
    return {"pipeline": document}


def node_of(workflow, node_id="n"):
    return next(node for node in workflow.nodes if node["id"] == node_id)


def made_from(document=ABOVE_100, mode="pinned", component_id="pl_1", name="Large loans"):
    """A workflow with the node "n" made from a pipeline."""
    return wf.use_component(chain(subpipeline("n", ABOVE_100)), "n", content(document), component_id=component_id,
                            mode=mode, name=name)


def given(tmp_path, workflow, **options):
    result = wf.run_workflow(workflow, inputs=loans(tmp_path), **options)
    assert result.status == "success", result.nodes
    return [row[0] for row in records(result.data("out"), "loan_id")]


# -- the format ---------------------------------------------------------------------------------------------------

def with_component(component, node=None):
    workflow = chain(subpipeline("n", ABOVE_100) if node is None else node)
    document = workflow.document
    next(item for item in document["definition"]["nodes"] if item["id"] == "n")["component"] = component
    return document


@pytest.mark.parametrize("component", [
    "pl_1", {}, {"id": "", "mode": "live"}, {"id": "pl_1"}, {"id": "pl_1", "mode": "embedded"},
    {"id": "pl_1", "mode": "pinned"}, {"id": "pl_1", "mode": "pinned", "digest": "abc"},
    {"id": "pl_1", "mode": "live", "digest": 3}, {"id": "pl_1", "mode": "live", "name": 3},
])
def test_a_reference_that_says_nothing_is_not_read(component):
    with pytest.raises(wf.WorkflowError) as error:
        wf.parse_workflow(with_component(component))
    assert error.value.code == "invalid_format" and error.value.node_id == "n"


def test_a_workflow_keeps_what_it_says_of_its_components(tmp_path):
    workflow = made_from()
    assert node_of(workflow)["component"] == {
        "id": "pl_1", "mode": "pinned", "digest": wf.component_digest(content(ABOVE_100)), "name": "Large loans"}
    wf.save_workflow(workflow, tmp_path / "w.json")
    assert wf.load_workflow(tmp_path / "w.json") == workflow


def test_the_schema_describes_the_reference():
    jsonschema = pytest.importorskip("jsonschema")
    schema = wf.workflow_schema()
    jsonschema.validate(made_from().document, schema)
    jsonschema.validate(made_from(mode="live").document, schema)
    with pytest.raises(jsonschema.ValidationError):
        jsonschema.validate(with_component({"id": "pl_1", "mode": "other"}), schema)


def test_only_what_runs_a_pipeline_or_own_code_comes_from_a_component():
    document = with_component({"id": "pl_1", "mode": "live"})
    for item in document["definition"]["nodes"]:
        if item["id"] == "s":
            item["component"] = {"id": "pl_1", "mode": "live"}
    assert ("invalid_config", "s") in codes(wf.parse_workflow(document))


# -- what a version is --------------------------------------------------------------------------------------------

def test_a_version_is_its_content_wherever_its_files_are():
    kept = {"path": "a/clients.parquet", "file_type": "parquet", "read_options": {}, "sha256": "a" * 64}
    one = {**ENRICH, "datasets": {"clients": kept}}
    moved = {**copy.deepcopy(one), "databroom_version": "9.9",
             "datasets": {"clients": {**kept, "path": "C:/b.parquet"}}}
    assert wf.component_digest(content(one)) == wf.component_digest(content(moved))
    assert wf.component_digest(content(ABOVE_100)) == wf.component_digest(content(ABOVE_100["steps"]))  # a v1 file

    others = [{**one, "datasets": {"clients": {**kept, "sha256": "b" * 64}}},
              {**one, "steps": [{**one["steps"][0], "comment": "Adds the segment"}]},
              {**one, "steps": [*one["steps"], *ABOVE_100["steps"]]}, ABOVE_200]
    assert len({wf.component_digest(content(item)) for item in (one, *others)}) == 5


def test_a_function_and_a_macro_are_told_by_their_code_and_their_document():
    assert wf.component_digest(FUNCTION) == own_code.digest(DOUBLE)
    assert wf.component_digest(FUNCTION) == wf.component_digest(
        {"operation": "custom_function", "kwargs": {"name": "double", "source": DOUBLE.replace("\n", "\r\n")}})
    in_another_order = dict(reversed(list(TIDY.items())))
    assert wf.component_digest(MACRO) == wf.component_digest(
        {"operation": "macro", "kwargs": {"definition": in_another_order}})
    changed = {**TIDY, "steps": [{"function": "filter_rows", "kwargs": {"where": "balance > 5"}}]}
    assert wf.component_digest(MACRO) != wf.component_digest(
        {"operation": "macro", "kwargs": {"definition": changed}})


@pytest.mark.parametrize("wrong", [{}, {"pipeline": 3}, {"operation": "filter_rows", "kwargs": {}},
                                   {"operation": "macro", "kwargs": {}}, {"operation": "custom_function"}])
def test_what_is_no_component_has_no_version(wrong):
    with pytest.raises(wf.WorkflowError) as error:
        wf.component_digest(wrong)
    assert error.value.code == "invalid_component"


# -- the three ways of using one ----------------------------------------------------------------------------------

@pytest.mark.parametrize("engine", ["pandas", "polars"])
def test_the_three_ways_give_the_same_from_the_same_version(tmp_path, engine):
    copied = wf.use_component(made_from(), "n", content(ABOVE_100))
    assert "component" not in node_of(copied) and node_of(copied)["config"]["pipeline"] == ABOVE_100
    pinned, live = made_from(), made_from(mode="live")
    assert node_of(live)["config"] == {}
    expected = [2, 3]
    assert given(tmp_path, copied, engine=engine) == given(tmp_path, pinned, engine=engine) == expected
    assert given(tmp_path, live, engine=engine, components={"pl_1": content(ABOVE_100)}) == expected


def test_only_a_live_one_follows_the_latest_version(tmp_path):
    """And the version a run used can be pinned to have its result again."""
    pinned, live, cache = made_from(), made_from(mode="live"), wf.MemoryCache()
    now = {"pl_1": content(ABOVE_100)}
    first = wf.run_workflow(live, inputs=loans(tmp_path), components=now, cache=cache)
    now = {"pl_1": content(ABOVE_200)}  # it was changed
    assert given(tmp_path, live, components=now, cache=cache) == [3]
    assert given(tmp_path, pinned, cache=cache) == [2, 3]

    used = first.nodes["n"].component
    assert used == {"id": "pl_1", "name": "Large loans", "mode": "live",
                    "digest": wf.component_digest(content(ABOVE_100))}
    versions = {wf.component_digest(item): item for item in map(content, (ABOVE_100, ABOVE_200))}
    again = wf.use_component(live, "n", versions[used["digest"]], component_id="pl_1")
    assert given(tmp_path, again) == [row[0] for row in records(first.data("out"), "loan_id")] == [2, 3]


def test_a_run_says_the_version_of_each_component(tmp_path):
    result = wf.run_workflow(made_from(), inputs=loans(tmp_path))
    said = {node["node_id"]: node["component"] for node in result.to_dict()["nodes"]}
    assert said["s"] is None and said["out"] is None
    assert said["n"]["mode"] == "pinned" and said["n"]["digest"] == wf.component_digest(content(ABOVE_100))


def test_a_live_one_is_never_run_without_its_latest_version(tmp_path):
    live = made_from(mode="live")
    assert codes(live) == [("unresolved_component", "n")]
    with pytest.raises(wf.WorkflowError) as error:
        wf.run_workflow(live, inputs=loans(tmp_path))
    assert error.value.code == "unresolved_component" and "Large loans" in str(error.value)
    # what does not need it runs
    assert wf.run_workflow(live, inputs=loans(tmp_path), scope="until", targets=["s"]).status == "success"


def test_the_versions_given_are_of_the_components_the_workflow_follows(tmp_path):
    for components, code in (({"pl_2": content(ABOVE_100)}, "invalid_request"), ({"pl_1": FUNCTION}, "invalid_request"),
                             ({"pl_1": {"pipeline": 3}}, "invalid_component")):
        with pytest.raises(wf.WorkflowError) as error:
            wf.run_workflow(made_from(mode="live"), inputs=loans(tmp_path), components=components)
        assert error.value.code == code
    with pytest.raises(wf.WorkflowError):  # a pinned one follows nothing
        wf.run_workflow(made_from(), inputs=loans(tmp_path), components={"pl_1": content(ABOVE_200)})


def test_a_pinned_one_that_was_edited_is_refused(tmp_path):
    document = made_from().document
    node = next(item for item in document["definition"]["nodes"] if item["id"] == "n")
    node["config"]["pipeline"]["steps"][0]["kwargs"]["where"] = "balance > 0"
    edited = wf.parse_workflow(document)
    assert codes(edited) == [("component_changed", "n")]
    with pytest.raises(wf.WorkflowError) as error:
        wf.run_workflow(edited, inputs=loans(tmp_path))
    assert error.value.code == "component_changed"


def test_a_live_one_carries_no_content_of_its_own():
    document = made_from(mode="live").document
    next(item for item in document["definition"]["nodes"] if item["id"] == "n")["config"]["pipeline"] = ABOVE_100
    assert codes(wf.parse_workflow(document)) == [("invalid_config", "n")]


def test_resolving_pins_the_live_ones_and_changes_nothing_else():
    live = made_from(mode="live")
    before = live.document
    fixed = wf.resolve_components(live, {"pl_1": content(ABOVE_200)})
    assert live.document == before
    assert node_of(fixed)["component"]["mode"] == "pinned"
    assert node_of(fixed)["component"]["digest"] == wf.component_digest(content(ABOVE_200))
    assert codes(fixed) == []
    assert wf.resolve_components(live, {}) == live  # what nobody gives stays as it is


# -- what belongs to the node -------------------------------------------------------------------------------------

def test_another_version_keeps_what_is_of_the_node():
    node = {**subpipeline("n", ABOVE_100), "label": "Mine", "cache": "memory", "on_error": {"fallback": "input"}}
    node["config"]["engine"] = "polars"
    workflow = wf.use_component(chain(node), "n", content(ABOVE_200), component_id="pl_1")
    changed = node_of(workflow)
    assert changed["config"] == {"engine": "polars", "pipeline": ABOVE_200}
    assert (changed["label"], changed["cache"], changed["on_error"]) == ("Mine", "memory", {"fallback": "input"})
    assert node_of(wf.use_component(workflow, "n", content(ABOVE_200), component_id="pl_1",
                                    mode="live"))["config"] == {"engine": "polars"}


def test_the_values_of_the_fields_that_are_still_there_are_kept():
    workflow = wf.use_component(chain(custom("n", factor=5)), "n", FUNCTION, component_id="op_1")
    assert node_of(workflow)["config"]["kwargs"] == {"name": "double", "source": DOUBLE, "params": {"factor": 5}}
    other = wf.use_component(workflow, "n", OTHER_FUNCTION, component_id="op_1")
    assert node_of(other)["config"]["kwargs"] == {"name": "double", "source": TRIPLE, "params": {}}
    assert codes(other) == []

    live = wf.use_component(workflow, "n", FUNCTION, component_id="op_1", mode="live")
    assert node_of(live)["config"] == {"kwargs": {"params": {"factor": 5}}}
    # its latest version lost the field: that is said, not dropped
    assert codes(wf.resolve_components(live, {"op_1": OTHER_FUNCTION})) == [("invalid_config", "n")]


@pytest.mark.parametrize("mode", ["pinned", "live"])
def test_functions_and_macros_are_components_too(tmp_path, mode):
    for node, version, expected in ((custom("n", factor=10), FUNCTION, [1000, 2000, 3000]),
                                    (macro("n", condition="balance > 250"), MACRO, [300])):
        workflow = wf.use_component(chain(node), "n", version, component_id="op_1", mode=mode)
        given_now = {"components": {"op_1": version}} if mode == "live" else {}
        with own_code.trusted():
            result = wf.run_workflow(workflow, inputs=loans(tmp_path), **given_now)
        assert result.status == "success", result.nodes["n"].message
        assert [row[0] for row in records(result.data("out"), "balance")] == expected


def test_code_of_a_component_needs_permission_as_any_other(tmp_path):
    live = wf.use_component(chain(custom("n")), "n", FUNCTION, component_id="op_1", mode="live")
    result = wf.run_workflow(live, inputs=loans(tmp_path), components={"op_1": FUNCTION})
    assert result.status == "failed" and result.nodes["n"].status == "failed"
    risky = wf.parse_workflow({**live.document, "definition": {**live.document["definition"], "nodes": [
        {**node, "on_error": {"retries": 2}} if node["id"] == "n" else node for node in live.nodes]}})
    assert codes(wf.resolve_components(risky, {"op_1": FUNCTION})) == [("invalid_config", "n")]


def test_a_component_goes_in_a_node_of_its_kind():
    for node, version in ((subpipeline("n", ABOVE_100), FUNCTION), (custom("n"), content(ABOVE_100))):
        with pytest.raises(wf.WorkflowError) as error:
            wf.use_component(chain(node), "n", version, component_id="x")
        assert (error.value.code, error.value.node_id) == ("invalid_request", "n")
    with pytest.raises(wf.WorkflowError) as error:
        wf.use_component(chain(custom("n")), "nothing", FUNCTION, component_id="x")
    assert error.value.code == "unknown_node"
    with pytest.raises(wf.WorkflowError) as error:
        wf.use_component(chain(custom("n")), "n", FUNCTION, component_id="x", mode="latest")
    assert error.value.code == "invalid_request"
    with pytest.raises(wf.WorkflowError) as error:
        wf.use_component(chain(custom("n")), "n", FUNCTION, mode="live")  # the latest version of what?
    assert error.value.code == "invalid_request"


# -- versions that do not fit -------------------------------------------------------------------------------------

def enriched(mode="pinned"):
    """Loans joined to Clients inside a component, with the connection it asks for."""
    nodes = [source("sLoans", "loans"), source("sClients", "clients"), subpipeline("n", ENRICH), output("out")]
    edges = [edge("sLoans", "n"), edge("sClients", "n", "ref:clients"), edge("n", "out")]
    return wf.use_component(flow(nodes, edges), "n", content(ENRICH), component_id="pl_1", mode=mode)


def test_a_version_that_does_not_fit_loses_no_connection(tmp_path):
    before = enriched()
    assert codes(before) == []
    without = wf.use_component(before, "n", content(ABOVE_100), component_id="pl_1")
    assert without.edges == before.edges
    assert codes(without) == [("unknown_port", "n")]
    with pytest.raises(wf.WorkflowError):
        wf.run_workflow(without, inputs=files(tmp_path))

    asks_more = pipeline(("join", {"other": "clients", "on": ["client_id"]}),
                         ("join", {"other": "regions", "on": ["segment"]}))
    live = enriched("live")
    assert codes(wf.resolve_components(live, {"pl_1": content(ENRICH)})) == []
    assert codes(wf.resolve_components(live, {"pl_1": content(asks_more)})) == [("missing_input", "n")]
    assert codes(wf.resolve_components(live, {"pl_1": content(ABOVE_100)})) == [("unknown_port", "n")]


# -- what is computed ---------------------------------------------------------------------------------------------

def test_how_a_version_is_followed_is_no_change_of_what_is_computed():
    copied, pinned, live = chain(subpipeline("n", ABOVE_100)), made_from(), made_from(mode="live")
    assert wf.semantic_digest(copied) == wf.semantic_digest(pinned)
    assert wf.node_digests(copied) == wf.node_digests(pinned)
    fixed = wf.resolve_components(live, {"pl_1": content(ABOVE_100)})
    assert wf.semantic_digest(fixed) == wf.semantic_digest(pinned)
    # by itself, what it gives is not known: only what it follows
    other = made_from(mode="live", component_id="pl_2")
    assert len({wf.semantic_digest(item) for item in (pinned, live, other)}) == 3
    assert len({wf.node_digests(item)["out"] for item in (pinned, live, other)}) == 3


def test_a_result_is_taken_from_the_cache_however_the_version_is_followed(tmp_path):
    cache = wf.MemoryCache()
    wf.run_workflow(made_from(), inputs=loans(tmp_path), cache=cache)
    again = wf.run_workflow(made_from(mode="live"), inputs=loans(tmp_path), cache=cache,
                            components={"pl_1": content(ABOVE_100)})
    assert again.nodes["n"].cached and again.nodes["n"].component["mode"] == "live"


def test_a_frozen_node_does_not_need_its_component(tmp_path):
    inputs, live = loans(tmp_path), made_from(mode="live")
    components = {"pl_1": content(ABOVE_100)}
    result = wf.run_workflow(live, inputs=inputs, components=components, cache=wf.MemoryCache())
    frozen = wf.set_snapshot(live, "n", wf.take_snapshot(result, "n", tmp_path / "kept"))
    assert codes(frozen) == []
    alone = wf.run_workflow(frozen, inputs=inputs)
    assert statuses(alone)["out"] == "success" and alone.nodes["n"].component is None
    # whether it would give something else is known with the latest version
    assert wf.snapshot_states(frozen, inputs=inputs)["n"].outdated is None
    for document, outdated in ((ABOVE_100, False), (ABOVE_200, True)):
        now = wf.resolve_components(frozen, {"pl_1": content(document)})
        assert wf.snapshot_states(now, inputs=inputs)["n"].outdated is outdated


def test_a_pinned_one_becomes_steps_of_a_subpipeline_and_a_live_one_does_not():
    nodes = [source("s", "loans"), subpipeline("n", ABOVE_100), macro("m"), output("out")]
    workflow = wf.use_component(flow(nodes, [edge("s", "n"), edge("n", "m"), edge("m", "out")]), "n",
                                content(ABOVE_100), component_id="pl_1")
    made, node_id = wf.collapse_to_subpipeline(workflow, ["n", "m"])
    assert "component" not in node_of(made, node_id)
    assert [step["function"] for step in node_of(made, node_id)["config"]["pipeline"]["steps"]] == ["filter_rows",
                                                                                                    "macro"]
    live = wf.use_component(workflow, "n", content(ABOVE_100), component_id="pl_1", mode="live")
    with pytest.raises(wf.WorkflowError) as error:
        wf.collapse_to_subpipeline(live, ["n", "m"])
    assert (error.value.code, error.value.node_id) == ("live_component", "n")


# -- what changes between two versions ----------------------------------------------------------------------------

def test_what_changes_between_two_pipelines():
    before = pipeline(("remove_empty_cols", {}), ("filter_rows", {"where": "balance > 100"}),
                      ("join", {"other": "clients", "on": ["client_id"]}))
    after = pipeline(("filter_rows", {"where": "balance > 200"}), ("join", {"other": "clients", "on": ["client_id"]}),
                     ("join", {"other": "regions", "on": ["segment"]}))
    changes = wf.compare_components(content(before), content(after))
    assert not changes["same"]
    assert [(item["change"], item["before_at"], item["after_at"]) for item in changes["steps"]] == [
        ("removed", 0, None), ("changed", 1, 0), ("added", None, 2)]
    changed = changes["steps"][1]
    assert changed["before"]["kwargs"] == {"where": "balance > 100"}
    assert changed["after"]["kwargs"] == {"where": "balance > 200"}
    assert changes["inputs"] == {"added": ["regions"], "removed": []}
    assert changes["code"] is None

    nothing = wf.compare_components(content(before), content(copy.deepcopy(before)))
    assert nothing["same"] and nothing["steps"] == []


def test_what_changes_in_the_data_a_pipeline_carries():
    def carrying(sha256, *names):
        return content({**ENRICH, "datasets": {name: {"path": f"{name}.parquet", "sha256": sha256} for name in names}})

    changes = wf.compare_components(carrying("a" * 64, "clients"), carrying("b" * 64, "clients"))
    assert changes["datasets"] == {"added": [], "removed": [], "changed": ["clients"]} and changes["steps"] == []
    changes = wf.compare_components(content(ENRICH), carrying("a" * 64, "clients"))
    assert changes["datasets"]["added"] == ["clients"]
    assert changes["inputs"] == {"added": [], "removed": ["clients"]}  # it brings what it asked for


def test_what_changes_in_a_function_and_a_macro():
    changes = wf.compare_components(FUNCTION, OTHER_FUNCTION)
    assert changes["fields"] == {"added": ["times", "note"], "removed": ["factor"], "changed": []}
    assert '-    df["balance"] = df["balance"] * factor' in changes["code"]
    assert '+    df["balance"] = df["balance"] * times' in changes["code"]
    default = {"operation": "custom_function",
               "kwargs": {"name": "double", "source": DOUBLE.replace("int = 2", "int = 4")}}
    assert wf.compare_components(FUNCTION, default)["fields"] == {"added": [], "removed": [], "changed": ["factor"]}

    other = copy.deepcopy(TIDY)
    other["steps"].append({"function": "remove_empty_cols", "kwargs": {}})
    changes = wf.compare_components(MACRO, {"operation": "macro", "kwargs": {"definition": other}})
    assert [item["change"] for item in changes["steps"]] == ["added"] and changes["code"] is None
    with pytest.raises(wf.WorkflowError):
        wf.compare_components(FUNCTION, content(ABOVE_100))


def test_a_version_with_operations_of_another_databroom_can_be_compared():
    newer = pipeline(("an_operation_of_the_future", {"x": 1}))
    changes = wf.compare_components(content(ENRICH), content(newer))
    assert [item["change"] for item in changes["steps"]] == ["removed", "added"]


# -- files and the command line -----------------------------------------------------------------------------------

def saved(tmp_path, document=None):
    """A pipeline file beside the data it carries."""
    folder = tmp_path / "saved"
    (folder / "data").mkdir(parents=True, exist_ok=True)
    if document is None:
        import pandas as pd
        info = write_snapshot(pd.DataFrame({"client_id": [10, 20], "segment": ["Retail", "Commercial"]}),
                              folder / "data" / "clients.parquet")
        document = {**ENRICH, "datasets": {"clients": {
            "path": "data/clients.parquet", "file_type": "parquet", "read_options": {}, "sha256": info.sha256}}}
    (folder / "p.json").write_text(json.dumps(document), encoding="utf-8")
    return folder / "p.json"


def test_a_component_is_read_from_its_file_with_its_data(tmp_path):
    version = wf.read_component(saved(tmp_path))
    kept = version["pipeline"]["datasets"]["clients"]["path"]
    assert kept == str((tmp_path / "saved" / "data" / "clients.parquet").resolve())
    live = made_from(mode="live")
    assert given(tmp_path, live, components={"pl_1": version}) == [1, 2, 3]

    (tmp_path / "double.py").write_text(DOUBLE, encoding="utf-8")
    (tmp_path / "tidy.json").write_text(json.dumps(TIDY), encoding="utf-8")
    assert wf.component_digest(wf.read_component(tmp_path / "double.py")) == wf.component_digest(FUNCTION)
    assert wf.component_digest(wf.read_component(str(tmp_path / "tidy.json"))) == wf.component_digest(MACRO)


@pytest.mark.parametrize("name, text", [
    ("a.txt", "x"), ("a.json", "{"), ("a.json", '{"format": "other"}'), ("a.py", "x = 1"), ("a.json", "3")])
def test_a_file_that_has_no_component_says_so(tmp_path, name, text):
    (tmp_path / name).write_text(text, encoding="utf-8")
    with pytest.raises(wf.WorkflowError) as error:
        wf.read_component(tmp_path / name)
    assert error.value.code == "invalid_component"


def test_the_command_line_takes_the_latest_versions(tmp_path):
    from typer.testing import CliRunner

    from databroom.cli.main import app

    wf.save_workflow(made_from(mode="live"), tmp_path / "w.json")
    given_loans = f"loans={loans(tmp_path)['loans']}"
    report = tmp_path / "r.json"
    asked = ["workflow", "run", str(tmp_path / "w.json"), "-i", given_loans, "-o", f"out={tmp_path / 'out.csv'}"]
    refused = CliRunner().invoke(app, asked)
    assert refused.exit_code == 1 and "unresolved_component" in refused.output
    done = CliRunner().invoke(app, [*asked, "--component", f"pl_1={saved(tmp_path, ABOVE_200)}", "--report",
                                    str(report)])
    assert done.exit_code == 0, done.output
    assert "Large loans" in done.output
    assert (tmp_path / "out.csv").read_text(encoding="utf-8").splitlines()[1:] == ["3,10,300"]
    node = next(item for item in json.loads(report.read_text(encoding="utf-8"))["nodes"] if item["node_id"] == "n")
    assert node["component"]["digest"] == wf.component_digest(content(ABOVE_200))
    wrong = CliRunner().invoke(app, [*asked, "--component", f"pl_1={tmp_path / 'nothing.json'}"])
    assert wrong.exit_code == 1
