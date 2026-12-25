"""Loops: what is computed again and what is not, one round at a time, what they carry inside and what they freeze."""

import json

import pandas as pd
import pytest
from typer.testing import CliRunner

from databroom import workflow as wf
from databroom.cli.main import app
from databroom.core import custom as own
from databroom.workflow import executor
from tests.workflow.bound import bound, declared, of, param, value
from tests.workflow.branching import branch, failed, if_, measured, ran, run
from tests.workflow.graphs import edge, flow, operation, output, source
from tests.workflow.graphs_own import custom, macro, pipeline, subpipeline
from tests.workflow.looping import (ENGINES, GROUPS, LOANS, SEGMENT, alone, cells, derived, done, each, entry, gathers,
                                    gives, inside, loans, loop, row, shows, tagged, values_of)
from tests.workflow.test_node_snapshots import frozen, outdated

CSV = "loan_id,segment,balance\n1,Retail,100\n2,SME,200\n3,Retail,300\n4,Corp,400\n5,SME,500\n"


@pytest.fixture
def path(tmp_path):
    (tmp_path / "loans.csv").write_text(CSV, encoding="utf-8")
    return tmp_path / "loans.csv"


@pytest.fixture
def worked(monkeypatch):
    """``(node, rows it got)`` of every operation that is computed."""
    seen, as_it_was = [], executor._run_operation

    def spy(node, inputs):
        seen.append((node["id"], len(inputs[0][1])))
        return as_it_was(node, inputs)

    monkeypatch.setattr(executor, "_run_operation", spy)
    return seen


def taken(seen):
    found = list(seen)
    seen.clear()
    return found


# -- what is computed again -----------------------------------------------------------------------------------------

@pytest.mark.parametrize("engine", ENGINES)
def test_only_the_rounds_that_change_are_computed_again(path, worked, engine):
    cache, inputs, workflow = wf.MemoryCache(), {"loans": str(path)}, each(tagged())
    options = {"cache": cache, "engine": engine, "keep": "results", "limits": {"parallel": 1}}
    first = done(workflow, inputs, **options)
    assert taken(worked) == [("t", 2), ("t", 2), ("t", 1)]
    again = done(workflow, inputs, **options)
    assert taken(worked) == [] and again.nodes["f"].cached and again.nodes["f"].cached_in == "memory"
    assert cells(again.data("out"), "tag") == cells(first.data("out"), "tag")
    assert again.nodes["f"].rounds == first.nodes["f"].rounds and again.nodes["f"].outputs == first.nodes["f"].outputs
    # one group has another row: the others are as they were
    path.write_text(CSV + "6,Corp,600\n", encoding="utf-8")
    changed = done(workflow, inputs, **options)
    assert changed.nodes["f"].rounds["ran"][2]["rows"] == {"out:o": 2}
    # a change after the loop does not run it, and one inside runs it all
    done(alone(loop("f", *row(entry(), tagged(), gives())), ends=[]), inputs, **options)
    taken(worked)
    done(each(tagged(), derived("more", x="1")), inputs, **options)
    assert {name for name, _ in taken(worked)} == {"more"}


def test_the_rounds_over_values_that_were_there_are_not_computed_again(path, worked):
    cache, inputs = wf.MemoryCache(), {"loans": str(path)}
    done(each(tagged(), over=values_of("string", "a", "b")), inputs, cache=cache, limits={"parallel": 1})
    assert len(taken(worked)) == 2
    done(each(tagged(), over=values_of("string", "b", "c", "a")), inputs, cache=cache, limits={"parallel": 1})
    assert len(taken(worked)) == 1


def test_a_round_that_failed_does_not_lose_the_others(path, worked):
    check = {"id": "a", "kind": "assert", "config": {"checks": [{"type": "range", "column": "balance", "max": 400}]}}
    nodes = [entry(), tagged(), check, gives()]
    edges = [inside("i", "t"), inside("t", "a"), inside("a", "o", source_port="data")]
    cache, inputs = wf.MemoryCache(), {"loans": str(path)}
    result = run(alone(loop("f", nodes, edges, on_round_error="continue")), inputs, cache=cache)
    assert result.status == "partial" and len(taken(worked)) == 3
    # it is not taken for the whole: it runs again, and what did work is there
    again = run(alone(loop("f", nodes, edges, on_round_error="continue")), inputs, cache=cache)
    assert again.status == "partial" and not again.nodes["f"].cached and taken(worked) == []


def test_a_lower_limit_counts_although_the_result_is_known(path):
    cache, inputs = wf.MemoryCache(), {"loans": str(path)}
    done(each(tagged()), inputs, cache=cache)
    assert "its limit is 2" in failed(run(each(tagged(), max_rounds=2), inputs, cache=cache), "f")


@pytest.mark.parametrize("engine", ENGINES)
def test_another_session_takes_it_from_the_disk(tmp_path, path, worked, engine):
    workflow = each(tagged()).document
    workflow["execution"] = {"cache_policy": "disk"}
    workflow, folder = wf.parse_workflow(workflow), tmp_path / "cache"
    first = done(workflow, {"loans": str(path)}, engine=engine, keep="results",
                 cache=wf.MemoryCache(disk=wf.DiskCache(folder)))
    taken(worked)
    second = done(workflow, {"loans": str(path)}, engine=engine, keep="results",
                  cache=wf.MemoryCache(disk=wf.DiskCache(folder)))
    assert taken(worked) == [] and second.nodes["out"].cached is False
    assert cells(second.data("out"), *LOANS, "tag") == cells(first.data("out"), *LOANS, "tag")


@pytest.mark.parametrize("engine", ENGINES)
def test_when_the_memory_has_no_room_the_result_is_the_same(path, engine):
    cache, inputs = wf.MemoryCache(max_bytes=0), {"loans": str(path)}
    nodes = [entry(), tagged(), value("v"), gives(), gathers("c", "list", "float", of("v"))]
    body = nodes, [inside("i", "t"), inside("i", "v"), inside("t", "o")]
    keep = bound(operation("k", "filter_rows", where="balance in tops"), tops={"node": "f", "port": "out:c"})
    workflow = flow([source("s", "loans"), loop("f", *body), keep, output("out"), output("top")],
                    [edge("s", "f"), edge("f", "out", source_port="out:o"), edge("s", "k"), edge("k", "top")])
    for _ in range(3):
        result = done(workflow, inputs, cache=cache, engine=engine, keep="results")
        assert result.nodes["out"].rows == 5 and cells(result.data("top"), "loan_id") == [(3,), (4,), (5,)]


@pytest.mark.parametrize("engine", ENGINES)
def test_the_result_is_the_same_however_it_runs(engine):
    data = loans(engine, segment=["a", "b", "c", "d", "e"])
    outcomes = []
    for parallel in (1, 2, 8):
        result = done(each(tagged()), {"loans": data}, limits={"parallel": parallel}, cache=wf.MemoryCache())
        outcomes.append((cells(result.data("out"), *LOANS, "tag"), result.nodes["f"].rounds,
                         cells(result.data("f", port="summary"), "round", "value", "rows_o")))
    assert outcomes[0] == outcomes[1] == outcomes[2]


def test_giving_up_stops_the_rounds():
    seen = []
    result = run(each(tagged()), {"loans": loans()}, on_round=lambda *told: seen.append(told),
                 cancel=lambda: bool(seen), limits={"parallel": 1})
    assert result.status == "cancelled" and ran(result) == {"success": {"s"}, "cancelled": {"f", "out"}}
    assert seen == [("f", 1, 3)]


# -- a preview, and one round ---------------------------------------------------------------------------------------

@pytest.mark.parametrize("engine", ENGINES)
def test_a_preview_runs_a_single_round(engine, worked):
    result = done(each(tagged(), max_rounds=1), {"loans": loans(engine)}, mode="preview")
    assert cells(result.data("out"), "loan_id") == [(1,), (3,)] and worked == [("t", 2)]
    assert result.nodes["f"].rounds["total"] == 3 and [item["value"] for item in result.nodes["f"].rounds["ran"]] == [
        "Retail"]
    assert result.nodes["f"].sample and result.nodes["f"].approximate and result.nodes["out"].sample
    chosen = done(each(tagged()), {"loans": loans(engine)}, mode="preview", loop_rounds={"f": "Corp"})
    assert cells(chosen.data("out"), "tag") == [("Corp!",)] and not chosen.warnings
    other = done(each(tagged()), {"loans": loans(engine)}, mode="preview", sample_rows=3, loop_rounds={"f": "Corp"})
    assert cells(other.data("out"), "loan_id") == [(1,), (3,)]
    assert [(item["code"], item["message"]) for item in other.warnings] == [("round_not_found", (
        "There is no round 'Corp' in the first rows, which are what a preview reads: this is 'Retail'"))]


def test_the_round_of_a_preview_is_checked():
    for options, message in [({"loop_rounds": {"f": "a"}}, "is for a preview"),
                             ({"mode": "preview", "loop_rounds": {"s": "a"}}, "'s' is not a loop")]:
        with pytest.raises(wf.WorkflowError, match=message) as error:
            run(each(tagged()), {"loans": loans()}, **options)
        assert error.value.code == "invalid_request"


def test_previews_of_different_rounds_are_not_mixed_up(path):
    cache = wf.MemoryCache()
    for name in ("Retail", "SME", "Retail", "Corp"):
        result = done(each(tagged()), {"loans": str(path)}, mode="preview", loop_rounds={"f": name}, cache=cache)
        assert {tag for tag, in cells(result.data("out"), "tag")} == {f"{name}!"}
    assert done(each(tagged()), {"loans": str(path)}, cache=cache).nodes["out"].rows == 5


@pytest.mark.parametrize("engine", ENGINES)
@pytest.mark.parametrize("mode", ["full", "preview"])
def test_one_round_shows_what_is_inside(engine, mode):
    said = []
    workflow = each(tagged(), derived("d", double="balance * 2"))
    result = wf.run_round(workflow, "f", inputs={"loans": loans(engine)}, loop_rounds={"f": "SME"}, mode=mode,
                          progress=lambda *told: said.append(told))
    assert result.status == "success" and result.mode == mode and not result.outputs
    assert result.loop == {"node": "f", "number": 2, "value": "SME", "total": 3, "values": ["Retail", "SME", "Corp"]}
    assert list(result.nodes) == ["i", "t", "d", "o"] and result.nodes["t"].values == {"who": "SME"}
    assert cells(result.data("i"), "loan_id") == [(2,), (5,)] and cells(result.data("d"), "double") == [
        (400.0,), (1000.0,)]
    assert said == [(name, status) for name in ("i", "t", "d", "o") for status in ("running", "success")]
    until = wf.run_round(workflow, "f", inputs={"loans": loans(engine)}, targets=["t"])
    assert list(until.nodes) == ["i", "t"] and until.loop["value"] == "Retail" and until.targets == ("t",)
    json.dumps(until.to_dict())


def test_one_round_that_fails_says_where_and_goes_on_with_the_rest():
    nodes = [entry(), operation("bad", "filter_rows", where="nope > 1"), tagged(), gives("o"), gives("p")]
    workflow = alone(loop("f", nodes, [inside("i", "bad"), inside("bad", "o"), inside("i", "t"), inside("t", "p")]))
    result = wf.run_round(workflow, "f", inputs={"loans": loans()})
    assert result.status == "partial" and "nope" in failed(result, "bad")
    assert ran(result) == {"failed": {"bad"}, "blocked": {"o"}, "success": {"i", "t", "p"}}


def test_one_round_of_a_loop_that_is_being_built():
    nodes = [entry(), tagged(), operation("lost", "filter_rows"), gives("o", ""), gives("p", "o")]
    unfinished = alone(loop("f", nodes, [inside("i", "t")]))
    looked = wf.run_round(unfinished, "f", inputs={"loans": loans()}, targets=["t"])
    assert looked.status == "success" and list(looked.nodes) == ["i", "t"]
    with pytest.raises(wf.WorkflowError):
        wf.run_round(unfinished, "f", inputs={"loans": loans()})  # all of it
    nothing_out = alone(loop("f", [entry(), tagged()], [inside("i", "t")]))
    for targets in ([], ["t"]):
        assert list(wf.run_round(nothing_out, "f", inputs={"loans": loans()}, targets=targets).nodes) == ["i", "t"]
    wrong = alone(loop("f", [entry(), operation("n", "filter_rows")], [inside("i", "n")]))
    with pytest.raises(wf.WorkflowError) as error:
        wf.run_round(wrong, "f", inputs={"loans": loans()}, targets=["n"])
    assert (error.value.node_id, error.value.inside) == ("f", "n")


def test_one_round_uses_what_the_loop_had_computed(path, worked):
    cache, inputs = wf.MemoryCache(), {"loans": str(path)}
    done(each(tagged()), inputs, cache=cache)
    taken(worked)
    result = wf.run_round(each(tagged()), "f", inputs=inputs, cache=cache, loop_rounds={"f": "Corp"})
    assert result.nodes["t"].cached and taken(worked) == [] and cells(result.data("t"), "tag") == [("Corp!",)]


@pytest.mark.parametrize("change, code, message", [
    ({"node_id": "s"}, "invalid_request", "is not a loop"), ({"node_id": "x"}, "unknown_node", "no node 'x'"),
    ({"loop_rounds": {"f": "Nope"}}, "unknown_round", "There is no round 'Nope'"),
    ({"inputs": {"loans": loans().head(0)}}, "no_rounds", "the table it gets is empty"),
    ({"targets": ["nope"]}, "unknown_node", "nope"),
    ({"inputs": {"loans": loans().drop(columns="segment")}}, "inputs_failed", "The loop 'f' could not start"),
])
def test_a_round_that_cannot_be_looked_at(change, code, message):
    asked = {"node_id": "f", "inputs": {"loans": loans()}, **change}
    with pytest.raises(wf.WorkflowError) as error:
        wf.run_round(each(tagged()), asked.pop("node_id"), **asked)
    assert error.value.code == code and message.lower() in error.value.message.lower()


def test_what_a_round_needs_has_to_work():
    workflow = flow([source("s", "loans"), operation("bad", "filter_rows", where="nope > 1"),
                     loop("f", *row(entry(), gives()))], [edge("s", "bad"), edge("bad", "f")])
    with pytest.raises(wf.WorkflowError, match="Node 'bad' failed, and the loop needs it") as error:
        wf.run_round(workflow, "f", inputs={"loans": loans()})
    assert (error.value.code, error.value.node_id) == ("inputs_failed", "bad")


def test_what_is_inside_as_a_workflow():
    workflow = alone(loop("f", *row(entry(), tagged(), gives())), parameters=[declared("fee", default=1)])
    document = workflow.document
    document["presentation"] = {"inside": {"f": {"positions": {"t": {"x": 10, "y": 20}}}}}
    body = wf.loop_body(wf.parse_workflow(document), "f")
    assert [node["id"] for node in body.nodes] == ["i", "t", "o"]
    assert [(item["id"], item["type"]) for item in body.parameters] == [("fee", "float"), ("segment", "string")]
    assert body.document["presentation"]["positions"] == {"t": {"x": 10, "y": 20}}
    with pytest.raises(wf.WorkflowError, match="is not a loop"):
        wf.loop_body(workflow, "s")


# -- what it carries ------------------------------------------------------------------------------------------------

@pytest.mark.parametrize("engine", ENGINES)
def test_pipelines_and_functions_of_the_user_go_inside(engine):
    steps = pipeline(("filter_rows", {"where": "balance > least"}))
    body = row(entry(), {**subpipeline("p", steps), "bindings": {"least": {"value": 100}}}, custom("c", factor=3),
               macro("m"), gives())
    data = loans(engine)
    with own.trusted():
        result = done(alone(loop("f", *body)), {"loans": data}, limits={"parallel": 4})
    assert cells(result.data("out"), "balance") == [(900.0,), (600.0,), (1500.0,), (1200.0,)]
    refused = run(alone(loop("f", *body)), {"loans": data})
    assert "Its round 1 of 3 ('Retail') failed in 'c'" in failed(refused, "f")


def test_the_component_of_a_node_inside():
    document = pipeline(("filter_rows", {"where": "balance > 100"}))
    workflow = alone(loop("f", *row(entry(), subpipeline("p", document), gives())))
    changed = workflow.document
    inner = changed["definition"]["nodes"][1]["config"]["body"]["nodes"][1]
    inner["component"] = {"id": "pl_1", "mode": "live", "name": "Large"}
    workflow = wf.parse_workflow(changed)
    latest = {"pl_1": {"pipeline": pipeline(("filter_rows", {"where": "balance > 300"}))}}
    result = done(workflow, {"loans": loans()}, components=latest)
    assert cells(result.data("out"), "loan_id") == [(5,), (4,)]
    looked = wf.run_round(workflow, "f", inputs={"loans": loans()}, components=latest)
    assert looked.nodes["p"].component["id"] == "pl_1" and looked.nodes["p"].rows == 0
    assert wf.resolve_components(workflow, latest).nodes[1]["config"]["body"]["nodes"][1]["component"]["digest"]


def test_the_warnings_of_the_rounds_are_said_together():
    rule = {"type": "range", "column": "balance", "max": 250, "limits": {"warning": 0}}
    nodes = [entry(), {"id": "a", "kind": "assert", "config": {"checks": [rule]}}, gives()]
    result = done(alone(loop("f", nodes, [inside("i", "a"), inside("a", "o", source_port="data")])),
                  {"loans": loans()})
    warning, = result.warnings
    assert warning["node_id"] == "f" and warning["code"] == "check_warning"
    assert warning["message"].startswith("'a', in 3 of its 3 rounds ('Retail', 'SME', 'Corp'): ")
    assert (warning["node_id"], warning["node"], warning["rounds"]) == (
        "f", "a", {"count": 3, "values": ["Retail", "SME", "Corp"]})


def test_a_round_that_an_assert_stops_says_which_rules_were_not_met():
    rules = [{"type": "table", "name": "two", "expr": "n_rows > 1"},
             {"type": "range", "column": "balance", "max": 1, "limits": {"warning": 0}}]
    check = {"id": "a", "kind": "assert", "config": {"checks": rules},
             "bindings": {"n_rows": {"measure": "size", "type": "integer"}}}
    each = loop("f", [entry(), check, gives()], [inside("i", "a"), inside("a", "o", source_port="data")],
                on_round_error="continue")
    result = wf.run_workflow(alone(each), inputs={"loans": loans()}, mode="full")
    good, _, bad = result.nodes["f"].rounds["ran"]
    assert result.status == "partial" and (good["checks"], bad["value"], bad["node"]) == (None, "Corp", "a")
    assert [item["name"] for item in bad["checks"]] == ["two"]


# -- what identifies it, and freezing it ----------------------------------------------------------------------------

def edited(workflow, change):
    document = workflow.document
    change(document["definition"]["nodes"][1], document)
    return wf.parse_workflow(document)


def test_only_what_a_loop_does_changes_what_identifies_it():
    workflow = each(tagged())
    same = [lambda node, doc: node["config"]["body"]["nodes"].reverse(),
            lambda node, doc: doc.update(presentation={"inside": {"f": {"positions": {"t": {"x": 1, "y": 2}}}}}),
            lambda node, doc: node["config"]["body"]["nodes"][1].update(on_error={"retries": 2}),
            lambda node, doc: node["config"]["body"]["edges"][0].update(id="other")]
    others = [lambda node, doc: node["config"].update(variable="x"),
              lambda node, doc: node["config"]["body"]["nodes"][1]["config"]["kwargs"].update(
                  expressions={"tag": "concat(who, '?')"}),
              lambda node, doc: node["config"].update(over={**GROUPS, "column": "loan_id", "type": "integer"})]
    for change in same:
        found = edited(workflow, change)
        assert wf.semantic_digest(found) == wf.semantic_digest(workflow)
        assert wf.node_digests(found) == wf.node_digests(workflow)
    for change in others:
        found = edited(workflow, change)
        assert wf.semantic_digest(found) != wf.semantic_digest(workflow)
        assert {node_id for node_id, own_digest in wf.node_digests(found).items()
                if own_digest != wf.node_digests(workflow)[node_id]} == {"f", "out"}


@pytest.mark.parametrize("engine", ENGINES)
def test_a_loop_with_one_table_can_be_frozen(tmp_path, path, engine):
    inputs, workflow = {"loans": str(path)}, each(tagged())
    fixed = frozen(workflow, "f", inputs, tmp_path, engine=engine)
    live = done(workflow, inputs, engine=engine)
    path.write_text(CSV.replace("SME", "Other"), encoding="utf-8")
    result = done(fixed, inputs, base_dir=tmp_path, engine=engine)
    assert set(result.nodes) == {"f", "out"} and result.nodes["f"].rounds is None
    assert cells(result.data("out"), "tag") == cells(live.data("out"), "tag")
    assert outdated(fixed, inputs, tmp_path) == {"f": True}
    path.write_text(CSV, encoding="utf-8")
    assert outdated(fixed, inputs, tmp_path) == {"f": False}
    for change, old in [
        (lambda node, doc: node["config"]["body"]["nodes"][1].update(on_error={"retries": 2}), False),
        (lambda node, doc: node["config"].update(max_rounds=500, on_round_error="continue"), False),
        (lambda node, doc: node["config"]["body"]["nodes"][2]["config"].update(name="renamed"), False),
        (lambda node, doc: node["config"]["body"]["nodes"][2]["config"].update(round_column="of"), True),
        (lambda node, doc: node["config"].update(over=values_of("string", "a")), True),
        (lambda node, doc: node["config"]["body"]["nodes"][1]["bindings"].update(who={"value": "x"}), True),
    ]:
        assert outdated(edited(fixed, change), inputs, tmp_path) == {"f": old}


def test_a_loop_that_cannot_be_frozen(tmp_path, path):
    inputs = {"loans": str(path)}

    def refused(workflow):
        result = run(workflow, inputs)
        with pytest.raises(wf.WorkflowError) as error:
            wf.take_snapshot(result, "f", tmp_path / "snapshots")
        return error.value.code, error.value.message

    nodes, edges = row(entry(), tagged(), gives())
    many = alone(loop("f", [*nodes, gives("p")], [*edges, inside("i", "p")]))
    assert refused(many)[0] == "invalid_request" and "single table" in refused(many)[1]
    used = flow([source("s", "loans"), loop("f", nodes, edges), output("out")],
                [edge("s", "f"), edge("f", "out", source_port="summary")])
    assert refused(used)[0] == "invalid_request" and "uses its summary" in refused(used)[1]
    check = {"id": "a", "kind": "assert", "config": {"checks": [{"type": "range", "column": "balance", "max": 400}]}}
    partial = alone(loop("f", [entry(), check, gives()], [
        inside("i", "a"), inside("a", "o", source_port="data")], on_round_error="continue"))
    assert refused(partial) == ("fallback_used", "Some rounds of 'f' failed: what it gave is only a part of what the "
                                                 "workflow says")


def test_what_comes_out_of_a_loop_is_outdated_by_its_own_output(tmp_path, path):
    """A node after one of the outputs does not depend on what the other gives."""
    nodes = [entry(), tagged(), derived("u", x="1"), gives("o"), gives("p")]
    edges = [inside("i", "t"), inside("i", "u"), inside("t", "o"), inside("u", "p")]
    workflow = flow([source("s", "loans"), loop("f", nodes, edges), operation("n"), output("out")],
                    [edge("s", "f"), edge("f", "n", source_port="out:o"), edge("n", "out")])
    inputs = {"loans": str(path)}
    fixed = frozen(workflow, "n", inputs, tmp_path)

    def expressions(index, **given):
        return lambda node, doc: node["config"]["body"]["nodes"][index]["config"]["kwargs"].update(expressions=given)

    assert outdated(edited(fixed, expressions(2, x="2")), inputs, tmp_path) == {"n": False}
    assert outdated(edited(fixed, expressions(1, tag="who")), inputs, tmp_path) == {"n": True}


# -- the file and the command line ----------------------------------------------------------------------------------

def test_the_schema_describes_the_body():
    jsonschema = pytest.importorskip("jsonschema")
    workflow = each(tagged()).document
    workflow["presentation"] = {"inside": {"f": {"positions": {"t": {"x": 1, "y": 2}}}}}
    jsonschema.validate(workflow, wf.workflow_schema())
    assert wf.parse_workflow(workflow).document == workflow
    for change in (lambda doc: doc["definition"]["nodes"][1]["config"]["body"]["nodes"][0].pop("kind"),
                   lambda doc: doc["definition"]["nodes"][1]["config"]["body"].pop("edges"),
                   lambda doc: doc["presentation"]["inside"]["f"]["positions"]["t"].pop("x")):
        wrong = json.loads(json.dumps(workflow))
        change(wrong)
        with pytest.raises(jsonschema.ValidationError):
            jsonschema.validate(wrong, wf.workflow_schema())
        with pytest.raises(wf.WorkflowError):
            wf.parse_workflow(wrong)


def in_terminal(tmp_path, path, workflow, *args):
    wf.save_workflow(workflow, tmp_path / "flow.json")
    found = CliRunner().invoke(app, ["workflow", "run", str(tmp_path / "flow.json"), "--input", f"loans={path}",
                                     *map(str, args)])
    return found.exit_code, found.output


def test_the_command_line_says_how_the_rounds_went(tmp_path, path):
    check = {"id": "a", "kind": "assert", "config": {"checks": [{"type": "range", "column": "balance", "max": 400}]}}
    nodes = [entry(), shows("p", "[b]{segment}[/b] has {n}", rows=1, segment=SEGMENT,
                            n={"measure": "size", "type": "integer"}), check, value("v"), gives(),
             gathers("top", "dict", "float", of("v"))]
    edges = [inside("i", "p"), inside("i", "a"), inside("a", "o", source_port="data"),
             inside("a", "v", source_port="data")]
    code, said = in_terminal(tmp_path, path, alone(loop("f", nodes, edges, on_round_error="continue")),
                             "--output", f"out={tmp_path / 'out.csv'}", "--allow-partial", "--report",
                             tmp_path / "report.json")
    assert code == 1, said
    assert "Node 'f': 3 of 3 rounds, 1 failed" in said and "round 2 ('SME'): it failed in 'a'" in said
    assert "Node 'f', round 1 ('Retail'), 'p': [b]Retail[/b] has 2" in said
    assert "Node 'f', round 1 ('Retail'), 'p': 1 of 2 rows" in said
    assert "'top' is {Retail: 300.0, Corp: 400.0}" in said
    assert pd.read_csv(tmp_path / "out.csv")["loan_id"].tolist() == [1, 3, 4]
    report = json.loads((tmp_path / "report.json").read_text(encoding="utf-8"))
    assert [item["status"] for item in report["nodes"][1]["rounds"]["ran"]] == ["success", "failed", "success"]


def test_the_command_line_says_what_a_loop_did_not_give(tmp_path, path):
    nodes = [entry(), if_("d", "top > 9000", top=measured("max", "balance")), gives("o"), gives("rich")]
    workflow = flow([source("s", "loans"), loop("f", nodes, [inside("i", "d"), branch("d", "false", "o"),
                                                             branch("d", "true", "rich")]),
                     output("out"), output("other"), shows("p", "Total {n}", n=param("n"))],
                    [edge("s", "f"), edge("f", "out", source_port="out:o"),
                     edge("f", "other", source_port="out:rich")], [declared("n", "integer", default=7)])
    code, said = in_terminal(tmp_path, path, workflow, "--output", f"other={tmp_path / 'other.csv'}")
    assert code == 0, said
    assert "Node 'f': no round gave anything to other" in said and "Node 'p': Total 7" in said
    assert "Not written: 'other' has nothing: no round of 'f' gave it anything" in said
    assert not (tmp_path / "other.csv").exists()
