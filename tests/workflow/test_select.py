"""Where the branches of a decision come together again: ``select``, and a ``concat`` that allows for those left out."""

import pandas as pd
import polars as pl
import pytest

from databroom import workflow as wf
from tests.workflow.bound import declared, param
from tests.workflow.branching import branch, by_value, failed, if_, measured, ran, run, select
from tests.workflow.graphs import codes, concat, edge, flow, operation, output, source
from tests.workflow.runs import statuses

CASES = {"a": ["a"], "b": ["b"], "c": ["c"]}


def data(engine="pandas"):
    table = {"k": [1, 2, 3], "x": [1.5, 2.5, 3.5]}
    return pd.DataFrame(table) if engine == "pandas" else pl.DataFrame(table)


def joined(node, *, steps=None, kinds=("a", "b", "c")):
    """A switch with the branches "a", "b" and "c", which ``node`` ("j") puts together."""
    made = {"a": operation("a", "derive", expressions={"from_a": "k + 1"}), "b": operation("b", "drop_duplicates"),
            "c": operation("c", "filter_rows", where="k > 1"), **(steps or {})}
    return flow([source("s"), by_value("d", param("p"), **{kind: CASES[kind] for kind in kinds}),
                 *[made[kind] for kind in kinds], node, output("out"), output("rest")],
                [edge("s", "d"), *[branch("d", f"case:{kind}", kind) for kind in kinds], branch("d", "other", "rest"),
                 *[edge(kind, "j", "inputs", order=order) for order, kind in enumerate(kinds)], edge("j", "out")],
                [declared("p", "string", default="a")])


@pytest.mark.parametrize("chosen, rows", [("a", 3), ("b", 3), ("c", 2)])
def test_select_gives_the_table_of_the_branch_that_ran(chosen, rows):
    result = run(joined(select("j")), {"s": data()}, parameters={"p": chosen})
    others = [kind for kind in "abc" if kind != chosen]
    assert ran(result) == {"success": {"s", "d", chosen, "j", "out"}, "skipped": {*others, "rest"}}
    assert result.nodes["j"].branches == {"used": [chosen], "missing": others}
    assert len(result.data("out")) == rows and result.data("j").equals(result.data(chosen))


def test_none_of_the_branches_ran():
    result = run(joined(select("j")), {"s": data()}, parameters={"p": "z"})
    assert "optional" in failed(result, "j")
    result = run(joined(select("j", optional=True)), {"s": data()}, parameters={"p": "z"})
    assert result.status == "success" and result.outputs == {"rest": "rest"}
    assert result.nodes["j"].status == "skipped" and result.nodes["j"].omitted_by == {"node": "d", "port": "other"}


def test_several_branches_at_once():
    workflow = flow([source("s"), operation("a"), operation("b"), select("j")],
                    [edge("s", "a"), edge("s", "b"), edge("a", "j", "inputs", order=0),
                     edge("b", "j", "inputs", order=1)])
    message = failed(run(workflow, {"s": data()}), "j")
    assert "'a', 'b'" in message and "allow_skipped" in message


def nested(**config):
    """The decision of the branches is itself in a branch of another."""
    return flow([source("s"), if_("first", "n_rows > 10"), if_("d"), operation("a"), operation("b"),
                 select("j", **config), output("out")],
                [edge("s", "first"), branch("first", "true", "d"), branch("d", "true", "a"), branch("d", "false", "b"),
                 edge("a", "j", "inputs", order=0), edge("b", "j", "inputs", order=1), edge("j", "out")])


def test_when_its_decision_is_left_out_select_is_too():
    result = run(nested(), {"s": data()})
    assert result.status == "success"
    assert ran(result) == {"success": {"s", "first"}, "skipped": {"d", "a", "b", "j", "out"}}
    assert result.nodes["j"].omitted_by == {"node": "first", "port": "false"}


def test_a_preview_of_a_select_left_out_runs_its_decision():
    result = run(nested(), {"s": data()}, mode="preview", scope="until", targets=["j"])
    assert ran(result) == {"success": {"s", "first", "d", "a", "j"}, "skipped": {"b"}}
    assert result.nodes["j"].omitted_by == {"node": "first", "port": "false"}
    assert result.nodes["b"].omitted_by == {"node": "d", "port": "true"}


def test_a_branch_that_fails_is_not_one_left_out():
    broken = {"a": operation("a", "filter_rows", where="nope > 1")}
    result = run(joined(select("j", optional=True), steps=broken), {"s": data()}, error_policy="fail_branch")
    assert result.nodes["a"].status == "failed" and result.nodes["j"].status == "blocked"
    concat_ = {**concat("j"), "config": {**concat("j")["config"], "allow_skipped": True}}
    result = run(joined(concat_, steps=broken), {"s": data()}, error_policy="fail_branch")
    assert result.nodes["j"].status == "blocked"


def test_what_follows_a_select_does_not_wait_for_its_decision():
    workflow = flow([source("s"), source("s2"), if_("d"), operation("a"), operation("b"), select("j"),
                     concat("both", align="union"), output("out")],
                    [edge("s", "d"), branch("d", "true", "a"), branch("d", "false", "b"),
                     edge("a", "j", "inputs", order=0), edge("b", "j", "inputs", order=1),
                     edge("j", "both", "inputs", order=0), edge("s2", "both", "inputs", order=1), edge("both", "out")])
    order = wf.plan_nodes(workflow)
    assert order.index("s2") < order.index("both") and set(order[:2]) == {"s", "d"}
    assert run(workflow, {"s": data(), "s2": data()}).status == "success"


# -- the columns it always has ----------------------------------------------------------------------------------------

@pytest.mark.parametrize("engine", ["pandas", "polars"])
@pytest.mark.parametrize("kind", ["numeric", "integer", "float", "text", "boolean", "datetime", "category"])
def test_the_expected_columns_are_always_there(engine, kind):
    expected = [{"name": "k", "type": "integer"}, {"name": "new", "type": kind}]
    result = run(joined(select("j", expected_columns=expected)), {"s": data(engine)}, parameters={"p": "b"})
    table = result.data("out")
    assert list(table.columns) == ["k", "new", "x"] and result.nodes["j"].engine == engine
    values = table["new"].is_null() if engine == "polars" else table["new"].isna()
    assert values.all() and len(table) == 3
    from databroom.core.ops._common import column_category

    assert column_category(table, "new") == {"numeric": "float"}.get(kind, kind)


@pytest.mark.parametrize("engine", ["pandas", "polars"])
def test_every_branch_gives_the_same_columns(engine):
    expected = [{"name": "k", "type": "integer"}, {"name": "x", "type": "float"}, {"name": "from_a", "type": "integer"}]
    given = [list(run(joined(select("j", expected_columns=expected)), {"s": data(engine)},
                      parameters={"p": chosen}).data("out").columns) for chosen in "abc"]
    assert given == [["k", "x", "from_a"]] * 3


def test_an_expected_column_of_another_type_fails():
    expected = [{"name": "k", "type": "text"}, {"name": "x", "type": "numeric"}]
    message = failed(run(joined(select("j", expected_columns=expected)), {"s": data()}), "j")
    assert "'k' is integer and not text" in message and "'x'" not in message
    table = data().assign(k=[None] * 3)  # all of it is missing: of any type
    assert run(joined(select("j", expected_columns=expected), kinds=("b", "c")), {"s": table},
               parameters={"p": "b"}).status == "success"


@pytest.mark.parametrize("node", [
    select("j", optional="yes"), select("j", expected_columns=[]), select("j", expected_columns=[{"name": "a"}]),
    select("j", expected_columns=[{"name": "a", "type": "int"}]), select("j", expected_columns="a"),
    select("j", expected_columns=[{"name": "a", "type": "text"}] * 2), select("j", engine="polars"),
    {**select("j"), "on_error": {"fallback": "connection"}},
    {**concat("j"), "config": {**concat("j")["config"], "allow_skipped": "yes"}},
    {**concat("j"), "config": {**concat("j")["config"], "expected_columns": [{"name": "a", "type": "text"}]}},
])
def test_a_wrong_configuration(node):
    assert ("invalid_config", "j") in codes(joined(node))


def test_only_a_concat_goes_on_without_a_branch():
    node = operation("j", "join", "combine", on=["k"])
    node["config"]["allow_skipped"] = True
    workflow = flow([source("s1"), source("s2"), node], [edge("s1", "j", "left"), edge("s2", "j", "right")])
    assert codes(workflow) == [("invalid_config", "j")]


# -- concat -----------------------------------------------------------------------------------------------------------

def optional_parts(config=None, conditions=(True, True, True), **kwargs):
    """Three tables, each behind a decision of its own, that a concat ("j") puts together."""
    node = concat("j", **kwargs)
    node["config"].update({"allow_skipped": True, **(config or {})})
    names = ["a", "b", "c"]
    return flow([source("s"), *[if_(f"d{name}", "n_rows > 0" if met else "n_rows > 10")
                                for name, met in zip(names, conditions)],
                 *[operation(name, "derive", expressions={f"of_{name}": "k * 1"}) for name in names], node,
                 output("out")],
                [*[edge("s", f"d{name}") for name in names], *[branch(f"d{name}", "true", name) for name in names],
                 *[edge(name, "j", "inputs", order=order) for order, name in enumerate(names)], edge("j", "out")])


@pytest.mark.parametrize("engine", ["pandas", "polars"])
@pytest.mark.parametrize("conditions", [(True, True, True), (True, False, True), (False, True, True),
                                        (False, False, True), (True, False, False)])
def test_a_concat_joins_the_branches_that_ran(engine, conditions):
    result = run(optional_parts(conditions=conditions, align="union", source_column="origin"), {"s": data(engine)})
    names = [name for name, met in zip("abc", conditions) if met]
    assert result.nodes["j"].branches == {"used": names, "missing": [name for name in "abc" if name not in names]}
    table = result.data("out")
    assert len(table) == 3 * len(names)
    assert set(table.columns) == {"k", "x", "origin", *[f"of_{name}" for name in names]}
    labels = dict(zip("abc", ["main", "_input1", "_input2"]))  # those they have when none is missing
    assert table["origin"].to_list() == [labels[name] for name in names for _ in range(3)]


def test_a_concat_that_does_not_allow_for_it_is_left_out():
    workflow = optional_parts(conditions=(True, False, True), align="union").document
    for node in workflow["definition"]["nodes"]:
        node["config"].pop("allow_skipped", None)
    result = run(wf.parse_workflow(workflow), {"s": data()})
    assert result.nodes["j"].status == "skipped" and result.nodes["a"].status == "skipped"  # nobody needs it


def test_a_concat_without_any_branch_is_left_out():
    result = run(optional_parts(conditions=(False, False, False)), {"s": data()})
    assert result.status == "success" and result.nodes["j"].status == "skipped"


@pytest.mark.parametrize("engine", ["pandas", "polars"])
def test_a_concat_with_expected_columns(engine):
    expected = [{"name": "k", "type": "integer"}, *[{"name": f"of_{name}", "type": "integer"} for name in "abc"]]
    result = run(optional_parts({"expected_columns": expected}, (False, True, False), align="union"),
                 {"s": data(engine)})
    assert list(result.data("out").columns) == ["k", "of_a", "of_b", "of_c", "x"]


def test_a_concat_is_still_strict_with_the_columns_of_those_that_ran():
    assert "different columns" in failed(run(optional_parts(conditions=(True, True, False)), {"s": data()}), "j")
    assert run(optional_parts(conditions=(True, False, False)), {"s": data()}).status == "success"
    message = failed(run(optional_parts(conditions=(True, False, False), source_column="k"), {"s": data()}), "j")
    assert "already exists" in message


# -- cache, snapshots and the rest ------------------------------------------------------------------------------------

def file_of(tmp_path):
    data().to_csv(tmp_path / "s.csv", index=False)
    return {"s": str(tmp_path / "s.csv")}


@pytest.mark.parametrize("node", [select("j"), select("j", expected_columns=[{"name": "z", "type": "text"}])])
def test_a_select_is_known_from_other_runs(tmp_path, node):
    cache, inputs = wf.MemoryCache(), file_of(tmp_path)
    first = run(joined(node), inputs, cache=cache, keep="results")
    again = run(joined(node), inputs, cache=cache, keep="results")
    assert statuses(first) == statuses(again) and again.nodes["a"].cached and again.nodes["d"].cached
    assert again.data("out").equals(first.data("out"))
    other = run(joined(node), inputs, cache=cache, parameters={"p": "c"})
    assert not other.nodes["c"].cached and len(other.data("out")) == 2


def test_the_branches_that_a_concat_got_are_part_of_what_it_is(tmp_path):
    cache, inputs = wf.MemoryCache(), file_of(tmp_path)
    same = {name: operation(name) for name in "abc"}

    def parts(conditions):
        document = optional_parts(conditions=conditions, source_column="origin").document
        document["definition"]["nodes"] = [same.get(node["id"], node) for node in document["definition"]["nodes"]]
        return wf.parse_workflow(document)

    one = run(parts((True, False, True)), inputs, cache=cache).data("out")
    other = run(parts((True, True, False)), inputs, cache=cache).data("out")
    assert set(one["origin"]) == {"main", "_input2"} and set(other["origin"]) == {"main", "_input1"}


def test_a_frozen_select_depends_on_no_branch(tmp_path):
    workflow, inputs = joined(select("j")), file_of(tmp_path)
    snapshot = wf.take_snapshot(run(workflow, inputs), "j", tmp_path / "kept")
    frozen = wf.set_snapshot(workflow, "j", snapshot)
    assert wf.snapshot_states(frozen, inputs=inputs)["j"].outdated is False
    result = run(frozen, inputs, parameters={"p": "c"}, scope="until", targets=["out"])
    assert ran(result) == {"success": {"j", "out"}} and "from_a" in result.data("out")
    document = frozen.document
    document["definition"]["parameters"][0]["default"] = "b"
    assert wf.snapshot_states(wf.parse_workflow(document), inputs=inputs)["j"].outdated is True


def test_neither_goes_into_a_subpipeline():
    workflow = optional_parts()
    with pytest.raises(wf.WorkflowError) as raised:
        wf.collapse_to_subpipeline(workflow, ["a", "j"])
    assert raised.value.code == "not_linear"
    with pytest.raises(wf.WorkflowError) as raised:
        wf.collapse_to_subpipeline(joined(select("j")), ["a", "j"])
    assert raised.value.code == "not_linear"


def test_a_skipped_output_is_not_published(tmp_path):
    result = run(joined(select("j")), {"s": data()})
    (tmp_path / "rest.csv").write_text("as it was", encoding="utf-8")
    targets = {"out": tmp_path / "out.csv", "rest": tmp_path / "rest.csv"}
    assert wf.publish_outputs(result, targets) == {"out": str(tmp_path / "out.csv")}
    assert (tmp_path / "rest.csv").read_text(encoding="utf-8") == "as it was"
    assert wf.publish_outputs(result, {"rest": tmp_path / "rest.csv"}) == {}
    with pytest.raises(wf.WorkflowError) as raised:
        wf.publish_outputs(result, {"nope": tmp_path / "nope.csv"})
    assert raised.value.code == "unknown_output"
    with pytest.raises(wf.WorkflowError) as raised:
        wf.publish_table(result, "rest", tmp_path)
    assert raised.value.code == "no_data"


def test_the_engines_of_the_branches_may_be_different():
    steps = {"a": operation("a"), "b": operation("b")}
    steps["b"]["config"]["engine"] = "polars"
    workflow = joined(select("j"), steps=steps)
    assert run(workflow, {"s": data()}, parameters={"p": "b"}).nodes["out"].engine == "polars"
    assert "j" not in wf.resolve_engines(workflow) and "d" not in wf.resolve_engines(workflow)


def test_measures_are_approximate_and_the_rows_that_go_by_are_not():
    workflow = flow([source("s"), if_("d", "top > 1", top=measured("max", "x")), output("out")],
                    [edge("s", "d"), branch("d", "true", "out")])
    result = run(workflow, {"s": data()}, mode="preview", sample_rows=2)
    assert result.nodes["out"].sample and not result.nodes["out"].approximate
