"""``for_each``: which rounds there are, what each one gets and what the loop gives."""

import datetime

import pandas as pd
import pytest

from databroom import workflow as wf
from tests.workflow.bound import bound, declared, of, param, value
from tests.workflow.branching import branch, failed, if_, measured, run
from tests.workflow.graphs import edge, flow, join, operation, output, source
from tests.workflow.looping import (ENGINES, GROUPS, LOANS, SEGMENT, SUMMARY, alone, cells, derived, done, each,
                                    entry, gathers, gives, inside, loans, loop, row, shows, table, tagged, values_of)

SUM = {"group_by": ["segment"], "aggs": [{"column": "balance", "func": "sum", "alias": "total"}]}


# -- what it goes over ----------------------------------------------------------------------------------------------

@pytest.mark.parametrize("engine", ENGINES)
def test_a_round_for_each_group_in_the_order_they_appear(engine):
    result = done(each(tagged()), {"loans": loans(engine)})
    assert cells(result.data("out"), "loan_id", "tag") == [
        (1, "Retail!"), (3, "Retail!"), (2, "SME!"), (5, "SME!"), (4, "Corp!")]
    loop_run = result.nodes["f"]
    assert loop_run.engine == engine and (loop_run.rows, result.nodes["out"].rows) == (5, 5)
    assert loop_run.rounds == {"total": 3, "values": ["Retail", "SME", "Corp"], "left_out": [], "ran": [
        {"number": number, "value": name, "status": "success", "message": None, "node": None, "checks": None,
         "rows": {"out:o": rows}, "shown": [], "left_out": []}
        for number, name, rows in [(1, "Retail", 2), (2, "SME", 2), (3, "Corp", 1)]]}
    assert cells(result.data("f", port="summary"), "round", "value", "status", "rows_o") == [
        (1, "Retail", "success", 2), (2, "SME", "success", 2), (3, "Corp", "success", 1)]
    assert set(loop_run.outputs) == {"out:o", SUMMARY} and loop_run.outputs["out:o"]["name"] == "o"


@pytest.mark.parametrize("engine", ENGINES)
def test_the_missing_values_are_a_group_too(engine):
    data = loans(engine, segment=["Retail", None, "Retail", None, "SME"])
    result = done(each(bound(derived("t", alone="is_null(who)"), who=SEGMENT)),
                  {"loans": data})
    assert cells(result.data("out"), "loan_id", "alone") == [
        (1, False), (3, False), (2, True), (4, True), (5, False)]
    assert result.nodes["f"].rounds["values"] == ["Retail", None, "SME"]


@pytest.mark.parametrize("engine", ENGINES)
@pytest.mark.parametrize("kind, column, values", [
    ("integer", [2025, 2024, 2025, 2024, 2025], [2025, 2024]),
    ("float", [0.5, 1.0, 0.5, 1.0, 1.0], [0.5, 1.0]),
    ("bool", [True, False, True, True, True], [True, False]),
    ("date", [datetime.date(2026, 1, 31), datetime.date(2026, 2, 28)] * 2 + [datetime.date(2026, 1, 31)],
     ["2026-01-31", "2026-02-28"]),
])
def test_the_groups_can_be_of_any_type(engine, kind, column, values):
    data = loans(engine, segment=pd.to_datetime(pd.Series(column)) if engine == "pandas" and kind == "date" else column)
    node = bound(operation("t", "filter_rows", where="segment == who"), who=SEGMENT)
    result = done(each(node, over={**GROUPS, "type": kind}), {"loans": data})
    assert result.nodes["f"].rounds["values"] == values and result.nodes["out"].rows == 5


@pytest.mark.parametrize("engine", ENGINES)
def test_a_column_of_another_type_than_the_loop_says(engine):
    result = run(each(tagged(), over={**GROUPS, "type": "integer"}), {"loans": loans(engine)})
    assert failed(result, "f") == ("The column 'segment' has the value 'Retail', and the loop says that they are of "
                                   "the type integer")


@pytest.mark.parametrize("engine", ENGINES)
def test_a_round_for_each_value_with_the_whole_table(engine):
    node = bound(operation("t", "filter_rows", where="balance >= least"), least=param("least"))
    workflow = alone(loop("f", *row(entry(), node, gives(round_column="from")), over=values_of("float", 300, 450.5),
                          variable="least"))
    result = done(workflow, {"loans": loans(engine)})
    assert cells(result.data("out"), "from", "loan_id") == [(300.0, 3), (300.0, 4), (300.0, 5), (450.5, 5)]


@pytest.mark.parametrize("engine", ENGINES)
def test_a_round_for_each_table_by_its_name(engine):
    body = row(entry(), bound(derived("t", month="which"), which=param("which")),
               gives(align="union"))
    workflow = flow(
        [source("s1", "january"), source("s2", "february"), operation("clean"),
         loop("f", *body, over={"kind": "tables", "names": {"clean:result": "March"}}, variable="which"),
         output("out")],
        [edge("s1", "f", "inputs", order=1), edge("s2", "f", "inputs", order=0), edge("s1", "clean"),
         edge("clean", "f", "inputs", order=2), edge("f", "out", source_port="out:o")])
    result = done(workflow, {"january": table(engine, a=[1]), "february": table(engine, a=[2], b=["x"])})
    assert cells(result.data("out"), "a", "b", "month") == [(2, "x", "february"), (1, None, "january"),
                                                             (1, None, "March")]


def test_two_tables_with_the_same_name():
    workflow = flow([source("s1", "a"), source("s2", "a"),
                     loop("f", *row(entry(), gives()), over={"kind": "tables"}, variable="which"), output("out")],
                    [edge("s1", "f", "inputs", order=0), edge("s2", "f", "inputs", order=1),
                     edge("f", "out", source_port="out:o")])
    problem = wf.check_graph(workflow)[0]
    assert problem.code == "invalid_config" and "two of the tables it goes over are called 'a'" in problem.message


@pytest.mark.parametrize("engine", ENGINES)
def test_other_tables_and_parameters_are_the_same_in_every_round(engine):
    nodes = [entry(), entry("i2", "rates"), join("j", on=["segment"]),
             bound(derived("t", due="balance * rate + fee"), fee=param("fee")),
             gives()]
    body = nodes, [inside("i", "j", "left"), inside("i2", "j", "right"), inside("j", "t"), inside("t", "o")]
    workflow = flow([source("s", "loans"), source("s2", "rates"), loop("f", *body, tables=["rates"]), output("out")],
                    [edge("s", "f"), edge("s2", "f", "table:rates"), edge("f", "out", source_port="out:o")],
                    [declared("fee", default=1)])
    rates = table(engine, segment=["Retail", "SME", "Corp"], rate=[0.5, 0.25, 0.125])
    result = done(workflow, {"loans": loans(engine), "rates": rates}, parameters={"fee": 2})
    assert cells(result.data("out"), "loan_id", "due") == [(1, 52.0), (3, 152.0), (2, 52.0), (5, 127.0), (4, 52.0)]


# -- how many -------------------------------------------------------------------------------------------------------

def test_above_its_limit_nothing_starts():
    seen = []
    result = run(each(tagged(), max_rounds=2), {"loans": loans()}, on_round=lambda *told: seen.append(told))
    assert failed(result, "f") == ("It would take 3 rounds, and its limit is 2: nothing ran. Raise 'max_rounds' if "
                                   "they have to be that many")
    assert result.status == "failed" and not seen


def test_the_limit_is_a_hundred_when_none_is_said():
    data = pd.DataFrame({"segment": [f"g{number}" for number in range(101)]})
    assert "It would take 101 rounds, and its limit is 100" in failed(run(each(tagged()), {"loans": data}), "f")
    assert done(each(tagged()), {"loans": data.head(100)}).nodes["f"].rounds["total"] == 100
    assert done(each(tagged(), max_rounds=101), {"loans": data}).nodes["out"].rows == 101


def test_it_says_how_the_rounds_go():
    seen = []
    done(each(tagged()), {"loans": loans()}, on_round=lambda *told: seen.append(told), limits={"parallel": 1})
    assert seen == [("f", 1, 3), ("f", 2, 3), ("f", 3, 3)]


# -- when a round fails ---------------------------------------------------------------------------------------------

def only_small(**config):
    """A loop whose rounds fail when they have a balance above 400: "SME", the second one."""
    check = {"id": "a", "kind": "assert", "config": {"checks": [{"type": "range", "column": "balance", "max": 400}]}}
    nodes = [entry(), check, tagged(), gives()]
    return alone(loop("f", nodes, [inside("i", "a"), inside("a", "t", source_port="data"), inside("t", "o")], **config))


@pytest.mark.parametrize("engine", ENGINES)
def test_a_round_that_fails_stops_the_loop_and_it_says_which(engine):
    result = run(only_small(), {"loans": loans(engine)}, limits={"parallel": 1})
    assert failed(result, "f").startswith("Its round 2 of 3 ('SME') failed in 'a': ")
    assert result.nodes["out"].status == "blocked" and not result.outputs
    assert [(item["value"], item["status"]) for item in result.nodes["f"].rounds["ran"]] == [
        ("Retail", "success"), ("SME", "failed")]


@pytest.mark.parametrize("engine", ENGINES)
def test_it_can_go_on_with_the_others(engine, tmp_path):
    result = run(only_small(on_round_error="continue"), {"loans": loans(engine)})
    assert result.status == "partial" and result.nodes["f"].status == "success"
    assert cells(result.data("out"), "loan_id") == [(1,), (3,), (4,)]
    assert [item["value"] for item in result.nodes["f"].failed_rounds] == ["SME"]
    summary = result.data("f", port="summary")
    assert cells(summary, "value", "status", "rows_o") == [
        ("Retail", "success", 2), ("SME", "failed", None), ("Corp", "success", 1)]
    assert "'a'" not in str(cells(summary, "message")[0]) and cells(summary, "message")[1][0]
    with pytest.raises(wf.WorkflowError, match="some rounds of a loop, failed") as error:
        wf.publish_outputs(result, {"out": tmp_path / "out.csv"})
    assert error.value.code == "not_publishable"
    wf.publish_outputs(result, {"out": tmp_path / "out.csv"}, allow_partial=True)
    assert (tmp_path / "out.csv").exists()


def test_when_all_the_rounds_fail_the_loop_does():
    result = run(only_small(on_round_error="continue"), {"loans": loans(balance=[500.0] * 5)})
    assert failed(result, "f").startswith("All its rounds failed. The round 1 of 3 ('Retail') failed in 'a': ")


def test_the_first_round_that_fails_is_said_whichever_ends_first():
    for _ in range(5):
        result = run(only_small(), {"loans": loans(balance=[500.0] * 5)}, limits={"parallel": 3})
        assert failed(result, "f").startswith("Its round 1 of 3 ('Retail') failed in 'a': ")


# -- without data ---------------------------------------------------------------------------------------------------

@pytest.mark.parametrize("engine", ENGINES)
@pytest.mark.parametrize("config, columns", [
    ({}, ["segment", "total", "tag"]), ({"round_column": "which"}, ["which", "segment", "total", "tag"]),
    ({"shape": "columns", "keys": ["segment"], "value": "total"}, ["segment"]),
])
def test_an_empty_table_gives_an_empty_one_with_its_columns(engine, config, columns):
    def kinds(result):  # in pandas 3 a text is a "str" or an "object" column, by how it was made
        return ["object" if str(kind) == "str" else str(kind) for kind in result.data("out").dtypes]

    workflow = alone(loop("f", *row(entry(), operation("g", "aggregate", **SUM), tagged(), gives(**config))))
    data = loans(engine)
    result = done(workflow, {"loans": data.head(0)})
    assert list(result.data("out").columns) == columns and result.nodes["out"].rows == 0
    full = done(workflow, {"loans": data})
    if not config.get("shape"):
        assert list(full.data("out").columns) == columns
        assert kinds(full) == kinds(result)
    assert result.nodes["f"].rounds == {"total": 0, "values": [], "left_out": [], "ran": []}
    assert result.data("f", port="summary").shape == (0, 6)


@pytest.mark.parametrize("engine", ENGINES)
def test_the_rules_and_the_decisions_inside_do_not_stop_an_empty_table(engine):
    check = {"id": "a", "kind": "assert", "config": {"checks": [{"type": "table", "expr": "n > 0"}]},
             "bindings": {"n": {"measure": "size", "type": "integer"}}}
    top = bound(operation("top", "filter_rows", where="balance >= most"), most=of("v"))
    nodes = [entry(), check, if_("d", "top > 10", top=measured("max", "balance")), tagged(), value("v"), top,
             gives("o"), gives("p")]
    body = nodes, [inside("i", "a"), inside("a", "d", source_port="data"), branch("d", "true", "t"),
                   branch("d", "false", "v"), branch("d", "false", "top"), inside("t", "o"), inside("top", "p")]
    workflow = flow([source("s", "loans"), loop("f", *body), output("out"), output("other")],
                    [edge("s", "f"), edge("f", "out", source_port="out:o"), edge("f", "other", source_port="out:p")])
    result = done(workflow, {"loans": loans(engine).head(0)})
    assert list(result.data("out").columns) == [*LOANS, "tag"] and list(result.data("other").columns) == list(LOANS)
    assert result.nodes["f"].rounds == {"total": 0, "values": [], "left_out": [], "ran": []}


def test_a_body_that_cannot_work_without_data_says_why():
    """Its columns are in the data: there is no way to tell them."""
    workflow = alone(loop("f", *row(entry(), operation("p", "promote_headers"), gives())))
    assert "there are no rounds, and the columns of what it gives cannot be told, because 'p' fails" in failed(
        run(workflow, {"loans": loans().head(0)}), "f")


# -- what it gives --------------------------------------------------------------------------------------------------

@pytest.mark.parametrize("engine", ENGINES)
def test_a_column_for_each_round(engine):
    data = table(engine, segment=["Retail", "SME", "Retail"], month=["Jan", "Jan", "Feb"], balance=[1, 2, 3])
    workflow = alone(loop("f", *row(entry(), gives(shape="columns", keys=["month"], value="balance"))))
    found = done(workflow, {"loans": data}).data("out")
    assert list(found.columns) == ["month", "Retail", "SME"]
    assert cells(found, "month", "Retail", "SME") == [("Jan", 1, 2), ("Feb", 3, None)]


@pytest.mark.parametrize("engine", ENGINES)
@pytest.mark.parametrize("config, message", [
    ({"shape": "columns", "keys": ["segment"], "value": "balance"}, "has several rows with the same segment"),
    ({"shape": "columns", "value": "balance"}, "The round 'Retail' gives 2 rows"),
    ({"shape": "columns", "keys": ["loan_id"], "value": "nope"}, "nope"),
    ({"round_column": "loan_id"}, "has a column 'loan_id' already"),
])
def test_what_cannot_be_put_together(engine, config, message):
    result = run(alone(loop("f", *row(entry(), gives(**config)))), {"loans": loans(engine)})
    found = failed(result, "f")
    assert found.startswith("The output 'o' cannot join what the rounds gave: ") and message in found


@pytest.mark.parametrize("engine", ENGINES)
def test_rounds_that_give_other_columns(engine):
    node = {"id": "d", "kind": "if", "config": {"condition": "who == 'SME'"}, "bindings": {"who": SEGMENT}}
    nodes = [entry(), node, tagged(), {"id": "m", "kind": "select", "config": {}}]
    edges = [inside("i", "d"), branch("d", "true", "t"), edge("t", "m", "inputs", order=0),
             branch("d", "false", "m", "inputs", 1), inside("m", "o")]
    strict = run(alone(loop("f", [*nodes, gives()], edges)), {"loans": loans(engine)})
    assert failed(strict, "f").startswith("The output 'o' cannot join what the rounds gave: ")
    union = done(alone(loop("f", [*nodes, gives(align="union")], edges)), {"loans": loans(engine)})
    assert cells(union.data("out"), "loan_id", "tag") == [(1, None), (3, None), (2, "SME!"), (5, "SME!"), (4, None)]


@pytest.mark.parametrize("engine", ENGINES)
def test_an_output_that_a_decision_leaves_out_in_some_rounds(engine):
    nodes = [entry(), if_("d", "n > 1", n={"measure": "size", "type": "integer"}), gives("big"), gives("small")]
    edges = [inside("i", "d"), branch("d", "true", "big"), branch("d", "false", "small")]
    node = loop("f", nodes, edges)
    workflow = flow([source("s", "loans"), node, output("out"), output("other")],
                    [edge("s", "f"), edge("f", "out", source_port="out:big"),
                     edge("f", "other", source_port="out:small")])
    result = done(workflow, {"loans": loans(engine)})
    assert cells(result.data("out"), "loan_id") == [(1,), (3,), (2,), (5,)]
    assert cells(result.data("other"), "loan_id") == [(4,)]
    assert [item["left_out"] for item in result.nodes["f"].rounds["ran"]] == [["out:small"], ["out:small"], ["out:big"]]
    # in none of them: what follows is left out, and the rest goes on
    result = run(workflow, {"loans": loans(engine).head(3)})
    assert result.status == "success" and result.nodes["f"].rounds["left_out"] == []
    result = run(workflow, {"loans": loans(engine, segment=["A"] * 5)})
    assert result.status == "success" and result.nodes["f"].rounds["left_out"] == ["out:small"]
    assert result.nodes["other"].status == "skipped" and result.outputs == {"out": "out"}
    assert result.nodes["other"].omitted_by == {"node": "f", "port": "out:small"}
    with pytest.raises(wf.WorkflowError, match="no round of 'f' gave anything there"):
        result.data("other")


def test_a_loop_whose_outputs_are_all_left_out_fails():
    nodes = [entry(), if_("d", "n > 10", n={"measure": "size", "type": "integer"}), gives("o")]
    workflow = alone(loop("f", nodes, [inside("i", "d"), branch("d", "true", "o")]))
    assert failed(run(workflow, {"loans": loans()}), "f") == (
        "It gives nothing: every output was left out in all the rounds")


@pytest.mark.parametrize("engine", ENGINES)
def test_the_tables_of_the_rounds_from_python(engine):
    result = done(each(tagged()), {"loans": loans(engine)})
    found = result.round_tables("f", "o")
    assert list(found) == ["Retail", "SME", "Corp"] and cells(found["SME"], "loan_id") == [(2,), (5,)]
    assert [len(item) for item in result.round_tables("f", form="list")] == [2, 2, 1]
    assert isinstance(result.round_tables("f", "out:o", "tuple"), tuple)
    assert cells(result.data("f", port="o", round_number=2), "loan_id") == [(2,), (5,)]
    assert cells(result.data("f", port="o", round_number=2, offset=1, limit=5), "loan_id") == [(5,)]
    with pytest.raises(wf.WorkflowError, match="The round 9 of 'f' gave no rows there"):
        result.data("f", round_number=9)
    with pytest.raises(wf.WorkflowError, match="has no output 'summary' with the rows of each round"):
        result.round_tables("f", "summary")


# -- collections ----------------------------------------------------------------------------------------------------

def top(kind="float", measure="max"):
    return value("v", measure, kind)


@pytest.mark.parametrize("engine", ENGINES)
@pytest.mark.parametrize("form, kind, given, expected", [
    ("list", "float", of("v"), [300.0, 500.0, 400.0]), ("tuple", "float", of("v"), (300.0, 500.0, 400.0)),
    ("set", "bool", {"expression": "segment == 'Corp'"}, {True, False}),
    ("dict", "float", of("v"), {"Retail": 300.0, "SME": 500.0, "Corp": 400.0}),
    ("list", "string", SEGMENT, ["Retail", "SME", "Corp"]),
])
def test_the_values_of_the_rounds_are_gathered(engine, form, kind, given, expected):
    nodes = [entry(), top(), gathers("c", form, kind, given)]
    result = done(flow([source("s", "loans"), loop("f", nodes, [inside("i", "v")])], [edge("s", "f")]),
                  {"loans": loans(engine)})
    found = result.collection("f", "c")
    assert found == expected and type(found) is type(expected)
    assert result.collection("f") == expected and result.nodes["f"].outputs["out:c"]["type"] == (
        f"dict<string,{kind}>" if form == "dict" else f"list<{kind}>")
    assert result.nodes["f"].rows == 3  # it has no table of its own: those of its summary
    with pytest.raises(wf.WorkflowError, match="gave no table by 'c'"):
        result.data("f", port="c")


@pytest.mark.parametrize("engine", ENGINES)
def test_a_collection_goes_into_other_nodes(engine):
    """In what is used with "in", as the columns of a node, and as the mapping of another."""
    nodes = [entry(), top(), gathers("many", "set", "string", SEGMENT), gathers("top", "dict", "float", of("v")),
             gathers("names", "list", "string", {"expression": "if_else(segment == 'SME', 'loan_id', 'segment')"})]
    after = flow(
        [source("s", "loans"), source("s2", "other"), loop("f", nodes, [inside("i", "v")]),
         bound(operation("in", "filter_rows", where="segment in known"), known={"node": "f", "port": "out:many"}),
         bound(operation("m", "replace_values", columns=["segment"], unmapped="null"),
               mapping={"node": "f", "port": "out:top"}),
         output("out"), output("mapped")],
        [edge("s", "f"), edge("s2", "in"), edge("in", "out"), edge("s2", "m"), edge("m", "mapped")])
    data = table(engine, loan_id=[7, 8], segment=["SME", "Unknown"])
    result = done(after, {"loans": loans(engine), "other": data})
    assert cells(result.data("out"), "loan_id") == [(7,)]
    assert cells(result.data("mapped"), "segment") == [(500.0,), (None,)]


@pytest.mark.parametrize("engine", ENGINES)
@pytest.mark.parametrize("kind, segments, expected", [
    ("string", ["a", None, "a", "b", None], [1, 3, 4]), ("integer", [1, 2, 1, 2, 2], [1, 2, 3, 4, 5])])
def test_the_values_of_the_groups_find_their_rows_and_the_missing_ones_find_none(engine, kind, segments, expected):
    nodes = [entry(), gathers("c", "list", kind, SEGMENT)]
    keep = bound(operation("k", "filter_rows", where="segment in known"), known={"node": "f", "port": "out:c"})
    workflow = flow([source("s", "loans"), loop("f", nodes, [], over={**GROUPS, "type": kind}), keep, output("out")],
                    [edge("s", "f"), edge("s", "k"), edge("k", "out")])
    result = done(workflow, {"loans": loans(engine, segment=segments)})
    assert [loan for loan, in cells(result.data("out"), "loan_id")] == expected


@pytest.mark.parametrize("engine", ENGINES)
def test_a_collection_chooses_the_columns(engine):
    nodes = [entry(), gathers("names", "list", "string", param("name"))]
    workflow = flow([source("s", "loans"), loop("f", nodes, [], over=values_of("string", "balance", "loan_id"),
                                                variable="name"),
                     bound(operation("k", "select_columns"), columns={"node": "f", "port": "out:names"}),
                     output("out")], [edge("s", "f"), edge("s", "k"), edge("k", "out")])
    assert list(done(workflow, {"loans": loans(engine)}).data("out").columns) == ["balance", "loan_id"]


# -- show -----------------------------------------------------------------------------------------------------------

@pytest.mark.parametrize("engine", ENGINES)
def test_a_loop_that_only_shows_something(engine):
    node = shows("p", "{segment}: {n} loans, {total:,.1f}", rows=1, segment=SEGMENT,
                 n={"measure": "size", "type": "integer"}, total=measured("sum", "balance"))
    result = done(flow([source("s", "loans"), loop("f", *row(entry(), node))], [edge("s", "f")]),
                  {"loans": loans(engine)})
    texts = [item["shown"][0]["text"] for item in result.nodes["f"].rounds["ran"]]
    assert texts == ["Retail: 2 loans, 400.0", "SME: 2 loans, 700.0", "Corp: 1 loans, 400.0"]
    assert result.nodes["f"].rounds["ran"][1]["shown"] == [{"node": "p", "text": texts[1], "table": {
        "columns": ["loan_id", "segment", "balance"], "rows": [[2, "SME", 200.0]], "total": 2}}]
    assert cells(result.data("f"), "value", "shown") == list(zip(["Retail", "SME", "Corp"], texts))


@pytest.mark.parametrize("engine", ENGINES)
def test_show_outside_a_loop(engine):
    node = shows("p", "{who} {{{n:,}}}", n=measured("sum", "balance"), who=param("who"))
    workflow = flow([source("s", "loans"), node], [edge("s", "p")], [declared("who", "string", default="All")])
    found = done(workflow, {"loans": loans(engine)}).nodes["p"]
    assert found.shown == {"text": "All {1,500.0}", "table": None} and found.values == {"who": "All", "n": 1500.0}
    text = flow([shows("p", "Hello")], [])
    assert done(text, {}).nodes["p"].shown == {"text": "Hello", "table": None}


# -- the graph inside -----------------------------------------------------------------------------------------------

def problems(node, *more, edges=()):
    workflow = flow([source("s", "loans"), node, *more], [edge("s", node["id"]), *edges])
    return [(problem.code, problem.node_id, problem.inside, problem.message) for problem in wf.check_graph(workflow)]


@pytest.mark.parametrize("inner, code, message", [
    (lambda: loop("g", *row(entry(), gives())), "nested_loop", "a loop cannot have another one inside"),
    (lambda: source("s2"), "wrong_place", "a loop has no sources inside"),
    (lambda: {**operation("n"), "snapshot": {"path": "a.parquet", "sha256": "0" * 64}}, "wrong_place",
     "freeze the loop"),
])
def test_what_cannot_be_inside(inner, code, message):
    nodes, edges = row(entry(), gives())
    found = problems(loop("f", [*nodes, inner()], edges))
    assert (code, "f", inner()["id"]) in [item[:3] for item in found]
    assert any(message in item[3] for item in found)


@pytest.mark.parametrize("node", [entry("i"), gathers("c", "list", "string", {"value": "a"})])
def test_what_is_only_for_the_inside(node):
    assert [item[:2] for item in problems(loop("f", *row(entry(), gives())), node)] == [("wrong_place", node["id"])]


@pytest.mark.parametrize("change, message", [
    ({"over": {"kind": "groups", "type": "string"}}, "'over.column' is the column"),
    ({"over": {"kind": "groups", "column": "segment"}}, "'over.type' is the type"),
    ({"over": {"kind": "rows"}}, "its 'kind' is one of groups, values, tables"),
    ({"over": values_of("integer")}, "at least one"), ({"over": values_of("integer", 1, 1)}, "1 is there twice"),
    ({"over": values_of("integer", "a")}, "'a' is not a integer"), ({"variable": "2x"}, "'variable' is the name"),
    ({"variable": "True"}, "'variable' is the name"), ({"tables": ["a", "a"]}, "have the same name"),
    ({"max_rounds": 0}, "from 1 to 10000"), ({"on_round_error": "skip"}, "is one of stop, continue"),
])
def test_a_loop_that_is_badly_configured(change, message):
    node = loop("f", *row(entry(), gives()))
    node["config"].update(change)
    found = problems(node)
    assert found[0][:2] == ("invalid_config", "f") and message in found[0][3], found


@pytest.mark.parametrize("nodes", [[], [entry()]])
def test_a_loop_that_gives_nothing(nodes):
    node = loop("f", nodes, [])
    workflow = alone(node, "summary")
    assert [(item.code, item.node_id) for item in wf.check_graph(workflow)] == [("nothing_given", "f")]
    assert [port["name"] for port in wf.node_ports(node)["outputs"]] == ["summary"]  # its ports are known all the same
    with pytest.raises(wf.WorkflowError, match="nothing comes out of it"):
        run(workflow, {"loans": loans()})


@pytest.mark.parametrize("inner, message", [
    (gives("p", "o"), "give two things with the name 'o'"), (gives("p", shape="long"), "'shape' is one of"),
    (gives("p", shape="columns"), "'value' is the column"), (gives("p", align="left"), "'align' is one of"),
    (entry("i3", "rates"), "is of 'table:rates', and the loop has round"),
    (gathers("p", "array", "string", {"value": "a"}), "'as' is one of"),
])
def test_what_is_inside_badly_configured(inner, message):
    nodes, edges = row(entry(), gives())
    more = [] if inner["kind"] != "output" else [inside("i", inner["id"])]
    found = problems(loop("f", [*nodes, inner], [*edges, *more]))
    assert ("invalid_config", "f", inner["id"]) in [item[:3] for item in found], found
    assert any(message in item[3] for item in found), found


def test_the_problems_of_the_nodes_inside_are_of_the_loop():
    nodes = [entry(), operation("n", "filter_rows"), tagged("t2"), gives()]
    found = problems(loop("f", nodes, [inside("i", "n"), inside("n", "o")]))
    assert ("missing_input", "f", "t2") in [item[:3] for item in found]
    assert all(item[3].startswith("Inside 'f': ") for item in found)
    broken = loop("f", [entry(), gives()], [inside("i", "o"), {**inside("i", "nobody"), "id": "lost"}])
    assert [(item.code, item.node_id, item.edge_id, item.inside, item.inside_edge)
            for item in wf.check_graph(alone(broken))] == [("unknown_node", "f", None, None, "lost")]
    with pytest.raises(wf.WorkflowError) as error:
        flow([source("s"), loop("f", [entry(), {"id": "n", "kind": "operation"}], [])], [])
    assert (error.value.code, error.value.node_id, error.value.inside) == ("invalid_format", "f", "n")


def test_the_value_of_the_round_and_a_parameter_with_the_same_name():
    workflow = alone(loop("f", *row(entry(), gives())), parameters=[declared("segment", "string", default="a")])
    assert [(problem.code, problem.node_id) for problem in wf.check_graph(workflow)] == [("duplicate_id", "f")]


def test_a_loop_has_no_rule_for_errors_of_its_own():
    node = {**loop("f", *row(entry(), gives())), "on_error": {"retries": 1}}
    assert "'on_round_error' says what to do" in problems(node)[0][3]
