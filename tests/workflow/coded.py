"""The workflows whose scripts are compared with their run (``coding.CASES``): one or more for each thing that a
workflow can have. Those of a language that cannot say it are in ``test_code_refused.py``."""

import pandas as pd

from databroom import workflow as wf
from databroom.core.snapshots import write_snapshot
from tests.workflow.bound import bound, declared, of, param, value
from tests.workflow.branching import ROWS, assert_, branch, by_conditions, by_value, if_, measured, select
from tests.workflow.coding import CLIENTS, PYTHON, case
from tests.workflow.graphs import concat, edge, flow, join, operation, output, source
from tests.workflow.graphs_own import DOUBLE, custom, macro, pipeline, subpipeline
from tests.workflow.looping import (GROUPS, SEGMENT, derived, entry, gathers, gives, inside, loop, row, shows,
                                    values_of)

BRANCHES = (*PYTHON, "r")
LOANS_IN, CLIENTS_IN = source("s", "loans"), source("s2", "clients")
RETAIL, REST = "segment == 'Retail'", "segment != 'Retail'"


def where(node_id, text, **bindings):
    node = operation(node_id, "filter_rows", where=text)
    return bound(node, **bindings) if bindings else node


def by_segment(node_id, func="sum", **more):
    return operation(node_id, "aggregate", group_by=["segment"],
                     aggs=[{"column": "balance", "func": func, "alias": "total"}], **more)


def line(*nodes, parameters=()):
    """The loans through ``nodes``, one after the other, to the output "out"."""
    every = [LOANS_IN, *nodes, output("out")]
    return flow(every, [edge(one["id"], other["id"]) for one, other in zip(every, every[1:])], parameters)


# -- tables that go to several nodes, and nodes that take several --------------------------------------------------

@case()
def a_table_that_goes_to_several_nodes(folder):
    return flow([LOANS_IN, CLIENTS_IN, where("large", "balance >= 200"), where("low", "balance < 200"),
                 join("j", on=["client_id"]), by_segment("total"), concat("both"), output("Joined"), output("Totals"),
                 output("All")],
                [edge("s", "large"), edge("s", "low"), edge("large", "j", "left"), edge("s2", "j", "right"),
                 edge("j", "Joined"), edge("j", "total"), edge("total", "Totals"), edge("both", "All"),
                 edge("large", "both", "inputs", order=0), edge("low", "both", "inputs", order=1)])


@case()
def the_same_table_twice_in_a_join(folder):
    return flow([LOANS_IN, join("j", on=["client_id"], suffix="_other"), output("out")],
                [edge("s", "j", "left"), edge("s", "j", "right"), edge("j", "out")])


@case()
def two_connections_in_the_order_they_say(folder):
    return flow([LOANS_IN, where("a", RETAIL), where("b", "segment == 'SME'"), concat("c"), output("out")],
                [edge("s", "a"), edge("s", "b"), edge("a", "c", "inputs", order=5), edge("b", "c", "inputs", order=2),
                 edge("c", "out")])


@case()
def two_sources_that_are_compared(folder):
    return flow([LOANS_IN, where("few", "loan_id < 5"),
                 derived("more", balance="balance + if_else(loan_id == 1, 5, 0)"),
                 operation("diff", "reconcile", "validation", keys=["loan_id"], compare=["balance"]), output("out")],
                [edge("s", "few"), edge("few", "more"), edge("s", "diff", "left"), edge("more", "diff", "right"),
                 edge("diff", "out")])


@case()
def nothing_is_an_output(folder):
    return flow([LOANS_IN, where("a", RETAIL), where("b", REST)], [edge("s", "a"), edge("s", "b")])


@case(scope="until", targets=["total"])
def only_what_a_node_needs(folder):
    return a_table_that_goes_to_several_nodes(folder)


@case()
def names_that_the_script_cannot_use(folder):
    names = ["class", "pd", "df", "list", "2 much", "año", "A", "a", "if", "print", "union", "c", "T",
             "a-name-that-is-longer-than-what-a-name-can-be-in-some-of-the-languages-that-there-are-" + "x" * 60]
    nodes = [{**derived(name, **{f"x{number}": f"loan_id + {number}"})} for number, name in enumerate(names)]
    return line(*nodes)


@case()
def columns_with_any_name(folder):
    (folder / "loans.csv").write_text("Número,a b,it's,[x],`y`,if\n1,2,3,4,5,6\n7,8,9,10,,12\n", encoding="utf-8")
    sums = operation("added", "aggregate", aggs=[{"column": "it's", "func": "sum", "alias": "el total"}],
                     group_by=["a b"])
    return line(where("n", "`Número` > 0 and `if` > low", low=param("low")),
                derived("d", **{"new one": "`a b` * 2"}), sums, parameters=[declared("low", default=1)])


# -- parameters ----------------------------------------------------------------------------------------------------

@case()
def a_parameter_of_each_type(folder):
    parameters = [declared("low", default=60), declared("many", "integer", default=5),
                  declared("skip", "string", default="Corp"),
                  declared("odd", "string", default="it's \"¿qué?\" \\ {x} ñ"),
                  declared("check", "bool", default=True), declared("since", "date", default="2024-01-01")]
    return line(operation("t", "cast_types", types={"opened": "datetime"}),
                where("n", "balance > low and loan_id <= many and segment != skip and note != odd",
                      low=param("low"), many=param("many"), skip=param("skip"), odd=param("odd")),
                bound(derived("d", said="odd", later="opened >= since", yes="if_else(check, 1, 0)"),
                      odd=param("odd"), since=param("since"), check=param("check")), parameters=parameters)


@case(parameters={"low": 300.0})
def a_parameter_given_for_the_run(folder):
    return line(where("n", "balance >= low", low=param("low")), parameters=[declared("low", default=1.0)])


@case()
def a_formula_of_parameters(folder):
    parameters = [declared("low", default=60.0), declared("times", "integer", default=3),
                  declared("tag", "string", default="x")]
    return line(where("n", "balance > least", least={"expression": "low * times / 2"}),
                bound(derived("d", tag="who", most="cap"), who={"expression": "concat(upper(tag), '!')"},
                      cap={"expression": "if_else(times > 2, low / 8, 0)"}), parameters=parameters)


@case()
def a_value_written_in_the_node(folder):
    return line(where("n", "balance > low and segment == who", low={"value": 50, "type": "float"},
                      who={"value": "Retail", "type": "string"}))


# -- values of the data --------------------------------------------------------------------------------------------

@case()
def a_value_of_each_measure(folder):
    nodes = [value("top"), value("least", "min"), value("mean", "mean"), value("added", "sum"),
             value("known", "count", "integer"), value("clients", "nunique", "integer", "client_id"),
             value("who", "max", "string", "segment"), value("n", "size", "integer", None)]
    formula = " + ".join(("top", "least", "mean", "added", "known", "clients", "n"))
    node = bound(derived("d", all=formula, who="who"), **{item["id"]: of(item["id"]) for item in nodes})
    return flow([LOANS_IN, *nodes, node, output("out")],
                [*(edge("s", item["id"]) for item in nodes), edge("s", "d"), edge("d", "out")])


@case()
def the_only_value_of_a_table(folder):
    one = operation("one", "aggregate", aggs=[{"column": "balance", "func": "median", "alias": "mid"}])
    return flow([LOANS_IN, one, value("mid", "only", column="mid"), where("n", "balance > mid", mid=of("mid")),
                 output("out")],
                [edge("s", "one"), edge("one", "mid"), edge("s", "n"), edge("n", "out")])


@case()
def a_value_of_another_table(folder):
    return flow([LOANS_IN, CLIENTS_IN, value("first", "min", "integer", "client_id"),
                 where("n", "client_id > first", first=of("first")), output("out")],
                [edge("s2", "first"), edge("s", "n"), edge("n", "out")])


# -- branches ------------------------------------------------------------------------------------------------------

def chosen(low, node=None, **more):
    """An ``if`` on the number of rows left, with a node in each branch and a ``select`` after them."""
    return flow([LOANS_IN, where("n", "balance >= low", low=param("low")), node or if_("enough", "n_rows > 2"),
                 by_segment("yes"), derived("no", tag="'few'"), select("either"), output("out")],
                [edge("s", "n"), edge("n", "enough"), branch("enough", "true", "yes"), branch("enough", "false", "no"),
                 edge("yes", "either", "inputs", order=0), edge("no", "either", "inputs", order=1),
                 edge("either", "out")], [declared("low", default=low)])


@case(*BRANCHES)
def the_branch_of_true(folder):
    return chosen(100.0)


@case(*BRANCHES)
def the_branch_of_false(folder):
    return chosen(400.0)


@case(*BRANCHES)
def a_condition_with_everything(folder):
    condition = ("(n_rows > 2 or is_null(low)) and not (total < low * 2) and top in [500, 600] and "
                 "between(low, 0, 10)")
    return chosen(5.0, if_("enough", condition, n_rows=ROWS, total=measured("sum", "balance"),
                           top=measured("max", "balance"), low=param("low")))


@case(*BRANCHES)
def an_output_that_is_left_out(folder):
    return flow([LOANS_IN, if_("d", "n_rows > 100"), by_segment("a"), where("b", RETAIL),
                 derived("c", x="loan_id * 2"), output("Yes"), output("No"), output("Table")],
                [edge("s", "d"), branch("d", "true", "a"), edge("a", "Yes"), branch("d", "false", "b"), edge("b", "c"),
                 edge("c", "No"), branch("d", "false", "Table")])


@case(*BRANCHES)
def a_decision_inside_another(folder):
    return flow([LOANS_IN, if_("d", "n_rows > 1"), if_("e", "total > 5000", total=measured("sum", "balance")),
                 where("a", RETAIL), where("b", REST), where("c", "loan_id == 1"), select("inner"), select("outer"),
                 output("out")],
                [edge("s", "d"), branch("d", "true", "e"), branch("d", "false", "c"), branch("e", "true", "a"),
                 branch("e", "false", "b"), edge("a", "inner", "inputs", order=0),
                 edge("b", "inner", "inputs", order=1), edge("inner", "outer", "inputs", order=0),
                 edge("c", "outer", "inputs", order=1),
                 edge("outer", "out")])


def by_case(node, parameter):
    return flow([LOANS_IN, node, where("a", RETAIL), where("b", REST), derived("c", tag="'other'"), select("either"),
                 output("out")],
                [edge("s", "w"), branch("w", "case:c1", "a"), branch("w", "case:c2", "b"), branch("w", "other", "c"),
                 *(edge(name, "either", "inputs", order=order) for order, name in enumerate("abc")),
                 edge("either", "out")], [parameter])


@case(*BRANCHES)
def a_case_by_a_text(folder):
    return by_case(by_value("w", param("kind"), c1=["it's", "x"], c2=["SME", "Corp"]),
                   declared("kind", "string", default="Corp"))


@case(*BRANCHES)
def a_case_by_a_number_that_none_has(folder):
    return by_case(by_value("w", param("kind"), c1=[1, 2], c2=[3]), declared("kind", "integer", default=7))


@case(*BRANCHES)
def a_case_by_a_date(folder):
    return by_case(by_value("w", param("kind"), c1=["2024-01-01"], c2=["2024-02-29"]),
                   declared("kind", "date", default="2024-02-29"))


@case(*BRANCHES)
def the_first_case_that_is_met(folder):
    return by_case(by_conditions("w", {"n_rows": ROWS, "low": param("low")}, c1="n_rows > 100", c2="n_rows > low"),
                   declared("low", default=2.0))


@case(*BRANCHES)
def a_value_that_is_only_in_a_branch(folder):
    return flow([LOANS_IN, if_("d", "n_rows > 1"), value("top"), where("n", "balance == top", top=of("top")),
                 output("out"), output("No")],
                [edge("s", "d"), branch("d", "true", "top"), branch("d", "true", "n"), edge("n", "out"),
                 branch("d", "false", "No")])


@case(*PYTHON)
def the_branches_that_ran_one_below_the_other(folder):
    both = {**concat("c", align="union", source_column="from"), "id": "c"}
    both["config"] = {**both["config"], "allow_skipped": True, "expected_columns": [
        {"name": "loan_id", "type": "integer"}, {"name": "fee", "type": "float"}]}
    return flow([LOANS_IN, if_("d", "n_rows > 100"), where("a", RETAIL), where("b", REST),
                 derived("x", y="loan_id * 2"), both, output("out")],
                [edge("s", "d"), branch("d", "true", "a"), branch("d", "false", "b"), edge("s", "x"),
                 edge("a", "c", "inputs", order=0), edge("b", "c", "inputs", order=1),
                 edge("x", "c", "inputs", order=2), edge("c", "out")])


@case(*PYTHON)
def a_select_that_may_give_nothing(folder):
    either = select("x", optional=True, expected_columns=[{"name": "fee", "type": "float"}])
    return flow([LOANS_IN, if_("d", "n_rows > 100"), if_("e", "n_rows < 5"), where("a", RETAIL), where("b", REST),
                 either, output("out"), output("All")],
                [edge("s", "d"), edge("s", "e"), branch("d", "true", "a"), branch("e", "true", "b"),
                 edge("a", "x", "inputs", order=0), edge("b", "x", "inputs", order=1), edge("x", "out"),
                 edge("s", "All")])


# -- rules and texts -----------------------------------------------------------------------------------------------

RULES = [{"type": "table", "name": "It has rows", "expr": "n_rows > low", "severity": "critical"},
         {"type": "unique", "columns": ["loan_id"]},
         {"type": "not_null", "column": "balance", "limits": {"warning": 1}},
         {"type": "in_set", "column": "segment", "values": ["Retail", "it's"], "limits": {"info": 0}},
         {"type": "rule", "name": "Not much", "expr": "balance < top", "limits": {"warning": 50}}]


@case(*PYTHON)
def rules_that_are_met(folder):
    node = assert_("ok", *RULES, n_rows=ROWS, low=param("low"), top={"value": 1000, "type": "float"})
    return flow([LOANS_IN, node, by_segment("total"), output("out")],
                [edge("s", "ok"), edge("ok", "total", source_port="data"), edge("total", "out")],
                [declared("low", default=1.0)])


@case(*PYTHON)
def the_report_of_the_rules(folder):
    node = assert_("ok", *RULES[1:4])
    return flow([LOANS_IN, node, output("out"), output("Report")],
                [edge("s", "ok"), edge("ok", "out", source_port="data"), edge("ok", "Report", source_port="report")])


@case(*BRANCHES)
def texts_of_everything(folder):
    said = shows("say", "{{{who}}}: {n:,} loans, {total:,.2f} in all, {part:.0%} \"it's\" {since} {yes} {top} %d \\",
                 n=measured("size", kind="integer"), total=measured("sum", "balance"), top=measured("max", "balance"),
                 who=param("who"), since=param("since"), yes=param("yes"), part={"value": 0.256, "type": "float"})
    return flow([LOANS_IN, said, output("out")], [edge("s", "say"), edge("s", "out")],
                [declared("who", "string", default="Año"), declared("since", "date", default="2024-02-29"),
                 declared("yes", "bool", default=False)])


# -- loops ---------------------------------------------------------------------------------------------------------

KNOWN = where("k", "not is_null(segment)")


def repeated(*nodes, edges=None, ends=(), more=(), over=None, parameters=(), **config):
    """The loans with a segment go into a loop "f" whose body is ``nodes`` (in a row, without ``edges``)."""
    body, between = row(*nodes) if edges is None else (list(nodes), edges)
    return flow([LOANS_IN, KNOWN, loop("f", body, between, over=over, **config), *ends],
                [edge("s", "k"), edge("k", "f"), *more], parameters)


def out_of(port, target, into="input"):
    return edge("f", target, into, f"out:{port}")


@case(*PYTHON)
def a_round_for_each_group(folder):
    return repeated(entry(), value("top"), entry("i2"), bound(derived("t", part="balance / most", who="segment_now"),
                                                              most=of("top"), segment_now=SEGMENT),
                    gives("o", "Parts", round_column="which"), shows("say", "{segment}: {top}", segment=SEGMENT,
                                                                     top=of("top")),
                    edges=[inside("i", "top"), inside("i2", "t"), inside("t", "o")], ends=[output("out")],
                    more=[out_of("o", "out")])


@case(*PYTHON)
def a_round_for_each_value(folder):
    return repeated(entry(), bound(where("n", "balance >= low"), low=param("low")), by_segment("total"),
                    gives("o", round_column="low"), over=values_of("float", 100, 200.5), variable="low",
                    ends=[output("out")], more=[out_of("o", "out")])


@case(*PYTHON)
def the_rounds_side_by_side(folder):
    return repeated(entry(), by_segment("total"), gives("o", shape="columns", value="total", keys=["segment"]),
                    over=values_of("integer", 2023, 2024), variable="year", ends=[output("out")],
                    more=[out_of("o", "out")])


@case(*PYTHON)
def a_loop_with_a_table_that_is_always_the_same(folder):
    body = [entry(), entry("i2", "cities"), join("j", on=["client_id"], how="left"), gives()]
    return flow([LOANS_IN, KNOWN, CLIENTS_IN,
                 loop("f", body, [inside("i", "j", "left"), inside("i2", "j", "right"), inside("j", "o")],
                      tables=["cities"]), output("out")],
                [edge("s", "k"), edge("k", "f"), edge("s2", "f", "table:cities"), out_of("o", "out")])


@case(*PYTHON)
def a_round_for_each_table(folder):
    body = row(entry(), bound(derived("t", tag="who"), who=param("table")), gives("o", align="union"))
    return flow([LOANS_IN, CLIENTS_IN, where("few", RETAIL),
                 loop("f", *body, over={"kind": "tables", "names": {"few:result": "Some of them"}}, variable="table"),
                 output("out")],
                [edge("s", "f", "inputs", order=0), edge("few", "f", "inputs", order=1),
                 edge("s2", "f", "inputs", order=2), edge("s", "few"), out_of("o", "out")])


@case(*PYTHON)
def the_values_of_the_rounds_in_every_form(folder):
    collected = [gathers(f"c_{form}", form, "float", of("top")) for form in ("list", "tuple", "set", "dict")]
    return repeated(entry(), value("top"), *collected, gathers("names", "list", "string", SEGMENT),
                    edges=[inside("i", "top")])


@case("broom")
def values_of_the_rounds_in_other_nodes(folder):
    keep = where("in_them", "balance in tops", tops={"node": "f", "port": "out:tops"})
    swap = bound(operation("changed", "replace_values", columns=["segment"]),
                 mapping={"node": "f", "port": "out:which"})
    return repeated(entry(), value("top"), value("who", "max", "string", "segment"),
                    gathers("tops", "list", "float", of("top")), gathers("which", "dict", "string", of("who")),
                    edges=[inside("i", "top"), inside("i", "who")], ends=[keep, swap, output("out"), output("Swapped")],
                    more=[edge("s", "in_them"), edge("in_them", "out"), edge("s", "changed"),
                          edge("changed", "Swapped")])


@case(*PYTHON)
def a_branch_inside_a_loop(folder):
    body = [entry(), if_("d", "n_rows > 1"), by_segment("many"), derived("one", total="balance"), select("either"),
            gives("o", align="union"), gives("rare")]
    edges = [inside("i", "d"), branch("d", "true", "many"), branch("d", "false", "one"),
             edge("many", "either", "inputs", order=0), edge("one", "either", "inputs", order=1), inside("either", "o"),
             inside("many", "rare")]
    return repeated(*body, edges=edges, ends=[output("out"), output("Rare")],
                    more=[out_of("o", "out"), out_of("rare", "Rare")])


# -- other people's steps ------------------------------------------------------------------------------------------

@case()
def a_pipeline_inside(folder):
    steps = pipeline(("filter_rows", {"where": "balance > 100"}), ("join", {"other": "cities", "on": ["client_id"]}),
                     ("rename_column", {"old": "city", "new": "Ciudad"}))
    return flow([LOANS_IN, CLIENTS_IN, subpipeline("n", steps), output("out")],
                [edge("s", "n"), edge("s2", "n", "ref:cities"), edge("n", "out")])


@case(*PYTHON)
def a_pipeline_with_a_file_of_its_own(folder):
    (folder / "cities.csv").write_text(CLIENTS, encoding="utf-8")
    info = write_snapshot(pd.read_csv(folder / "cities.csv"), folder / "cities.parquet")
    steps = pipeline(("join", {"other": "cities", "on": ["client_id"]}),
                     cities={"path": "cities.parquet", "file_type": "parquet", "sha256": info.sha256})
    return line(subpipeline("n", steps))


@case()
def a_macro(folder):
    return line(macro("m"), macro("m2", condition="balance > 150"))


@case(*PYTHON)
def a_function_of_the_user(folder):
    return line(custom("mine", factor=3), custom("again"),
                custom("another", DOUBLE.replace("* factor", "+ factor"), "double"))


@case()
def a_source_with_steps_of_its_own(folder):
    node = source("s", "loans")
    node["config"]["definition"] = {"path": str(folder / "loans.csv"), "steps": [
        {"function": "filter_rows", "kwargs": {"where": "loan_id > 1"}},
        {"function": "rename_column", "kwargs": {"old": "note", "new": "comment"}, "comment": "What they said"}]}
    return flow([node, by_segment("total"), output("out")], [edge("s", "total"), edge("total", "out")])


@case(*PYTHON)
def a_node_that_is_frozen(folder):
    workflow = a_table_that_goes_to_several_nodes(folder)
    inputs = {"loans": str(folder / "loans.csv"), "clients": str(folder / "clients.csv")}
    kept = wf.take_snapshot(wf.run_workflow(workflow, inputs=inputs), "j", folder / "kept", base_dir=folder)
    return wf.set_snapshot(workflow, "j", kept)


@case(*PYTHON)
def an_alternative_that_is_not_needed(folder):
    return flow([LOANS_IN, {**where("a", RETAIL), "on_error": {"fallback": "input"}},
                 {**where("b", "balance > 1"), "on_error": {"fallback": "connection"}}, where("backup", REST),
                 output("out")],
                [edge("s", "a"), edge("a", "b"), edge("s", "backup"), edge("backup", "b", "fallback"),
                 edge("b", "out")])


@case("broom")
def an_alternative_for_what_fails(folder):
    return flow([LOANS_IN, {**where("a", "nothing > 1"), "on_error": {"fallback": "input"}},
                 {**where("b", "segment > 5"), "on_error": {"fallback": "connection"}}, where("backup", RETAIL),
                 output("out")],
                [edge("s", "a"), edge("a", "b"), edge("s", "backup"), edge("backup", "b", "fallback"),
                 edge("b", "out")])


__all__ = ["GROUPS"]
