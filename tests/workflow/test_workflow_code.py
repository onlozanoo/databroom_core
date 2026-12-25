"""What a script of a workflow says of itself: what a language cannot do, what it does in another way, which lines each
node wrote, and the notebook. (That it gives the same as the run is in ``test_code_runs.py``.)"""

import json

import pandas as pd
import pytest

from databroom import workflow as wf
from databroom.core import custom as own_code
from tests.workflow import coded, coding
from tests.workflow.bound import bound, declared, of, param, value
from tests.workflow.branching import assert_, branch, if_, measured
from tests.workflow.coding import EVERY, PYTHON, asked, code_of
from tests.workflow.graphs import edge, flow, operation, output, source
from tests.workflow.graphs_own import custom, macro
from tests.workflow.looping import alone, derived, entry, gives, loop, row, shows

assert coded.__all__


def inputs(folder):
    return {"loans": coding.files(folder)["loans"]}


def where(node_id, text, **bindings):
    node = operation(node_id, "filter_rows", where=text)
    return bound(node, **bindings) if bindings else node


def line(*nodes, parameters=(), first=None):
    every = [first or source("s", "loans"), *nodes, output("out")]
    return flow(every, [edge(one["id"], other["id"]) for one, other in zip(every, every[1:])], parameters)


def written(workflow, language, folder, **options):
    return wf.workflow_code(workflow, language, inputs=inputs(folder), **options)


def refused(workflow, language, folder, **options):
    """``{node: reason}`` of what a language cannot do."""
    with pytest.raises(wf.UntranslatableWorkflowError) as caught:
        written(workflow, language, folder, **options)
    assert caught.value.code == "untranslatable" and caught.value.node_id == caught.value.problems[0].node
    return {problem.node: problem.reason for problem in caught.value.problems}


# -- what a language cannot do -------------------------------------------------------------------------------------

@pytest.mark.parametrize("language,node,reason,code", [
    ("tsql", if_("d"), "chooses between branches", "decision"),
    ("tsql", shows("d", "hello"), "says a text", "text"),
    ("tsql", assert_("d", {"type": "unique", "columns": ["loan_id"]}), "checks the rules", "rules"),
    ("r", assert_("d", {"type": "unique", "columns": ["loan_id"]}), "checks the rules", "rules"),
    ("tsql", loop("d", *row(entry(), gives())), "it is a loop", "loop"),
    ("r", loop("d", *row(entry(), gives())), "it is a loop", "loop"),
    ("r", custom("d"), "a function of the user", "function"),
    ("tsql", custom("d"), "a function of the user", "function"),
    ("tsql", operation("d", "transform_text", columns=["segment"], steps=["remove_accents"]), "remove_accents", None),
    ("r", {**where("d", "balance > 1"), "on_error": {"fallback": "input"}}, "alternative", "alternative"),
    ("tsql", {**where("d", "balance > 1"), "on_error": {"fallback": "input"}}, "alternative", "alternative"),
])
def test_what_a_language_cannot_say_is_refused_with_its_node(tmp_path, language, node, reason, code):
    coding.files(tmp_path, loans=coding.LOANS.replace("6,40,,50", "6,40,SME,50"))
    workflow = flow([source("s", "loans"), node, output("All")], [edge("s", "d"), edge("s", "All")])
    with own_code.trusted(), pytest.raises(wf.UntranslatableWorkflowError) as caught:
        wf.workflow_code(workflow, language, inputs={"loans": str(tmp_path / "loans.csv")})
    problem, = caught.value.problems
    assert problem.node == "d" and reason in problem.reason and problem.code == code
    partial = wf.workflow_code(workflow, language, inputs={"loans": str(tmp_path / "loans.csv")}, strict=False)
    assert partial.to_dict()["problems"] == [{"node": "d", "inside": None, "reason": problem.reason, "code": code}]


def test_every_problem_is_said_at_once(tmp_path):
    workflow = flow([source("s", "loans"), if_("d"), where("a", "balance > 1"), shows("say", "x"), output("out")],
                    [edge("s", "d"), branch("d", "true", "a"), edge("s", "say"), edge("a", "out")])
    assert set(refused(workflow, "tsql", tmp_path)) == {"d", "say"}


@pytest.mark.parametrize("language", EVERY)
def test_what_does_not_run_has_no_code(tmp_path, language):
    if language == "broom":  # its script fails at the same place, with the same message
        code = written(line(where("n", "nothing > 1")), language, tmp_path)
        with pytest.raises(ValueError, match="nothing"):
            coding.executed(code.code, tmp_path)
        return
    reasons = refused(line(where("n", "nothing > 1"), derived("d", x="loan_id")), language, tmp_path)
    assert "nothing" in reasons["n"] and "'n'" in reasons["d"]


@pytest.mark.parametrize("language", ["r", "tsql", "pandas", "polars"])
def test_a_partial_script_stops_where_it_cannot_go_on(tmp_path, language):
    nodes = [source("s", "loans"), where("a", "balance > 1"), where("b", "nothing > 1"), derived("c", x="loan_id"),
             output("Good"), output("Bad")]
    workflow = flow(nodes, [edge("s", "a"), edge("a", "Good"), edge("s", "b"), edge("b", "c"), edge("c", "Bad")])
    refused(workflow, language, tmp_path)
    code = written(workflow, language, tmp_path, strict=False)
    assert {problem.node for problem in code.problems} == {"b", "c"}
    stop = {"r": "stop(", "tsql": "THROW 50001"}.get(language, "raise ")
    assert stop in code.code and "'b'" in str(code.problems[0])
    first = next(span for span in code.spans if span.node == "b")
    assert stop in "\n".join(code.code.split("\n")[first.first - 1:first.last])
    if language in PYTHON:
        with pytest.raises(NotImplementedError, match="'b'"):
            coding.executed(code.code, tmp_path)


def test_a_table_that_changes_its_columns_with_the_branch_is_refused(tmp_path):
    from tests.workflow.branching import select

    workflow = flow([source("s", "loans"), if_("d"), derived("a", fee="balance * 2"), where("b", "balance > 1"),
                     select("x"), operation("c", "drop_duplicates"), output("out")],
                    [edge("s", "d"), branch("d", "true", "a"), branch("d", "false", "b"),
                     edge("a", "x", "inputs", order=0), edge("b", "x", "inputs", order=1), edge("x", "c"),
                     edge("c", "out")])
    assert "same columns" in refused(workflow, "r", tmp_path)["c"]
    assert written(workflow, "broom", tmp_path).code  # which does not need to know them


# -- errors that are not of the language ---------------------------------------------------------------------------

def test_what_could_not_run_has_the_same_error_as_the_run(tmp_path):
    workflow = line(where("n", "balance > low", low=param("low")), parameters=[declared("low")])
    for ask in (wf.run_workflow, wf.workflow_code):
        with pytest.raises(wf.WorkflowError) as caught:
            ask(workflow, inputs=inputs(tmp_path))
        assert caught.value.code == "missing_parameter", caught.value
    for ask in (wf.run_workflow, lambda flow_, **more: wf.workflow_code(flow_, "pandas", **more)):
        with pytest.raises(wf.WorkflowError) as caught:
            ask(line(where("n", "balance > 1")))
        assert (caught.value.code, caught.value.node_id) == ("unresolved_source", "s")


def test_there_is_no_such_language(tmp_path):
    with pytest.raises(ValueError, match="cobol"):
        written(line(where("n", "balance > 1")), "cobol", tmp_path)


def test_the_code_of_databroom_needs_no_data():
    code = wf.workflow_code(line(where("n", "balance > 1")), "python")
    assert "loans.parquet" in code.code and "loans.parquet" in " ".join(code.notes)


def test_the_code_of_databroom_imports_only_what_it_uses():
    assert "import datetime" not in wf.workflow_code(line(where("a", "balance > 1"))).code
    since = line(where("a", "opened > since", since=param("since")),
                 parameters=[declared("since", "date", default="2024-01-31")])
    assert "import datetime" in wf.workflow_code(since).code


def test_a_function_of_the_user_runs_only_with_permission(tmp_path):
    with pytest.raises(wf.WorkflowError):
        written(line(custom("mine")), "pandas", tmp_path)
    assert "def double" in written(line(custom("mine")), "broom", tmp_path).code  # it is written, and not run


# -- where each thing is -------------------------------------------------------------------------------------------

@pytest.mark.parametrize("language", EVERY)
def test_each_node_has_its_lines(tmp_path, language):
    workflow, options = asked("a_table_that_goes_to_several_nodes", tmp_path)
    code = code_of(workflow, language, options)
    lines, seen = code.code.split("\n"), 0
    for span in code.spans:
        assert span.first <= span.last and span.first > seen
        assert span.node in lines[span.first - 1], "it begins with the title of the node"
        seen = span.last
    nodes = [span.node for span in code.spans]
    outputs = {"Joined", "Totals", "All"}
    assert nodes == [node for node in code.order.nodes if language != "tsql" or node not in outputs]
    assert json.loads(json.dumps(code.to_dict()))["spans"][0] == {
        "node": "s", "inside": None, "first": code.spans[0].first, "last": code.spans[0].last}


def test_the_lines_inside_a_loop_say_which_one(tmp_path):
    workflow, options = asked("a_round_for_each_group", tmp_path)
    code = code_of(workflow, "pandas", options)
    whole = [span for span in code.spans if span.node == "f"]
    inner = {span.node: span for span in code.spans if span.inside == "f"}
    assert {"top", "t", "say"} <= set(inner)
    assert whole and all(any(span.first <= item.first and item.last <= span.last for span in whole)
                         for item in inner.values())
    assert "f" in code.variables and "top" not in code.variables  # what is inside is of each round


def test_each_output_says_its_variable(tmp_path):
    workflow, options = asked("names_that_the_script_cannot_use", tmp_path)
    for language in EVERY:
        code = code_of(workflow, language, options)
        names = [name for ports in code.variables.values() for name in ports.values()]
        folded = [name.lower() for name in names] if language == "tsql" else names
        assert len(set(folded)) == len(names) - (language == "tsql")  # an output is there its table
        assert max(map(len, names)) <= 83 and "ano" in "".join(names)
        assert language == "tsql" or "if" not in names
        assert language not in PYTHON or not {"class", "print", "list"} & set(names)
        assert language != "pandas" or not {"pd", "np"} & set(names)


@pytest.mark.parametrize("language", EVERY)
def test_the_same_workflow_gives_the_same_script(tmp_path, language):
    workflow, options = asked("a_table_that_goes_to_several_nodes", tmp_path)
    first, again = (code_of(workflow, language, options).code.split("\n")[4:] for _ in range(2))  # not the date
    assert first == again


def test_the_order_of_the_workflow_is_that_of_the_script(tmp_path):
    workflow, options = asked("a_table_that_goes_to_several_nodes", tmp_path)
    chosen = wf.with_export_order(workflow, "assisted", ["s2", "s", "low"])
    code = code_of(chosen, "pandas", options)
    assert code.order == wf.export_order(chosen) and [span.node for span in code.spans][:3] == ["s2", "s", "low"]
    coding.check_python(chosen, "pandas", options, tmp_path)


def test_what_was_written_next_to_a_node_is_a_comment(tmp_path):
    document = line(where("n", "balance > 1")).document
    document["presentation"] = {"annotations": [
        {"id": "a", "type": "note", "node": "n", "text": "Only the\nlarge ones"}]}
    for language, mark in (("broom", "#"), ("r", "#"), ("tsql", "--")):
        code = written(wf.parse_workflow(document), language, tmp_path)
        assert f"{mark} Only the\n{mark} large ones" in code.code


# -- parameters ----------------------------------------------------------------------------------------------------

@pytest.mark.parametrize("language", PYTHON)
def test_a_parameter_is_changed_in_one_place(tmp_path, language):
    """The script is good with another value of a parameter, and gives what the workflow gives with it."""
    parameters = [declared("low", default=60.0), declared("who", "string", default="SME")]
    workflow = line(where("n", "balance > low and segment == who", low=param("low"), who=param("who")),
                    bound(derived("d", x="balance / most"), most={"expression": "low * 2"}), parameters=parameters)
    code = written(workflow, language, tmp_path).code
    assert code.count("60.0") == 1 and code.count("'SME'") == 1
    changed = code.replace("low = 60.0", "low = 90.0").replace("who = 'SME'", "who = \"Retail\"")
    space, _ = coding.executed(changed, tmp_path)
    result = wf.run_workflow(workflow, inputs=inputs(tmp_path), parameters={"low": 90.0, "who": "Retail"},
                             engine="polars" if language == "polars" else "pandas")
    assert coding.normalize(space["out"]) == coding.normalize(result.data("out"))


def test_a_parameter_that_cannot_be_a_name_is_said(tmp_path):
    workflow = line(bound(operation("n", "remove_n_rows"), n=param("some")),
                    parameters=[declared("some", "integer", default=2)])
    for language in ("pandas", "r", "tsql"):
        code = written(workflow, language, tmp_path)
        assert "some" in code.code or any("'some'" in note or "'n'" in note for note in code.notes)


def test_a_value_of_the_data_is_never_written(tmp_path):
    """The script computes it: with other data it is another one."""
    workflow = flow([source("s", "loans"), value("top"), where("n", "balance == top", top=of("top")), output("out")],
                    [edge("s", "top"), edge("s", "n"), edge("n", "out")])
    for language in PYTHON:
        code = written(workflow, language, tmp_path).code
        assert "500" not in code
        coding.files(tmp_path, loans=coding.LOANS.replace("1,10,Retail,100.5", "1,10,Retail,9000"))
        space, _ = coding.executed(code, tmp_path)
        assert coding.normalize(space["out"])[1][0][0] == 1
        coding.files(tmp_path)


# -- what is different ---------------------------------------------------------------------------------------------

def test_what_the_script_does_in_another_way_is_in_its_notes(tmp_path):
    node = {**where("n", "balance > 1"), "on_error": {"retries": 2, "wait_seconds": 0}}
    document = line(node).document
    document["execution"] = {"error_policy": "fail_branch"}
    code = written(wf.parse_workflow(document), "python", tmp_path)
    assert any("does not try again" in note for note in code.notes)
    assert any("the script stops" in note for note in code.notes)
    text = " ".join(line_.lstrip("# ") for line_ in code.code.split("\n"))
    assert all(note in text for note in code.notes)  # and in the script
    assert [(note.code, note.values) for note in code.notes] == [("no_retry", {"node": "n"}), ("error_policy", {})]
    assert code.to_dict()["notes"][0] == {"code": "no_retry", "values": {"node": "n"}, "text": str(code.notes[0])}


def test_a_table_given_in_memory_is_read_from_a_file(tmp_path):
    table = pd.DataFrame({"loan_id": [1, 2], "balance": [5.0, 0.5]})
    code = wf.workflow_code(line(where("n", "balance > 1")), "pandas", inputs={"loans": table})
    assert "'loans.parquet'" in code.notes[0]
    assert code.notes[0].values == {"source": "loans", "file": "loans.parquet"}
    table.to_parquet(tmp_path / "loans.parquet")
    space, _ = coding.executed(code.code, tmp_path)
    assert space["out"]["loan_id"].tolist() == [1]


def test_the_tables_of_the_server(tmp_path):
    workflow = line(where("n", "balance > 1"))
    plain = written(workflow, "sql", tmp_path)
    assert "FROM [dbo].[loans];" in plain.code and any("[dbo].[loans]" in note for note in plain.notes)
    assert "(SELECT NULL)" in plain.code
    assert (plain.notes[0].code, plain.notes[0].values) == ("sql_table", {"source": "loans", "table": "[dbo].[loans]"})
    own = written(workflow, "sql", tmp_path, sql_tables={"loans": "[risk].[Loans]"}, sql_order_column="loan_id")
    assert "FROM [risk].[Loans];" in own.code and not own.notes and "(SELECT NULL)" not in own.code
    assert "ORDER BY [loan_id]" in own.code


def test_the_databroom_script_works_in_the_engine_that_is_asked(tmp_path):
    workflow = line(where("n", "balance > 1"))
    code = written(workflow, "broom", tmp_path, engine="polars")
    space, _ = coding.executed(code.code, tmp_path)
    assert type(space["out"]).__module__.startswith("polars")


def test_the_engine_by_default_is_that_of_a_workflow_that_sets_none(tmp_path):
    document = line(where("n", "balance > 1")).document
    for own, wanted in ((None, "polars"), ("pandas", "pandas")):
        document["execution"] = {} if own is None else {"engine": own}
        code = written(wf.parse_workflow(document), "broom", tmp_path, default_engine="polars")
        assert f"engine='{wanted}'" in code.code


@pytest.mark.parametrize("inside", [False, True])
def test_who_asks_for_the_code_can_give_it_up(tmp_path, inside):
    workflow = line(where("a", "balance > 1"), where("b", "balance > 2"))
    if inside:
        workflow = flow([source("s", "loans"), loop("l", *row(entry(), where("a", "balance > 1"), gives()))],
                        [edge("s", "l", "input")])
    asked_, total = [], []
    assert written(workflow, "pandas", tmp_path, cancel=lambda: bool(total.append(1))).code
    for number in range(1, len(total) + 1):  # at any moment, also when all is computed
        asked_.clear()
        with pytest.raises(wf.WorkflowError) as caught:
            written(workflow, "pandas", tmp_path, cancel=lambda: asked_.append(1) or len(asked_) == number)
        assert caught.value.code == "cancelled" and len(asked_) == number
    assert written(workflow, "python", tmp_path, cancel=lambda: True).code  # nothing is computed for it


# -- what it calls the nodes ---------------------------------------------------------------------------------------

AWKWARD = 'print "{x}" \\ it\'s\n # año'


def every_id(workflow):
    inside = [inner for node in workflow.nodes for inner in (node["config"].get("body") or {}).get("nodes", [])]
    return [node["id"] for node in (*workflow.nodes, *inside)]


@pytest.mark.parametrize("name", coding.cases_of("pandas"))
def test_whatever_the_nodes_are_called_the_script_does_the_same(tmp_path, name):
    workflow, options = asked(name, tmp_path)
    plain = code_of(workflow, "pandas", options)
    named = code_of(workflow, "pandas", {**options, "names": dict.fromkeys(every_id(workflow), AWKWARD)})
    one, _ = coding.executed(plain.code, tmp_path)
    other, _ = coding.executed(named.code, tmp_path)
    assert named.order == plain.order and [span.node for span in named.spans] == [span.node for span in plain.spans]
    assert all(title.startswith("print") for title in named.names.values())
    assert len(set(named.names.values())) == len(named.names)
    for node_id, ports in plain.variables.items():
        for port, variable in ports.items():
            had, has = one.get(variable), other.get(named.variables[node_id][port])
            assert (had is None) == (has is None)
            if hasattr(had, "columns"):
                assert coding.normalize(had) == coding.normalize(has)


@pytest.mark.parametrize("language", EVERY)
def test_a_node_is_called_as_its_label_or_as_who_asks_says(tmp_path, language):
    big = {**where("n_1", "balance > 1"), "label": "Large loans"}
    workflow = flow([source("s_0", "loans"), big, where("n_2", "balance > 2"), where("n_3", "balance > 3"),
                     output("out")], [edge("s_0", "n_1"), edge("n_1", "n_2"), edge("n_2", "n_3"), edge("n_3", "out")])
    code = written(workflow, language, tmp_path, names={"s_0": "Loans of today", "n_2": "filter_rows",
                                                        "n_3": "filter_rows"})
    assert code.names == {"s_0": "Loans of today", "n_1": "Large loans", "n_2": "filter_rows", "n_3": "filter_rows 2",
                          "out": "out"}
    mark = "--" if language == "tsql" else "#"
    for heading in ("Loans of today: source", "Large loans: filter_rows", "filter_rows", "filter_rows 2: filter_rows"):
        assert f"\n{mark} {heading}\n" in code.code
    called = [ports["result"].lstrip("#") for node_id, ports in code.variables.items() if node_id[-1] in "123"]
    assert called == ["large_loans", "filter_rows", "filter_rows_2"] and "n_1" not in code.code
    if language == "tsql":
        assert "FROM [dbo].[Loans of today];" in code.code
        own = written(workflow, "sql", tmp_path, names={"s_0": "Loans of today"}, sql_tables={"loans": "[Loans]"})
        assert "FROM [Loans];" in own.code
    else:
        titles = cells(code.notebook(), "markdown")
        assert "## `Large loans`: filter_rows" in titles and "## `filter_rows`" in titles
        assert not any("# Large loans" in cell for cell in cells(code.notebook()))


def test_what_the_script_says_of_a_node_has_its_name(tmp_path):
    node = {**where("n_1", "balance > 1"), "on_error": {"retries": 1}}
    code = written(line(node), "pandas", tmp_path, names={"n_1": "Large"})
    assert code.notes[0] == "'Large': the script does not try again when it fails"
    assert code.notes[0].values == {"node": "n_1"}
    failing = alone(loop("n_2", *row(entry(), where("n_3", "nothing > 1"), gives())))
    names = {"n_2": "By segment", "n_3": "Wrong"}
    problem, = [item for item in written(failing, "pandas", tmp_path, names=names, strict=False).problems
                if item.node == "n_2"]
    assert problem.inside is None and problem.reason.startswith("what it does with this data is not known: 'Wrong' "
                                                                "fails in the round 1")
    fine = alone(loop("n_2", *row(entry(), where("n_3", "balance > 1"), gives())))
    refusing = written(fine, "r", tmp_path, names=names, strict=False)
    assert "databroom: 'By segment': it is a loop" in refusing.code and "n_2" not in refusing.code


# -- rules and failures --------------------------------------------------------------------------------------------

@pytest.mark.parametrize("language", PYTHON)
def test_the_script_stops_when_the_workflow_would(tmp_path, language):
    rule = {"type": "table", "name": "Many", "expr": "n_rows > low", "severity": "critical"}
    checked = flow([source("s", "loans"), assert_("ok", rule, {"type": "unique", "columns": ["loan_id"]},
                                                  n_rows=measured("size", kind="integer"), low=param("low")),
                    output("out")], [edge("s", "ok"), edge("ok", "out", source_port="data")],
                   [declared("low", default=1.0)])
    code = written(checked, language, tmp_path).code
    coding.executed(code, tmp_path)
    with pytest.raises(ValueError, match="Many"):
        coding.executed(code.replace("low = 1.0", "low = 100.0"), tmp_path)
    coding.files(tmp_path, loans=coding.LOANS + "6,1,x,1,,\n")
    with pytest.raises(ValueError, match="unique_1"):
        coding.executed(code, tmp_path)


@pytest.mark.parametrize("language", PYTHON)
def test_a_value_that_is_not_there_stops_the_script(tmp_path, language):
    workflow = flow([source("s", "loans"), value("top"), where("n", "balance == top", top=of("top")), output("out")],
                    [edge("s", "top"), edge("s", "n"), edge("n", "out")])
    code = written(workflow, language, tmp_path).code
    coding.files(tmp_path, loans="loan_id,balance\n1,\n2,\n")
    with pytest.raises(ValueError, match="no value"):
        coding.executed(code, tmp_path)


# -- notebooks -----------------------------------------------------------------------------------------------------

def cells(notebook, kind="code"):
    return ["".join(cell["source"]) for cell in json.loads(notebook)["cells"] if cell["cell_type"] == kind]


@pytest.mark.parametrize("language", PYTHON)
@pytest.mark.parametrize("name", ["a_table_that_goes_to_several_nodes", "a_decision_inside_another",
                                  "a_branch_inside_a_loop", "a_function_of_the_user"])
def test_a_notebook_does_the_same_cell_by_cell(tmp_path, language, name):
    workflow, options = asked(name, tmp_path)
    code = code_of(workflow, language, options)
    found = cells(code.notebook())
    space, _ = coding.executed("\n\n".join(found), tmp_path)
    whole, _ = coding.executed(code.code, tmp_path)
    for name in (name for ports in code.variables.values() for name in ports.values()):
        one, other = space.get(name), whole.get(name)
        assert (one is None) == (other is None)
        if one is not None and hasattr(one, "columns"):
            assert coding.normalize(one) == coding.normalize(other)
    for number, cell in enumerate(found):
        compile(cell, f"cell {number}", "exec")  # each one can be run by itself, after those before it


def test_a_notebook_says_what_each_cell_is(tmp_path):
    workflow, options = asked("a_decision_inside_another", tmp_path)
    code = code_of(workflow, "pandas", options)
    notebook = json.loads(code.notebook("My loans"))
    titles = cells(code.notebook("My loans"), "markdown")
    assert titles[0].startswith("# My loans\n") and "## `s`: source" in titles and titles[-1] == "## Results"
    assert "## `d`: if" in titles and any(title.count("`") > 2 for title in titles)  # the nodes of a block, together
    assert notebook["metadata"]["kernelspec"]["name"] == "python3" and notebook["nbformat"] == 4
    assert len({cell["id"] for cell in notebook["cells"]}) == len(notebook["cells"])
    r = json.loads(code_of(workflow, "r", options).notebook())
    assert r["metadata"]["kernelspec"]["name"] == "ir"
    with pytest.raises(ValueError, match="SQL Server"):
        written(line(where("n", "balance > 1")), "sql", tmp_path).notebook()


def test_the_macro_and_its_values_are_in_the_script(tmp_path):
    code = written(line(macro("m", condition="balance > 150")), "pandas", tmp_path)
    assert "150" in code.code and "m: macro tidy" in code.code
