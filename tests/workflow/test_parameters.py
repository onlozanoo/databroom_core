"""Parameters of a workflow: values of a fixed type that come from the run, the workflow, the project or the computer,
the nearest first, and go into the nodes that say so. A value is never read as an expression."""

import copy

import pytest

from databroom import workflow as wf
from tests.workflow.bound import bound, declared, filtered, given, node_of, over, param, with_parameters
from tests.workflow.graphs import codes, concat, edge, flow, join, operation, output, source
from tests.workflow.graphs_own import TIDY, custom, macro, pipeline, subpipeline
from tests.workflow.runs import chain, loans, records, statuses


def refused(tmp_path, workflow, **options):
    with pytest.raises(wf.WorkflowError) as error:
        wf.run_workflow(workflow, inputs=loans(tmp_path), **options)
    return error.value.code


# -- the format ---------------------------------------------------------------------------------------------------

@pytest.mark.parametrize("parameter, code", [
    (declared("p", min="1"), "incompatible_type"), (declared("p", min=5, max=1), "invalid_value"),
    (declared("p", "integer", max=1.5), "incompatible_type"), (declared("p", "string", min=1), "invalid_format"),
    (declared("p", "bool", choices=[True]), "invalid_format"), (declared("p", choices=[]), "invalid_format"),
    (declared("p", choices=[1, "2"]), "incompatible_type"), (declared("p", choices=5), "invalid_format"),
    (declared("p", default=5, max=1), "invalid_value"), (declared("p", default=3, choices=[1, 2]), "invalid_value"),
    (declared("p", "date", min="2024-13-01"), "incompatible_type"), (declared("p", locked=1), "invalid_format"),
    (declared("p", description=3), "invalid_format"),
])
def test_a_wrong_declaration_is_not_read(parameter, code):
    with pytest.raises(wf.WorkflowError) as error:
        filtered(parameter)
    assert error.value.code == code


@pytest.mark.parametrize("parameter", [
    declared("p", min=0, max=10, default=10), declared("p", "integer", choices=[1, 2], default=2, locked=True),
    declared("p", "date", min="2024-01-01", default="2024-01-01", description="From"),
    declared("p", "string", choices=["a", "b"], nullable=True, default=None),
])
def test_a_right_declaration_is_kept_as_it_is(tmp_path, parameter):
    jsonschema = pytest.importorskip("jsonschema")
    workflow = with_parameters(chain(), parameter)
    assert workflow.parameters == [parameter]
    wf.save_workflow(workflow, tmp_path / "w.json")
    assert wf.load_workflow(tmp_path / "w.json") == workflow
    jsonschema.validate(workflow.document, wf.workflow_schema())


@pytest.mark.parametrize("source_", [
    "min_balance", {}, {"parameter": ""}, {"parameter": 3}, {"expression": ""}, {"node": ""},
    {"node": "a", "port": 3}, {"parameter": "a", "value": 1}, {"value": [1]}, {"value": {"expr": "1"}},
    {"value": 1, "type": "string"}, {"value": 1, "type": "number"},
])
def test_a_binding_that_says_nothing_is_not_read(source_):
    with pytest.raises(wf.WorkflowError) as error:
        filtered(node=over(min_balance=source_))
    assert error.value.code in ("invalid_format", "incompatible_type") and error.value.node_id == "n"


def test_the_schema_describes_the_bindings():
    jsonschema = pytest.importorskip("jsonschema")
    document = filtered(declared("min_balance")).document
    for source_ in ({"value": 3}, {"value": "2024-01-01", "type": "date"}, {"node": "a"}, {"expression": "a + 1"}):
        document["definition"]["nodes"][1]["bindings"] = {"min_balance": source_}
        jsonschema.validate(document, wf.workflow_schema())
    document["definition"]["nodes"][1]["bindings"] = {"min_balance": "a"}
    with pytest.raises(jsonschema.ValidationError):
        jsonschema.validate(document, wf.workflow_schema())


# -- where a value comes from -------------------------------------------------------------------------------------

@pytest.mark.parametrize("run, own, project, computer, expected, level", [
    (250, 150, 50, 0, [3], "run"),
    (None, 150, 50, 0, [2, 3], "workflow"),
    (None, None, 50, 250, [1, 2, 3], "project"),
    (None, None, None, 250, [3], "global"),
])
def test_the_nearest_value_is_used(tmp_path, run, own, project, computer, expected, level):
    def declaration(value):
        return declared("min_balance", **({} if value is None else {"default": value}))

    workflow = filtered(declaration(own))
    before = copy.deepcopy(workflow.document)
    outer = {"project_parameters": [declaration(project), declared("other", "string", default="x")],
             "global_parameters": [declaration(computer)]}
    kept = copy.deepcopy(outer)
    options = {**outer, **({} if run is None else {"parameters": {"min_balance": run}})}
    assert given(tmp_path, workflow, **options) == expected
    result = wf.run_workflow(workflow, inputs=loans(tmp_path), **options)
    used = next(value for value in (run, own, project, computer) if value is not None)
    assert result.parameters == [{"id": "min_balance", "type": "float", "value": used, "level": level}]
    assert result.nodes["n"].values == {"min_balance": used} and result.nodes["s"].values == {}
    assert result.to_dict()["parameters"] == result.parameters
    assert result.to_dict()["nodes"][1]["values"] == {"min_balance": used}
    assert workflow.document == before and outer == kept  # nothing given is changed


def test_a_workflow_only_uses_what_it_declares(tmp_path):
    outer = [declared("min_balance", default=150)]
    assert codes(filtered()) == [("unknown_parameter", "n")]
    assert refused(tmp_path, filtered(), project_parameters=outer) == "unknown_parameter"
    assert refused(tmp_path, chain(), parameters={"min_balance": 3}) == "unknown_parameter"


@pytest.mark.parametrize("own, outer, code", [
    (declared("min_balance"), declared("min_balance", "integer", default=150), None),
    (declared("min_balance", "integer"), declared("min_balance", default=150), "incompatible_type"),
    (declared("min_balance"), declared("min_balance", "string", default="150"), "incompatible_type"),
    (declared("min_balance", max=100), declared("min_balance", default=150), "invalid_value"),
    (declared("min_balance", choices=[1, 2]), declared("min_balance", default=150), "invalid_value"),
    (declared("min_balance"), declared("min_balance", nullable=True, default=None), "incompatible_type"),
    # its own value is nearer, so what is outside does not matter
    (declared("min_balance", default=150), declared("min_balance", "string", default="x"), None),
])
def test_a_value_from_outside_has_to_be_what_the_workflow_declares(tmp_path, own, outer, code):
    if code is None:
        assert given(tmp_path, filtered(own), project_parameters=[outer]) == [2, 3]
    else:
        assert refused(tmp_path, filtered(own), project_parameters=[outer]) == code


@pytest.mark.parametrize("own, value, code", [
    (declared("min_balance"), "150", "incompatible_type"), (declared("min_balance"), True, "incompatible_type"),
    (declared("min_balance"), None, "incompatible_type"), (declared("min_balance"), float("nan"), "incompatible_type"),
    (declared("min_balance", "integer"), 1.5, "incompatible_type"),
    (declared("min_balance", min=0), -1, "invalid_value"), (declared("min_balance", choices=[1]), 2, "invalid_value"),
    (declared("min_balance", locked=True, default=1), 2, "locked_parameter"),
])
def test_a_value_for_one_run_has_to_be_allowed(tmp_path, own, value, code):
    assert refused(tmp_path, filtered(own), parameters={"min_balance": value}) == code


def test_a_wrong_list_of_outside_is_refused(tmp_path):
    twice = [declared("a", default=1), declared("a", default=2)]
    assert refused(tmp_path, chain(), project_parameters=twice) == "duplicate_id"
    assert refused(tmp_path, chain(), global_parameters=[declared("a", default="1")]) == "incompatible_type"


def test_a_parameter_without_a_value_stops_only_what_uses_it(tmp_path):
    nodes = [source("s", "loans"), over(), output("out"), operation("other"), output("rest")]
    edges = [edge("s", "n"), edge("n", "out"), edge("s", "other"), edge("other", "rest")]
    workflow = flow(nodes, edges, [declared("min_balance")])
    assert codes(workflow) == []  # as a source that nobody gave: it is said when it runs
    ran = []
    with pytest.raises(wf.WorkflowError) as error:
        wf.run_workflow(workflow, inputs=loans(tmp_path), progress=lambda *said: ran.append(said))
    assert (error.value.code, error.value.node_id, ran) == ("missing_parameter", "n", [])
    assert "min_balance" in error.value.message
    result = wf.run_workflow(workflow, inputs=loans(tmp_path), scope="until", targets=["rest"])
    assert result.status == "success"
    assert result.parameters == [{"id": "min_balance", "type": "float", "value": None, "level": None}]


def test_without_a_value_it_is_null_when_it_can_be(tmp_path):
    node = over("balance > coalesce(min_balance, 250)")
    assert given(tmp_path, filtered(declared("min_balance", nullable=True), node=node)) == [3]
    needed = filtered(declared("min_balance", nullable=True, required=True), node=node)
    assert refused(tmp_path, needed) == "missing_parameter"
    assert given(tmp_path, needed, parameters={"min_balance": None}) == [3]


# -- what it can go into ------------------------------------------------------------------------------------------

LITERAL = {"float": 1.5, "integer": 2, "string": "loan_id", "bool": True, "date": "2024-01-31"}


@pytest.mark.parametrize("node, target, accepted", [
    (operation("n", "sort_rows"), "by", ("list<string>",)),
    (operation("n", "sort_rows", by=["loan_id"]), "nulls_last", ("bool",)),
    (operation("n", "math_transform", column="balance", function="round"), "digits", ("integer",)),
    (operation("n", "ratio", numerator="balance", denominator=2, alias="r"), "scale", ("float", "integer")),
    (operation("n", "ratio", numerator="balance", alias="r"), "denominator", tuple(LITERAL)),
    (operation("n", "ratio", numerator="balance", denominator=2), "alias", ("string",)),
    (operation("n", "flag", where="balance > 1"), "alias", ("string",)),
    (operation("n", "math_transform", function="abs"), "column", ("string",)),
    (operation("n", "filter_rows"), "where", ()),
    (operation("n", "derive"), "expressions", ()),
    (operation("n", "handle_missing", strategy="value"), "value", ("float", "integer", "string", "bool")),
])
def test_each_place_takes_its_types(node, target, accepted):
    for kind, literal in LITERAL.items():
        workflow = with_parameters(chain(bound(node, **{target: param("p")})), declared("p", kind, default=literal))
        found = codes(workflow)
        if kind in accepted:
            assert found == [], (kind, [problem.message for problem in wf.check_graph(workflow)])
        else:
            assert ("incompatible_type" if accepted else "invalid_config", "n") in found, kind


def test_a_value_goes_into_a_parameter_of_the_operation(tmp_path):
    node = bound(operation("n", "ratio", numerator="balance", denominator=10), alias=param("name"), scale=param("by"))
    workflow = with_parameters(chain(node), declared("name", "string", default="tenth"), declared("by", default=2))
    assert given(tmp_path, workflow, "tenth") == [20, 40, 60]
    assert given(tmp_path, workflow, "other", parameters={"name": "other", "by": 1}) == [10, 20, 30]


def test_a_value_the_operation_does_not_take_is_said_before_running(tmp_path):
    node = bound(operation("n", "ratio", numerator="balance", denominator=10, alias="r"), zero_division=param("how"))
    assert codes(with_parameters(chain(node), declared("how", "string", default="null"))) == []
    wrong = with_parameters(chain(node), declared("how", "string", default="never"))
    assert codes(wrong) == [("invalid_config", "n")] and refused(tmp_path, wrong) == "invalid_config"


@pytest.mark.parametrize("node", [
    bound(operation("n", "ratio", numerator="balance", denominator=10, alias="r", scale=2), scale=param("p")),
    over("balance > 10", other=param("p")),                  # nothing uses that name
    over("balance > `p`", p=param("p")),                     # that is a column
    bound(join("n"), other=param("p")),                      # a dataset comes from a connection
    bound(subpipeline("n", pipeline(("filter_rows", {"where": "balance > 1"}))), p=param("p")),
    bound(custom("n", factor=3), factor=param("p")),
])
def test_a_binding_that_has_no_place_is_a_problem(node):
    workflow = with_parameters(chain(node), declared("p", default=1))
    assert ("invalid_config", "n") in codes(workflow)


def test_sources_and_outputs_take_no_values():
    nodes = [bound(source("s"), source=param("p")), bound(output("o"), name=param("p"))]
    assert codes(flow(nodes, [edge("s", "o")], [declared("p", "string", default="x")])) == [
        ("invalid_config", "s"), ("invalid_config", "o")]


@pytest.mark.parametrize("engine", ["pandas", "polars"])
@pytest.mark.parametrize("node, column, expected", [
    (operation("n", "filter_rows",
               where={"all": [{"column": "loan_id", "op": ">", "value": 1}, {"expr": "balance < p"}]}), "loan_id", [2]),
    (operation("n", "derive", expressions={"x": "balance / p", "y": "x + p"}), "y", [250.4, 250.8, 251.2]),
    (operation("n", "case_when", alias="x", rules=[{"when": "balance > p", "then": {"expr": "p + 1"}}], default=0), "x",
     [0, 0, 251]),
    (operation("n", "flag", alias="x", where="balance > p", true_value={"expr": "p * 2"}), "x", [0, 0, 500]),
    (operation("n", "validate", "validation", checks=[{"type": "rule", "name": "r", "expr": "balance > p"}]), "chk_r",
     [False, False, True]),
    (operation("n", "validate", "validation",
               checks=[{"type": "range", "name": "r", "column": "balance", "min": {"expr": "p"}}]), "chk_r",
     [False, False, True]),
    (subpipeline("n", pipeline(("filter_rows", {"where": "balance > 100"}), ("derive", {"expressions": {"x": "p"}}))),
     "x", [250, 250]),
    (macro("n", condition="balance > p"), "loan_id", [3]),
])
def test_a_value_goes_into_the_expressions_of_a_node(tmp_path, node, column, expected, engine):
    workflow = with_parameters(chain(bound(node, p=param("p"))), declared("p", default=250))
    result = wf.run_workflow(workflow, inputs=loans(tmp_path), engine=engine)
    assert result.status == "success", result.nodes["n"].message
    assert [row[0] for row in records(result.data("out"), column)] == pytest.approx(expected)


def test_a_field_of_a_function_takes_a_value(tmp_path):
    from databroom.core import custom as own_code

    workflow = with_parameters(chain(bound(custom("n"), factor=param("times"))),
                               declared("times", "integer", default=3))
    with own_code.trusted():
        assert given(tmp_path, workflow, "balance") == [300, 600, 900]
        assert given(tmp_path, workflow, "balance", parameters={"times": 5}) == [500, 1000, 1500]


def test_a_column_with_the_same_name_is_written_as_a_column(tmp_path):
    workflow = filtered(declared("balance", default=150), node=over("`balance` > balance", balance=param("balance")))
    assert given(tmp_path, workflow) == [2, 3]


def test_the_name_in_the_node_can_be_another(tmp_path):
    node = over("balance > low and balance < high", low=param("Lowest balance"), high={"value": 300})
    assert given(tmp_path, filtered(declared("Lowest balance", default=100), node=node)) == [2]


@pytest.mark.parametrize("kind, literal, text, expected", [
    ("integer", 2, "loan_id >= p", [2, 3]), ("string", "2", "p == '2'", [1, 2, 3]),
    ("bool", False, "p or loan_id == 1", [1]), ("date", "2024-02-29", "p == date('2024-02-29') and loan_id > 2", [3]),
    ("float", 2, "loan_id / p > 1", [3]),
])
def test_every_type_goes_into_an_expression(tmp_path, kind, literal, text, expected):
    workflow = filtered(declared("p", kind, default=literal), node=over(text, p=param("p")))
    assert given(tmp_path, workflow) == expected == given(tmp_path, workflow, engine="polars")


# -- nothing is read as an expression -----------------------------------------------------------------------------

@pytest.mark.parametrize("text", ["x' or True or 'x", "1) or (True", "`balance`", "__import__('os').getcwd()",
                                  "balance"])
def test_a_text_is_only_a_text(tmp_path, text):
    node = bound(operation("n", "derive", expressions={"x": "p", "y": "contains(p, 'zz') or balance < 0"}),
                 p=param("p"))
    workflow = with_parameters(chain(node), declared("p", "string", default="a"))
    result = wf.run_workflow(workflow, inputs=loans(tmp_path), parameters={"p": text})
    assert result.status == "success", result.nodes["n"].message
    assert set(result.data("out")["x"]) == {text} and not result.data("out")["y"].any()


def test_a_whole_condition_cannot_come_from_a_parameter():
    node = bound(operation("n", "filter_rows"), where=param("p"))
    problems = wf.check_graph(with_parameters(chain(node), declared("p", "string", default="balance > 0")))
    assert [problem.code for problem in problems] == ["invalid_config"] and "'where'" in problems[0].message


# -- constants and expressions ------------------------------------------------------------------------------------

@pytest.mark.parametrize("text, expected", [
    ("low * 2", 200), ("low + rate * 100", 150), ("if_else(low > 50, 250, 0)", 250), ("least(low, 5) ** 2", 25),
    ("7 // 2", 3), ("days_between(date('2024-01-01'), until)", 60),
])
@pytest.mark.parametrize("engine", ["pandas", "polars"])
def test_an_expression_of_parameters(tmp_path, text, expected, engine):
    parameters = [declared("low", "integer", default=100), declared("rate", default=0.5),
                  declared("until", "date", default="2024-03-01")]
    result = wf.run_workflow(filtered(*parameters, node=over(min_balance={"expression": text})),
                             inputs=loans(tmp_path), engine=engine)
    assert result.nodes["n"].values == {"min_balance": expected}


@pytest.mark.parametrize("text, code", [
    ("nope * 2", "unknown_parameter"), ("`low` * 2", "invalid_config"), ("low *", "invalid_config"),
    ("low.real", "invalid_config"), ("open('x')", "invalid_config"), ("low / 0", "invalid_value"),
    ("upper(low)", "invalid_value"), ("low > 1", "incompatible_type"), ("[low]", "invalid_config"),
    ("10.0 ** 400", "invalid_value"), ("low / 3", "incompatible_type"),
])
def test_an_expression_that_gives_no_value(tmp_path, text, code):
    node = bound(operation("n", "math_transform", column="balance", function="round"), digits={"expression": text})
    workflow = with_parameters(chain(node), declared("low", "integer", default=4))
    assert codes(workflow) == [(code, "n")] and refused(tmp_path, workflow) == code


def test_a_whole_number_that_was_computed_is_an_integer(tmp_path):
    node = bound(operation("n", "math_transform", column="balance", function="round"), digits={"expression": "low / 2"})
    workflow = with_parameters(chain(node), declared("low", "integer", default=4))
    result = wf.run_workflow(workflow, inputs=loans(tmp_path))
    assert result.nodes["n"].values == {"digits": 2} and isinstance(result.nodes["n"].values["digits"], int)


def test_an_expression_waits_for_the_value_of_its_parameters(tmp_path):
    workflow = filtered(declared("low"), node=over(min_balance={"expression": "low * 2"}))
    assert codes(workflow) == [] and refused(tmp_path, workflow) == "missing_parameter"
    assert given(tmp_path, workflow, parameters={"low": 100}) == [3]


def test_a_constant_has_the_type_it_is_written_with(tmp_path):
    node = over("balance > a and b == date('2024-01-01') and c", a={"value": 100},
                b={"value": "2024-01-01", "type": "date"}, c={"value": True})
    assert given(tmp_path, filtered(node=node)) == [2, 3]


# -- what changes, and what does not ------------------------------------------------------------------------------

def test_resolving_puts_the_values_in_their_place():
    workflow = filtered(declared("min_balance"), declared("other", default=1))
    resolved = wf.resolve_parameters(workflow, project_parameters=[declared("min_balance", default=7)])
    assert node_of(resolved)["config"]["kwargs"] == {"where": "balance > (7.0)"}
    assert not node_of(resolved).get("bindings")
    assert resolved.parameters == [declared("min_balance", default=7), declared("other", default=1)]
    assert "default" not in workflow.parameters[0]
    assert wf.resolve_parameters(workflow) == workflow  # nobody gives it: it stays as it was
    assert wf.resolve_parameters(chain()) == chain()


def test_what_each_parameter_is_worth():
    workflow = filtered(declared("min_balance", max=5), declared("b", "string"), declared("c", nullable=True),
                        declared("d", default=1))
    found = {item.id: item for item in wf.parameter_values(
        workflow, project_parameters=[declared("min_balance", default=7)], parameters={"d": 3})}
    assert (found["min_balance"].code, found["min_balance"].level) == ("invalid_value", "project")
    assert (found["b"].code, found["b"].level) == ("missing_parameter", None)
    assert (found["c"].code, found["c"].value, found["c"].level) == (None, None, None)
    assert (found["d"].code, found["d"].value, found["d"].level) == (None, 3, "run")


def test_only_what_uses_a_parameter_is_computed_again(tmp_path):
    from tests.workflow.test_cache import computed

    nodes = [source("s", "loans"), over(), operation("other", "filter_rows", where="balance > 1"), concat("both"),
             output("out")]
    edges = [edge("s", "n"), edge("s", "other"), edge("n", "both", "inputs", order=0),
             edge("other", "both", "inputs", order=1), edge("both", "out")]
    workflow = flow(nodes, edges, [declared("min_balance", default=150), declared("unused", default=1)])
    cache = wf.MemoryCache()

    def ran(flow_=workflow, **options):
        return computed(wf.run_workflow(flow_, inputs=loans(tmp_path), cache=cache, **options))

    assert ran() == ["both", "n", "other", "s"] and ran() == []
    assert ran(parameters={"min_balance": 50}) == ["both", "n"] and ran() == []
    assert ran(with_parameters(workflow, declared("min_balance", default=150, description="Lowest"),
                               declared("unused", default=2))) == []
    # another type is another value: the ones that use it are checked and computed again
    assert ran(with_parameters(workflow, declared("min_balance", "integer", default=150))) == ["both", "n"]

    def old(parameters):
        now, then = wf.node_digests(with_parameters(workflow, *parameters)), wf.node_digests(workflow)
        return sorted(node_id for node_id in now if now[node_id] != then[node_id])

    assert old([declared("min_balance", default=50), declared("unused", default=1)]) == ["both", "n", "out"]
    assert old([declared("min_balance", default=150, description="x"), declared("unused", default=9)]) == []
    assert old([declared("min_balance")]) == ["both", "n", "out"]


def test_the_digest_says_what_a_workflow_computes():
    one = filtered(declared("min_balance", default=1))
    assert wf.semantic_digest(one) == wf.semantic_digest(filtered(declared("min_balance", default=1, description="x")))
    assert wf.semantic_digest(one) != wf.semantic_digest(filtered(declared("min_balance", default=2)))


def test_a_snapshot_is_old_when_the_parameter_changes(tmp_path):
    workflow, inputs = filtered(declared("min_balance", default=150)), loans(tmp_path)

    def frozen(**options):
        result = wf.run_workflow(workflow, inputs=inputs, **options)
        return wf.set_snapshot(workflow, "n", wf.take_snapshot(result, "n", tmp_path / "kept"))

    def outdated(flow_, **options):
        return wf.snapshot_states(flow_, inputs=inputs, **options)["n"].outdated

    assert outdated(frozen()) is False
    assert outdated(with_parameters(frozen(), declared("min_balance", default=50))) is True
    assert outdated(frozen(parameters={"min_balance": 50})) is True  # the workflow would give something else
    # what gives its snapshot needs no value
    assert given(tmp_path, with_parameters(frozen(), declared("min_balance"))) == [2, 3]


def test_a_node_with_bindings_stays_outside_a_subpipeline():
    workflow = with_parameters(chain(over(), operation("m")), declared("min_balance", default=1))
    with pytest.raises(wf.WorkflowError) as error:
        wf.collapse_to_subpipeline(workflow, ["n", "m"])
    assert (error.value.code, error.value.node_id) == ("bound_values", "n")


def test_another_version_of_a_component_drops_the_bindings_it_has_no_place_for():
    node = bound(macro("n"), condition=param("text"), other=param("text"))
    node["bindings"] = {"low": param("low")}
    node["config"]["kwargs"]["params"] = {"condition": "balance > low"}
    workflow = with_parameters(chain(node), declared("low", default=1))
    assert codes(workflow) == []
    fieldless = {"operation": "macro", "kwargs": {"definition": {**TIDY, "fields": []}}}
    changed = wf.use_component(workflow, "n", fieldless)
    assert not node_of(changed).get("bindings") and codes(changed) == []
    same = wf.use_component(workflow, "n", {"operation": "macro", "kwargs": {"definition": TIDY}})
    assert node_of(same)["bindings"] == {"low": param("low")}


def test_a_preview_uses_them_too(tmp_path):
    result = wf.run_workflow(filtered(declared("min_balance", default=50)), inputs=loans(tmp_path), mode="preview",
                             sample_rows=2, parameters={"min_balance": 150})
    assert statuses(result)["out"] == "success" and result.nodes["out"].rows == 1


def pinned(content_, **bindings):
    """A pinned pipeline whose steps use the name "low"."""
    node = bound(subpipeline("n", content_), **(bindings or {"low": param("low")}))
    return wf.use_component(with_parameters(chain(node), declared("low", default=150)), "n", {"pipeline": content_},
                            component_id="pl_1", name="Large loans")


def test_a_pinned_component_takes_values_and_is_still_that_version(tmp_path):
    steps = pipeline(("filter_rows", {"where": "balance > low"}))
    workflow = pinned(steps)
    digest = wf.component_digest({"pipeline": steps})
    assert codes(workflow) == [] and given(tmp_path, workflow) == [2, 3]
    result = wf.run_workflow(workflow, inputs=loans(tmp_path), parameters={"low": 250})
    assert result.nodes["n"].component["digest"] == digest and result.nodes["n"].values == {"low": 250}
    document = workflow.document
    document["definition"]["nodes"][1]["config"]["pipeline"]["steps"][0]["kwargs"]["where"] = "balance >= low"
    other = wf.parse_workflow(document)  # what it carries is not the version it says, whatever the values are
    assert codes(other) == [("component_changed", "n")] and refused(tmp_path, other) == "component_changed"


def test_a_component_that_is_followed_takes_values_too(tmp_path):
    first = {"pipeline": pipeline(("filter_rows", {"where": "balance > low"}))}
    latest = {"pipeline": pipeline(("filter_rows", {"where": "balance < low"}))}
    without = {"pipeline": pipeline(("filter_rows", {"where": "balance < 0"}))}
    workflow = wf.use_component(pinned(first["pipeline"]), "n", first, component_id="pl_1", mode="live")
    assert node_of(workflow)["bindings"] == {"low": param("low")}
    assert given(tmp_path, workflow, components={"pl_1": latest}) == [1]
    assert refused(tmp_path, workflow, components={"pl_1": without}) == "invalid_config"  # nothing uses it now
    assert not node_of(wf.use_component(workflow, "n", without, component_id="pl_1", mode="live")).get("bindings")


def test_what_a_node_can_be_given():
    found = wf.node_bindings(operation("n", "ratio", numerator={"expr": "balance * rate"}, denominator=2, alias="r"))
    types = {item["name"]: item["types"] for item in found["params"]}
    assert types["scale"] == ["float", "integer"] and types["alias"] == ["string"] and "date" in types["numerator"]
    assert found["names"] == ["balance", "rate"]
    assert "where" not in {item["name"] for item in wf.node_bindings(over())["params"]}
    assert wf.node_bindings(subpipeline("n", pipeline(("filter_rows", {"where": "a > b"})))) == {
        "params": [], "names": ["a", "b"]}
    assert wf.node_bindings(custom("n"))["params"] == [{"name": "factor", "types": ["integer"]}]
    for node in (source("s"), output("o"), operation("n", "nothing")):
        assert wf.node_bindings(node) == {"params": [], "names": []}


@pytest.mark.parametrize("text", ["add_days(d, p) > d", "contains(t, p)", "format_date(d, p) == t", "matches(t, p)",
                                  "t in [p, 'a']", "col(p) > 1", "d > date(p)"])
def test_a_name_can_be_where_only_a_literal_is_taken(text):
    """Also before its value is known."""
    kind = "integer" if "add_days" in text else "string"
    for more in ({}, {"default": 3 if kind == "integer" else ("%Y" if "format" in text else "2024-01-01")}):
        workflow = filtered(declared("p", kind, **more), node=over(text, p=param("p")))
        assert codes(workflow) == [], text
    pending = filtered(declared("p", kind), node=over(text, p={"expression": "p"}))
    assert codes(pending) == [] and wf.node_ports(node_of(pending))["inputs"][0]["name"] == "input"
