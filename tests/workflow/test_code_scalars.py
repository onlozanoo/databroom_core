"""Expressions made of values, and not of columns, written in each language: the ones of Python give what the workflow
gives, whatever is missing, or stop."""

import ast
import datetime
import itertools

import pytest

from databroom.core.expr import parse_expression
from databroom.generators.emitters import Unsupported
from databroom.workflow.decisions import evaluate
from databroom.workflow.scalars import may_give_nothing, python_literal, python_scalar, r_scalar, tsql_scalar

NAMES = {"n": "integer", "x": "float", "t": "string", "ok": "bool", "d": "date"}
GIVEN = {"n": [0, 7, None], "x": [-2.5, 3.0, None], "t": ["ab", "it's", None], "ok": [True, False, None],
         "d": ["2024-02-29", None]}
EXPRESSIONS = [
    "n > 2", "n > 2 and x < 5", "n > 2 or x < 5", "not (n > 2)", "is_null(n)", "not is_null(n) and n > 2",
    "is_null(x) or x > 1", "coalesce(n, 3) > 2", "coalesce(x, n, 1) * 2", "n + x * 2 - 1", "-n", "(n + 1) / 2",
    "n // 2", "n % 3", "-7 // 2 + n", "abs(x)", "floor(x)", "ceil(x)", "n ** 2", "between(n, 0, 7)", "n in [0, 1, 2]",
    "t in ['ab', 'c']", "n not in [7]", "t == 'it\\'s'", "t != 'ab'", "t < 'b'", "upper(t)", "concat(t, '!')",
    "length(t)", "contains(t, 'b')", "startswith(t, 'a')", "endswith(t, 's')", "strip(t)", "lower(upper(t))",
    "if_else(n > 2, 'yes', 'no')", "if_else(is_null(x), 0, x)", "least(n, 3)", "greatest(n, 3)", "clip(n, 1, 5)",
    "d > date('2024-01-01')", "year(d)", "month(d) * 100 + day(d)", "quarter(d)", "add_days(d, 1)",
    "days_between(d, date('2024-03-10'))", "ok", "ok and n > 2", "not ok", "ok == True", "(n > 2) == ok",
]


def value_of(name, value):
    return datetime.date.fromisoformat(value) if name == "d" and value else value


def same(one, other):
    other = other.date() if hasattr(other, "date") else other.item() if hasattr(other, "item") else other
    if isinstance(one, float) or isinstance(other, float):
        return one is not None and other is not None and float(one) == pytest.approx(float(other))
    return one == other and type(one) is type(other)


@pytest.mark.parametrize("text", EXPRESSIONS)
def test_python_gives_what_the_workflow_gives(text):
    node = parse_expression(text)
    used = [name for name in NAMES if name in {item.id for item in ast.walk(ast.parse(text)) if isinstance(
        item, ast.Name)}]
    compared = 0
    for values in itertools.product(*(GIVEN[name] for name in used)):
        given = dict(zip(used, values))
        try:
            code = python_scalar(node, {name: name for name in used}, {name for name in used if given[name] is None})
        except Unsupported:  # it says so, and gives nothing that may be wrong
            assert None in values
            continue
        expected = evaluate(node, {name: (NAMES[name], value) for name, value in given.items()})
        if any(given[name] is None for name in code.needed):  # the script stops, and the workflow cannot tell
            assert expected is None, given
            continue
        space = {"datetime": datetime, **{name: value_of(name, value) for name, value in given.items()}}
        found = eval(code.code, space)  # the code under test
        assert same(found, expected), f"{given}: {code.code} is {found!r}, and not {expected!r}"
        compared += 1
    assert compared


def test_what_may_be_missing_has_to_be_asked_for_where_it_changes_the_result():
    lacks = {"n", "x"}
    names = {"n": "n", "x": "x"}
    assert python_scalar(parse_expression("n + x"), names, lacks).needed == ["n", "x"]
    assert python_scalar(parse_expression("coalesce(n, 1)"), names, lacks).needed == []
    # "n > 1 or x > 1" is true when one of them is, although the other is missing: Python would stop
    for text in ("n > 1 or x > 1", "n > 1 and x > 1", "if_else(n > 1, x, 0)", "least(n, x)"):
        for write in (python_scalar, lambda node, names, lacks: r_scalar(node, names, {}, lacks)):
            with pytest.raises(Unsupported, match="may have no value"):
                write(parse_expression(text), names, lacks)


@pytest.mark.parametrize("text", ["round(x, 2)", "sqrt(x)", "log(x)", "exp(x)", "format_date(x, '%Y')",
                                  "add_months(x, 1)"])
def test_a_function_that_would_give_something_else_is_refused(text):
    with pytest.raises(Unsupported, match="only for a column"):
        python_scalar(parse_expression(text), {"x": "x", "t": "t"})


@pytest.mark.parametrize("value", [
    1, -1.5, "it's \"x\" \\ ñ\n", True, None, datetime.date(2024, 2, 29), [1, None], ("a",), ("a", "b"),
    {"a": datetime.date(2024, 1, 1)}, [], {}])
def test_a_value_is_written_as_it_is(value):
    assert eval(python_literal(value), {"datetime": datetime}) == value  # the code under test


def test_a_number_that_cannot_be_written_is_a_call():
    assert eval(python_literal(float("inf"))) == float("inf")
    assert str(eval(python_literal(float("nan")))) == "nan"


@pytest.mark.parametrize("text,gives", [
    ("a / b", True), ("a / 2", False), ("a / 0", True), ("a % b", True), ("a ** b", True), ("sqrt(a)", True),
    ("a + b * 2", False), ("not (a / b > 1)", True), ("if_else(a > 1, b / a, 0)", True), ("concat(a, 'x')", False),
])
def test_an_expression_that_may_give_nothing_is_known(text, gives):
    assert bool(may_give_nothing(parse_expression(text))) is gives


def test_the_other_languages_use_the_names_they_are_given():
    node = parse_expression("n > 2 and t == 'x'")
    names = {"n": "@n", "t": "@t"}
    code = tsql_scalar(node, names, {"n": "integer", "t": "string"}).code
    assert "@n" in code and "@t" in code and "[n]" not in code
    code = r_scalar(node, {"n": "n_rows", "t": "who"}, {"n": "integer", "t": "string"}).code
    assert "n_rows" in code and "who" in code
