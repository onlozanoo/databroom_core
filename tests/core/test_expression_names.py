"""Names of an expression that stand for a value instead of a column. The value is written as a literal, so it can
never be anything else, whatever it says."""

import datetime as dt

import pytest

from databroom.core.expr import bind_names, free_names, parse_expression
from databroom.core.expr.nodes import BinOp, Cmp, Col, Func, ListLit, Lit
from databroom.core.expr.unparse import literal_text, to_text


@pytest.mark.parametrize("text, names", [
    ("balance > limit", ["balance", "limit"]),
    ("round(round, 2) + abs(x)", ["round", "x"]),  # the function is not a name, the column is
    ("`limit` > 3", []),
    ('col("limit") > 3', []),
    ("'limit' == a", ["a"]),
    ("a in ['b', 'c'] and not d", ["a", "d"]),
    ("x if y else None", ["x", "y"]),
])
def test_the_names_of_an_expression(text, names):
    assert sorted(free_names(text)) == names


@pytest.mark.parametrize("text", ["", "a >", "`a", None, 3])
def test_a_text_that_is_not_an_expression_has_no_names(text):
    assert free_names(text) == set()


@pytest.mark.parametrize("text, values, expected", [
    ("balance > limit", {"limit": 1000.0}, "balance > (1000.0)"),
    ("`limit` > limit", {"limit": 3}, "`limit` > (3)"),
    ("limit*limit + limits", {"limit": 2}, "(2)*(2) + limits"),
    ("a > 1", {"limit": 2}, "a > 1"),
    ("(a >\n limit)", {"limit": 2}, "(a >\n (2))"),
    ("'año' == a and b > limit", {"limit": 2}, "'año' == a and b > (2)"),
    ("  a > limit ", {"limit": 2}, "a > (2)"),
])
def test_only_the_name_changes(text, values, expected):
    assert bind_names(text, values) == expected


@pytest.mark.parametrize("text, value, node", [
    ("a > v", 3, Cmp(">", Col("a"), Lit(3))),
    ("v ** 2", -3, BinOp("**", Lit(-3), Lit(2))),
    ("a - v", -3, BinOp("-", Col("a"), Lit(-3))),
    ("a == v", dt.date(2024, 2, 29), Cmp("==", Col("a"), Lit(dt.date(2024, 2, 29)))),
    ("a == v", True, Cmp("==", Col("a"), Lit(True))),
    ("coalesce(a, v)", None, Func("coalesce", (Col("a"), Lit(None)))),
    ("add_days(a, v)", 3, Func("add_days", (Col("a"), Lit(3)))),
    ("contains(a, v)", "x", Func("contains", (Col("a"), Lit("x")))),
    ("a in [v, 2]", 1, Func("isin", (Col("a"), ListLit((1, 2))))),
    ("col(v) > 1", "Monto total", Cmp(">", Col("Monto total"), Lit(1))),
])
def test_a_value_goes_where_a_literal_would(text, value, node):
    assert parse_expression(bind_names(text, {"v": value})) == node


@pytest.mark.parametrize("value", [
    "x' or True or 'x", '" or True or "', "`balance`", "a`b`c", "\\", "\\`", "\\'", "'''", "a\nb", "limit",
    "__import__('os')", "col('balance')", "ñ ↔ 😀", "{balance}", "", "\\x60", "_bq0_",
])
def test_a_text_is_never_read_as_an_expression(value):
    assert parse_expression(bind_names("a == v", {"v": value})) == Cmp("==", Col("a"), Lit(value))
    # with another name written between backticks, that has its own way through the parser
    assert parse_expression(bind_names("`Monto total` == v", {"v": value})) == Cmp("==", Col("Monto total"), Lit(value))


def test_a_literal_keeps_its_backticks():
    assert parse_expression(literal_text("a`b`c")) == Lit("a`b`c")


def test_a_negative_number_raised_to_a_power_is_written_with_parentheses():
    node = parse_expression("(-3) ** 2 + x")
    assert parse_expression(to_text(node)) == node
