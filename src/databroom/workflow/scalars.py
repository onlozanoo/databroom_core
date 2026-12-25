"""Expressions made of values, and not of columns, written as plain code of Python, of R and of T-SQL: the condition of
an ``if`` and the formulas made of parameters.

What is missing is never taken for false (:func:`databroom.workflow.decisions.evaluate`). Where a name may have no
value, the code has to look at it before (:attr:`Scalar.needed`), and an expression whose result would need more than
that to be right is not written (:class:`~databroom.generators.emitters.Unsupported`).
"""

import datetime
from dataclasses import dataclass, field
from typing import AbstractSet, Any, List, Mapping, Set

from databroom.core.expr.nodes import BinOp, BoolOp, Cmp, Col, Func, ListLit, Lit, Node, Unary
from databroom.core.expr.printers import PrintUnsupported, RPrinter, TsqlPrinter
from databroom.generators.emitters import Unsupported

_DTYPES = {"string": "object", "integer": "int64", "float": "float64", "bool": "bool", "date": "datetime64[ns]"}


@dataclass
class Scalar:
    """The code of an expression. ``needed``: the names that have to be there before it is computed; ``helpers``: the
    functions of R that it calls."""

    code: str
    needed: List[str] = field(default_factory=list)
    helpers: List[str] = field(default_factory=list)


def python_literal(value: Any) -> str:
    """A value (with its dates as dates) as code of Python."""
    if isinstance(value, datetime.date):
        return f"datetime.date({value.year}, {value.month}, {value.day})"
    if isinstance(value, (list, tuple)):
        items = [python_literal(item) for item in value]
        if isinstance(value, list):
            return f"[{', '.join(items)}]"
        return f"({items[0]},)" if len(items) == 1 else f"({', '.join(items)})"
    if isinstance(value, dict):
        return "{" + ", ".join(f"{python_literal(key)}: {python_literal(item)}" for key, item in value.items()) + "}"
    if isinstance(value, float) and (value != value or abs(value) == float("inf")):
        return f'float("{value}")'
    return repr(value)


# ---------------------------------------------------------------------------
# What may be missing
# ---------------------------------------------------------------------------

def _asks(node: Node, name: str) -> Set[str]:
    """The name that ``is_null(x)`` or ``not_null(x)`` asks about, as ``name`` says."""
    if isinstance(node, Unary) and node.op == "not":
        return _asks(node.operand, {"is_null": "not_null", "not_null": "is_null"}[name])
    if isinstance(node, Func) and node.name == name and isinstance(node.args[0], Col):
        return {node.args[0].name}
    return set()


class _Missing:
    """Which names of an expression have to be there, with the operands that ask about them before the others."""

    def __init__(self, may_lack: AbstractSet[str]):
        self.may_lack = may_lack
        self.needed: List[str] = []

    def told(self, node: Node, there: AbstractSet[str] = frozenset(), always: bool = True) -> Node:
        """The node as it is written. ``there``: the names known to be there where it is computed; ``always``: whether
        the whole expression has no value when this part has none."""
        if isinstance(node, Col):
            if node.name in self.may_lack and node.name not in there:
                if not always:
                    raise Unsupported(f"'{node.name}' may have no value, and the code cannot tell what the result is "
                                      "then: ask about it first, with is_null(x) or coalesce(x, y)")
                if node.name not in self.needed:
                    self.needed.append(node.name)
            return node
        if isinstance(node, Lit):
            if node.value is None:
                raise Unsupported("it compares with something missing: use is_null(x)")
            return node
        if isinstance(node, (BinOp, Cmp)):
            return type(node)(node.op, self.told(node.left, there, always), self.told(node.right, there, always))
        if isinstance(node, Unary):
            return Unary(node.op, self.told(node.operand, there, always))
        if isinstance(node, BoolOp):
            asks = "is_null" if node.op == "or" else "not_null"  # that one decides, so the others are not looked at
            first = [item for item in node.operands if _asks(item, asks)]
            known = set(there).union(*(_asks(item, asks) for item in first))
            return BoolOp(node.op, (*first, *(self.told(item, known, False) for item in node.operands
                                              if item not in first)))
        if isinstance(node, Func):
            return self._function(node, there, always)
        return node

    def _function(self, node: Func, there: AbstractSet[str], always: bool) -> Node:
        if node.name in ("is_null", "not_null"):
            if not isinstance(node.args[0], Col):
                raise Unsupported(f"{node.name}() is only written for a name")
            return node
        if node.name == "coalesce":
            return Func(node.name, (*(item if isinstance(item, Col) else self.told(item, there, False)
                                      for item in node.args[:-1]), self.told(node.args[-1], there, always)))
        if node.name == "if_else":
            asked, yes, no = node.args
            return Func(node.name, (self.told(asked, there, always),
                                    self.told(yes, set(there) | _asks(asked, "not_null"), False),
                                    self.told(no, set(there) | _asks(asked, "is_null"), False)))
        if node.name in ("least", "greatest"):
            return Func(node.name, tuple(self.told(item, there, False) for item in node.args))
        return Func(node.name, tuple(self.told(item, there, always) for item in node.args))


# ---------------------------------------------------------------------------
# Python
# ---------------------------------------------------------------------------

_PYTHON = {"abs": "abs({0})", "floor": "({0} // 1)", "ceil": "-(-{0} // 1)", "power": "({0} ** {1})",
           "between": "({1} <= {0} <= {2})", "isin": "({0} in {1})", "is_null": "({0} is None)",
           "not_null": "({0} is not None)", "if_else": "({1} if {0} else {2})", "clip": "min(max({0}, {1}), {2})",
           "lower": "{0}.lower()", "upper": "{0}.upper()", "strip": "{0}.strip()", "length": "len({0})",
           "contains": "({1} in {0})", "startswith": "{0}.startswith({1})", "endswith": "{0}.endswith({1})",
           "year": "{0}.year", "month": "{0}.month", "day": "{0}.day", "quarter": "(({0}.month - 1) // 3 + 1)",
           "add_days": "({0} + datetime.timedelta(days={1}))", "days_between": "({1} - {0}).days",
           "months_between": "(({1}.year - {0}.year) * 12 + {1}.month - {0}.month)"}


def _python(node: Node, names: Mapping[str, str]) -> str:
    if isinstance(node, Col):
        return names[node.name]
    if isinstance(node, Lit):
        return python_literal(node.value)
    if isinstance(node, ListLit):
        return python_literal(tuple(node.values))
    if isinstance(node, (BinOp, Cmp)):
        return f"({_python(node.left, names)} {node.op} {_python(node.right, names)})"
    if isinstance(node, Unary):
        return f"(not {_python(node.operand, names)})" if node.op == "not" else (
            f"({node.op}{_python(node.operand, names)})")
    if isinstance(node, BoolOp):
        return "(" + f" {node.op} ".join(_python(item, names) for item in node.operands) + ")"
    if isinstance(node, Func):
        found = [_python(item, names) for item in node.args]
        if node.name in ("least", "greatest"):
            return f"{'min' if node.name == 'least' else 'max'}({', '.join(found)})"
        if node.name == "concat":
            return f"({' + '.join(found)})"
        if node.name == "coalesce":
            code = found[-1]
            for item in reversed(found[:-1]):
                code = f"({item} if {item} is not None else {code})"
            return code
        if node.name in _PYTHON:
            return _PYTHON[node.name].format(*found)
        raise Unsupported(f"{node.name}() is not written for a value, only for a column")
    raise Unsupported("the expression cannot be written")


def _bare(code: str) -> str:
    """The code without the parentheses that are around all of it."""
    if not (code.startswith("(") and code.endswith(")")):
        return code
    depth, quote, escaped = 0, "", False
    for place, letter in enumerate(code):
        if quote:
            escaped = letter == "\\" and not escaped
            quote = "" if letter == quote and code[place - 1] != "\\" else quote
        elif letter in "'\"":
            quote = letter
        elif letter == "(":
            depth += 1
        elif letter == ")":
            depth -= 1
            if not depth and place < len(code) - 1:
                return code
    return code[1:-1]


def python_scalar(node: Node, names: Mapping[str, str], may_lack: AbstractSet[str] = frozenset()) -> Scalar:
    """The expression in Python. ``names``: the code of each name; ``may_lack``: those that may have no value, which
    is ``None``."""
    missing = _Missing(may_lack)
    return Scalar(_bare(_python(missing.told(node), names)), missing.needed)


# ---------------------------------------------------------------------------
# R
# ---------------------------------------------------------------------------

class _RScalar(RPrinter):
    """The code of R for one value: what cannot be told stays so (``NA``), and an ``if`` stops with it."""

    def __init__(self, names: Mapping[str, str], types: Mapping[str, str]):
        super().__init__({name: _DTYPES.get(kind, "") for name, kind in types.items()})
        self.names = names

    def bool_(self, code: str) -> str:
        return f"({_bare(code)})"

    def print(self, n: Node) -> str:
        if isinstance(n, Col):
            return self.names[n.name]
        return super().print(n)


def r_scalar(node: Node, names: Mapping[str, str], types: Mapping[str, str],
             may_lack: AbstractSet[str] = frozenset()) -> Scalar:
    """The expression in R. ``types``: the type of the value of each name; one that is missing is ``NA``."""
    missing, printer = _Missing(may_lack), _RScalar(names, types)
    try:
        code = printer.print(missing.told(node))
    except PrintUnsupported as exc:
        raise Unsupported(exc.reason) from None
    return Scalar(_bare(code), missing.needed, printer.helpers)


# ---------------------------------------------------------------------------
# T-SQL
# ---------------------------------------------------------------------------

class _TsqlScalar(TsqlPrinter):
    def __init__(self, names: Mapping[str, str], types: Mapping[str, str]):
        super().__init__({name: _DTYPES.get(kind, "") for name, kind in types.items()})
        self.names = names

    def print(self, n: Node) -> str:
        return self.names[n.name] if isinstance(n, Col) else super().print(n)


def tsql_scalar(node: Node, names: Mapping[str, str], types: Mapping[str, str],
                may_lack: AbstractSet[str] = frozenset()) -> Scalar:
    """The expression in T-SQL, where what is missing is ``NULL``."""
    missing = _Missing(may_lack)
    try:
        code = _TsqlScalar(names, types).value(missing.told(node))
    except PrintUnsupported as exc:
        raise Unsupported(exc.reason) from None
    return Scalar(_bare(code), missing.needed)


def may_give_nothing(node: Node) -> bool:
    """Whether an expression of values that are there can have no value: a division by zero, the root of a negative
    number…"""
    if isinstance(node, (BinOp, Cmp)):
        fine = isinstance(node.right, Lit) and node.right.value and node.op in ("/", "//", "%")
        return node.op in ("/", "//", "%", "**") and not fine or may_give_nothing(node.left) \
            or may_give_nothing(node.right)
    if isinstance(node, Unary):
        return may_give_nothing(node.operand)
    if isinstance(node, BoolOp):
        return any(may_give_nothing(item) for item in node.operands)
    return isinstance(node, Func) and (node.name in ("sqrt", "log", "log10", "power") or any(
        may_give_nothing(item) for item in node.args))
