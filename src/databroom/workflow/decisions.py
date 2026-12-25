"""The nodes that choose which branch of a workflow runs: ``if`` and ``switch``.

They give the table they get, as it is, through one of their outputs; what is connected to the others is left out
(:mod:`databroom.workflow.branches`). An ``if`` has the outputs ``true`` and ``false``::

    {"kind": "if", "config": {"condition": "n_rows > 0"},
     "bindings": {"n_rows": {"measure": "size", "type": "integer"}}}

A ``switch`` has one per case, ``case:<id>``, and ``other``. Its cases are the values of one datum, ``value``::

    {"kind": "switch", "config": {"mode": "value", "cases": [{"id": "c1", "values": ["Retail", "SME"]}]},
     "bindings": {"value": {"parameter": "segment"}}}

or conditions, of which the first that is met wins::

    {"kind": "switch", "config": {"mode": "conditions", "cases": [{"id": "c1", "condition": "total > limit"}]},
     "bindings": {"total": {"measure": "sum", "column": "balance", "type": "float"}, "limit": {"parameter": "limit"}}}

A condition is about the whole table and not about its rows, so it has no columns: each of its names is a value that
``bindings`` gives. What is missing is never taken for false: a condition that cannot be told makes the node fail.
"""

import datetime
import warnings
from typing import Any, Dict, List, Mapping, Optional, Set, Tuple

import pandas as pd

from databroom.core.expr import (Col, ExpressionError, Lit, columns_used, evaluate_pandas, free_names, is_boolean,
                                 parse_expression)
from databroom.core.expr.nodes import BinOp, BoolOp, Cmp, Func, ListLit, Node, Unary
from databroom.workflow.model import is_of_type, type_of

IF, SWITCH = "if", "switch"
DECISION_KINDS = (IF, SWITCH)
TRUE, FALSE, OTHER, CASE = "true", "false", "other", "case:"
BY_VALUE, BY_CONDITIONS = "value", "conditions"
SWITCH_MODES = (BY_VALUE, BY_CONDITIONS)
DATUM = "value"                                          # what a switch by value looks at
DATUM_TYPES = ("integer", "string", "bool", "date")      # what can be told to be the same: a decimal number cannot
_MISSING_ALLOWED = ("is_null", "not_null", "coalesce", "least", "greatest")

Values = Mapping[str, Tuple[Optional[str], Any]]  # name -> its type and the value, as JSON has it


# ---------------------------------------------------------------------------
# Conditions made of values
# ---------------------------------------------------------------------------

def parse_decision(text: Any, given: Set[str]) -> Node:
    """The condition ``text``, whose names are all in ``given``. ``ValueError`` when it is not one."""
    if not isinstance(text, str) or not text.strip():
        raise ValueError("a condition is an expression, as 'n_rows > 0'")
    node = parse_expression(text)
    unknown = [name for name in columns_used(node) if name not in given]
    if unknown:
        raise ValueError(f"'{unknown[0]}' has no value: a condition is about the whole table and has no columns, so "
                         "say in 'bindings' where each of its names comes from")
    if not is_boolean(node) and not isinstance(node, Col):
        raise ValueError(f"{text!r} is not a condition: it has to be true or false")
    return node


def _alone(value: Any) -> Any:
    """What an evaluation gives, without the column it may come in; ``None`` when it is missing."""
    value = value.iloc[0] if isinstance(value, pd.Series) else value
    return None if value is None or pd.isna(value) else value


def _literal(kind: Optional[str], value: Any) -> Any:
    return datetime.date.fromisoformat(value) if kind == "date" and value is not None else value


def evaluate(node: Node, values: Values) -> Any:
    """What an expression made of values is worth, ``None`` when it cannot be told: something in it is missing and its
    result depends on it. (On the rows of a table, a comparison with something missing is false instead.)"""
    def again(item: Node) -> Any:
        return evaluate(item, values)

    def computed(item: Node) -> Any:
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            return _alone(evaluate_pandas(item, pd.DataFrame(index=[0])))

    if isinstance(node, Col):
        return _literal(*values[node.name])
    if isinstance(node, Lit):
        return node.value
    if isinstance(node, BoolOp):
        found = [again(item) for item in node.operands]
        deciding = node.op == "or"  # one that is true decides an "or", and one that is false an "and"
        if any(item is not None and bool(item) is deciding for item in found):
            return deciding
        return None if None in found else not deciding
    if isinstance(node, Unary):
        value = again(node.operand)
        if value is None:
            return None
        return not value if node.op == "not" else computed(Unary(node.op, Lit(value)))
    if isinstance(node, (BinOp, Cmp)):
        left, right = again(node.left), again(node.right)
        if left is None or right is None:
            return None
        return computed(type(node)(node.op, Lit(left), Lit(right)))
    if isinstance(node, Func):
        if node.name == "if_else":
            chosen = again(node.args[0])
            return None if chosen is None else again(node.args[1 if chosen else 2])
        args = tuple(item if isinstance(item, ListLit) else Lit(again(item)) for item in node.args)
        if node.name not in _MISSING_ALLOWED and isinstance(args[0], Lit) and args[0].value is None:
            return None
        return computed(Func(node.name, args))
    raise TypeError(f"Unknown node {node!r}")


def is_met(text: str, values: Values) -> Optional[bool]:
    """Whether a condition is met, or ``None`` when something it needs is missing."""
    found = evaluate(parse_decision(text, set(values)), values)
    if found is None:
        return None
    if not isinstance(found, bool) and type(found).__name__ not in ("bool", "bool_"):
        raise ValueError(f"{text!r} gives {found!r}, and it has to be true or false")
    return bool(found)


# ---------------------------------------------------------------------------
# How the nodes are configured
# ---------------------------------------------------------------------------

def case_port(case: Mapping[str, Any]) -> str:
    return f"{CASE}{case['id']}"


def outputs_of(node: Mapping[str, Any]) -> List[str]:
    """The outputs of a node that decides; those of the cases that can be read when it is not well configured."""
    if node["kind"] == IF:
        return [TRUE, FALSE]
    cases = node["config"].get("cases")
    found = [case_port(case) for case in cases if isinstance(case, dict) and isinstance(case.get("id"), str)
             and case["id"].strip()] if isinstance(cases, list) else []
    return [*dict.fromkeys(found), OTHER]


def expressions_of(node: Mapping[str, Any]) -> List[str]:
    """The conditions that a node decides with."""
    config = node["config"]
    if node["kind"] == IF:
        found = [config.get("condition")]
    elif config.get("mode") == BY_CONDITIONS and isinstance(config.get("cases"), list):
        found = [case.get("condition") for case in config["cases"] if isinstance(case, dict)]
    else:
        found = []
    return [text for text in found if isinstance(text, str)]


def names_of(node: Mapping[str, Any]) -> Set[str]:
    """The names that a node that decides is given a value for."""
    if node["kind"] == SWITCH and node["config"].get("mode") == BY_VALUE:
        return {DATUM}
    return {name for text in expressions_of(node) for name in free_names(text)}


def _name_of(case: Mapping[str, Any]) -> str:
    return f"the case '{case.get('label') or case['id']}'"


def _check_case_values(cases: List[Dict[str, Any]], kind: Optional[str]) -> None:
    seen: Dict[Tuple[Optional[str], Any], str] = {}
    types: Set[str] = set()
    for case in cases:
        values = case.get("values")
        if not isinstance(values, list) or not values:
            raise ValueError(f"{_name_of(case)} needs its 'values', at least one")
        for value in values:
            own = type_of(value)
            if own not in DATUM_TYPES:
                raise ValueError(f"{_name_of(case)}: {value!r} is not a text, a whole number, a date, true or false. "
                                 "For decimal numbers and ranges use the mode 'conditions'")
            if kind is not None and not is_of_type(value, kind):
                raise ValueError(f"{_name_of(case)}: {value!r} is not a {kind}, and nothing is converted")
            if (own, value) in seen:
                raise ValueError(f"the value {value!r} is twice, in {seen[own, value]} and in {_name_of(case)}")
            seen[own, value] = _name_of(case)
            types.add(own or "")
    if len(types) > 1:
        raise ValueError(f"its values are of different types ({', '.join(sorted(types))})")


def _check_case_conditions(cases: List[Dict[str, Any]], given: Set[str]) -> None:
    seen: Dict[Node, str] = {}
    for case in cases:
        try:
            node = parse_decision(case.get("condition"), given)
        except (ValueError, ExpressionError) as exc:
            raise ValueError(f"{_name_of(case)}: {exc}") from exc
        if node in seen:
            raise ValueError(f"{seen[node]} and {_name_of(case)} have the same condition: the second would never win")
        seen[node] = _name_of(case)


def check_decision(node: Mapping[str, Any]) -> None:
    """``ValueError`` with what is wrong with the configuration of a node that decides."""
    config, bindings = node["config"], node.get("bindings") or {}
    if node["kind"] == IF:
        parse_decision(config.get("condition"), set(bindings))
        return
    mode, cases = config.get("mode"), config.get("cases")
    if mode not in SWITCH_MODES:
        raise ValueError(f"'mode' is one of {', '.join(SWITCH_MODES)}")
    if not isinstance(cases, list) or not cases:
        raise ValueError("it needs its 'cases', at least one")
    for case in cases:
        if not isinstance(case, dict) or not isinstance(case.get("id"), str) or not case["id"].strip():
            raise ValueError("each case is an object with an 'id'")
        if not isinstance(case.get("label", ""), str):
            raise ValueError(f"the 'label' of the case '{case['id']}' is a text")
    ids = [case["id"] for case in cases]
    if len(set(ids)) < len(ids):
        raise ValueError(f"two cases have the id '{next(item for item in ids if ids.count(item) > 1)}'")
    if mode == BY_CONDITIONS:
        _check_case_conditions(cases, set(bindings))
        return
    if DATUM not in bindings:
        raise ValueError(f"say in 'bindings' where the '{DATUM}' that it compares comes from")
    source = bindings[DATUM]
    kind = (source.get("type") or type_of(source["value"])) if "value" in source else source.get("type")
    if kind is not None and kind not in DATUM_TYPES:
        raise ValueError(f"the '{DATUM}' that it compares is a {kind}: use the mode 'conditions' for it")
    _check_case_values(cases, kind)


def constants(node: Mapping[str, Any]) -> Dict[str, Tuple[Optional[str], Any]]:
    """The values written in the ``bindings`` of a node, with their types."""
    return {name: (source.get("type") or type_of(source["value"]), source["value"])
            for name, source in (node.get("bindings") or {}).items() if "value" in source}


def type_problem(node: Mapping[str, Any]) -> Optional[str]:
    """What stops the conditions of a node from being computed with values of the types they are given, tried with the
    ones in its ``bindings``."""
    values = constants(node)
    for text in expressions_of(node):
        if free_names(text) <= set(values):
            try:
                is_met(text, values)
            except TypeError as exc:
                return f"{text!r} cannot be computed with values of those types: {exc}"
            except (ValueError, ArithmeticError):  # of these values, and not of their types
                pass
    return None


# ---------------------------------------------------------------------------
# Deciding
# ---------------------------------------------------------------------------

def _told(text: str, values: Values, what: str) -> bool:
    met = is_met(text, values)
    if met is None:
        missing = sorted(name for name in free_names(text) if values[name][1] is None)
        raise ValueError(f"{what} cannot be told, because "
                         + (f"'{missing[0]}' has no value" if missing else f"{text!r} gives no value")
                         + ". Use is_null(x) or coalesce(x, y) to say what to do then")
    return met


def decide(node: Mapping[str, Any], values: Values) -> Dict[str, Any]:
    """``{"port": the output it chose, "also": those of the other cases that were met too}``. ``ValueError`` when it
    cannot be told."""
    config = node["config"]
    if node["kind"] == IF:
        return {"port": TRUE if _told(config["condition"], values, "The condition") else FALSE, "also": []}
    if config["mode"] == BY_VALUE:
        kind, value = values[DATUM]
        if value is None:
            raise ValueError("There is no value to compare with those of the cases")
        found = next((case for case in config["cases"]
                      if any(type_of(item) == type_of(value) and item == value for item in case["values"])), None)
        return {"port": OTHER if found is None else case_port(found), "also": []}
    won: Optional[str] = None
    also: List[str] = []
    for case in config["cases"]:
        if won is None:
            if _told(case["condition"], values, f"The condition of {_name_of(case)}"):
                won = case_port(case)
            continue
        try:  # it decides nothing any more
            if is_met(case["condition"], values):
                also.append(case_port(case))
        except (ValueError, TypeError, ArithmeticError):
            pass
    return {"port": won or OTHER, "also": also}


def uncovered_choices(node: Mapping[str, Any], parameters: Mapping[str, Mapping[str, Any]]) -> List[Any]:
    """The values that the parameter a switch looks at can have and that none of its cases has."""
    config, source = node["config"], (node.get("bindings") or {}).get(DATUM) or {}
    if node["kind"] != SWITCH or config.get("mode") != BY_VALUE or "parameter" not in source:
        return []
    choices = (parameters.get(source["parameter"]) or {}).get("choices") or []
    covered: List[Any] = []
    for case in config["cases"] if isinstance(config.get("cases"), list) else []:
        if isinstance(case, dict) and isinstance(case.get("values"), list):
            covered += case["values"]
    return [choice for choice in choices if choice not in covered]
