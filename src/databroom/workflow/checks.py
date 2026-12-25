"""The ``assert`` node: rules that a table has to meet for the workflow to go on with it.

Its rules are those of ``validate``, each with its own ``limits``, and conditions about the whole table (``table``),
whose names are values that ``bindings`` gives, as in an ``if``::

    {"kind": "assert", "config": {"checks": [
        {"type": "not_null", "column": "balance", "limits": {"warning": 1, "critical": 5}},
        {"type": "unique", "columns": ["loan_id"]},
        {"type": "table", "expr": "n_rows > 0", "severity": "critical"}]},
     "bindings": {"n_rows": {"measure": "size", "type": "integer"}}}

``limits`` are percentages of rows that do not meet the rule: over ``warning`` the run goes on and says so, over
``critical`` the node fails. A rule that is only written down has ``{"info": …}``, and one without ``limits`` is
critical as soon as a row does not meet it. The node gives the table as it is (``data``) and what each rule gave
(``report``).
"""

import uuid
from typing import Any, Callable, Dict, List, Mapping, Optional, Sequence, Set

import pandas as pd

from databroom.core import engine as eng
from databroom.core.expr import bind_names, columns_used, free_names, parse_expression
from databroom.core.ops import validation
from databroom.core.ops._common import backend
from databroom.workflow.bindings import change_checks, literal
from databroom.workflow.decisions import Values, is_met, parse_decision

DATA, REPORT = "data", "report"
TABLE = "table"
INFO, WARNING, CRITICAL = "info", "warning", "critical"
SEVERITIES = (INFO, WARNING, CRITICAL)  # from the least to the most serious
CHECK_TYPES = (*validation.CHECK_TYPES, TABLE)
REPORT_COLUMNS = ("check", "type", "columns", "severity", "passed", "n_rows", "n_failed", "pct_failed", "reason")
_OWN_KEYS = {"type", "name", "limits"}


class ChecksFailed(ValueError):
    """The table does not meet a critical rule. It is what the node is there to say, and not an error of its own."""


def check_keys(kind: str) -> List[str]:
    """What a rule of a type can say, besides its ``type`` and its ``name``."""
    return ["expr", "severity"] if kind == TABLE else [*sorted(validation._ALLOWED_KEYS[kind]), "limits"]


# ---------------------------------------------------------------------------
# How the node is configured
# ---------------------------------------------------------------------------

def _limits_problem(limits: Any) -> Optional[str]:
    if not isinstance(limits, dict) or not limits or set(limits) - set(SEVERITIES):
        return f"'limits' says the percentage of rows for one or more of {', '.join(SEVERITIES)}"
    for name, value in limits.items():
        if isinstance(value, bool) or not isinstance(value, (int, float)) or not 0 <= value <= 100:
            return f"'limits.{name}' is a percentage, from 0 to 100"
    if INFO in limits and len(limits) > 1:
        return f"'limits.{INFO}' goes alone: such a rule is only written down"
    if len(limits) == 2 and limits[WARNING] >= limits[CRITICAL]:
        return f"'limits.{WARNING}' has to be below 'limits.{CRITICAL}': the node stops before warning"
    return None


def _check_problem(check: Any, given: Set[str]) -> Optional[str]:
    if not isinstance(check, dict) or check.get("type") not in CHECK_TYPES:
        return f"it needs a 'type' among {', '.join(CHECK_TYPES)}"
    if not isinstance(check.get("name", ""), str):
        return "its 'name' is a text"
    if check["type"] == TABLE:
        unknown = sorted(set(check) - {"type", "name", "expr", "severity"})
        if unknown:
            return f"a rule about the whole table has no '{unknown[0]}'"
        if check.get("severity", CRITICAL) not in SEVERITIES:
            return f"'severity' is one of {', '.join(SEVERITIES)}"
        try:
            parse_decision(check.get("expr"), given)
        except ValueError as exc:
            return str(exc)
        return None
    if "max_failed_pct" in check:
        return "say the percentage of rows that may fail in 'limits', and not in 'max_failed_pct'"
    unknown = sorted(set(check) - validation._ALLOWED_KEYS[check["type"]] - _OWN_KEYS)
    if unknown:
        return f"a rule '{check['type']}' has no '{unknown[0]}'"
    if "threshold" in check and "limits" in check:
        return "'threshold' and 'limits' say the same thing: leave 'limits'"
    return _limits_problem(check["limits"]) if "limits" in check else None


def check_checks(node: Mapping[str, Any]) -> None:
    """``ValueError`` with what is wrong with the rules of the node, as far as it can be told without data."""
    checks = node["config"].get("checks")
    if not isinstance(checks, list) or not checks:
        raise ValueError("it needs its 'checks', at least one")
    for number, check in enumerate(checks, 1):
        problem = _check_problem(check, set(node.get("bindings") or {}))
        if problem is not None:
            raise ValueError(f"rule {number}: {problem}")


def references(node: Mapping[str, Any]) -> List[Any]:
    """The other tables its rules look at."""
    checks = node["config"].get("checks")
    found = [check.get("other") for check in (checks if isinstance(checks, list) else [])
             if isinstance(check, dict) and check.get("type") == "referential"]
    return list(dict.fromkeys(found))


# ---------------------------------------------------------------------------
# Looking at a table
# ---------------------------------------------------------------------------

def _limits(check: Mapping[str, Any]) -> Dict[str, float]:
    if check["type"] == TABLE:
        return {check.get("severity", CRITICAL): 0}
    if "threshold" in check:
        return {CRITICAL: round((1 - float(check["threshold"])) * 100, 10)}
    return dict(check.get("limits") or {CRITICAL: 0})


def _worst(limits: Mapping[str, float]) -> str:
    return next(name for name in reversed(SEVERITIES) if name in limits)


def _severity(limits: Mapping[str, float], failed_pct: float) -> Optional[str]:
    """The most serious of the limits that the failures go over."""
    return next((name for name in reversed(SEVERITIES) if name in limits and failed_pct > limits[name]), None)


def _columns_of(check: Mapping[str, Any]) -> str:
    named = [check.get(key) for key in ("columns", "column", "start", "end", "a", "b")]
    return ", ".join(str(item) for value in named if value for item in (value if isinstance(value, list) else [value]))


def _given_in(check: Mapping[str, Any], node: Mapping[str, Any], values: Mapping[str, Any]) -> Dict[str, Any]:
    """The rule of rows with the values in the place of their names."""
    given = set(node.get("bindings") or {})

    def change(text: str) -> str:
        return bind_names(text, {name: literal(*values[name]) for name in free_names(text) & given})

    return change_checks([check], change)[0]


class _Given(Dict[str, Any]):
    """The values of the names, each one asked for when a rule needs it: what stops one of them only stops the rules
    that use it."""

    def __init__(self, values: Values, ask: Callable[[str], Any]):
        super().__init__(values)
        self._ask = ask

    def __missing__(self, name: str) -> Any:
        self[name] = found = self._ask(name)
        return found


def _plans(table: Any, check: Mapping[str, Any], datasets: Mapping[str, Any], prefix: str) -> List[Dict[str, Any]]:
    spec = {key: value for key, value in check.items() if key != "limits"}
    return validation.plan_checks(table, [spec], prefix, dict(datasets))


def _looked_at(table: Any, plan: Mapping[str, Any]) -> Any:
    """Only the columns a rule needs: each step of a check copies the table it is given."""
    needed: List[str] = []
    for text in (plan.get("expr"), plan.get("magnitude_expr")):
        needed += columns_used(parse_expression(text)) if text else []
    special = plan.get("special") or {}
    for key in ("columns", "group_by", "order_by"):
        needed += special.get(key) or []
    needed += [special["column"]] if special.get("column") else []
    names = eng.columns(table)
    return table[list(dict.fromkeys(needed)) or list(names[:1])]


def _rows_rule(table: Any, check: Mapping[str, Any], datasets: Mapping[str, Any]) -> List[Dict[str, Any]]:
    limits, found = _limits(check), []
    for plan in _plans(table, check, datasets, f"_{uuid.uuid4().hex[:8]}_"):
        seen = _looked_at(table, plan)
        summary = backend(table, "validation").summary(validation.flags_frame(seen, [plan], dict(datasets)), None,
                                                       [plan])
        rows, failed = int(summary["n_rows"][0]), int(summary["n_failed"][0])
        percentage = failed / rows * 100 if rows else 0.0
        severity = _severity(limits, percentage)
        found.append({"name": check.get("name") or plan["name"], "columns": plan["columns"], "passed": severity is None,
                      "severity": severity, "n_rows": rows, "n_failed": failed, "pct_failed": percentage,
                      "reason": f"The column is {plan['actual']}" if failed and "actual" in plan else None})
    return found


def _table_rule(check: Mapping[str, Any], given: _Given) -> Dict[str, Any]:
    names = free_names(check["expr"])
    met = is_met(check["expr"], {name: given[name] for name in names})
    if met is None:
        raise ValueError("it cannot be told: a value it needs is missing")
    return {"passed": met, "severity": None if met else _worst(_limits(check)),
            "values": {name: given[name][1] for name in sorted(names)}}


def run_checks(table: Any, node: Mapping[str, Any], values: Values, ask: Callable[[str], Any],
               datasets: Mapping[str, Any]) -> List[Dict[str, Any]]:
    """
    What each rule of an ``assert`` gives for a table, in their order (one per column when a rule looks at several)::

        {"check": 0, "name", "type", "columns", "limits", "passed", "severity", "n_rows", "n_failed", "pct_failed",
         "reason", "values"}

    ``check`` is the position of the rule. ``severity``: of the most serious limit it goes over, ``None`` when it goes
    over none. A rule that cannot be checked, because a column is not there or is of another type, is not met, at the
    most serious of its limits: ``reason`` says why and there are no counts. The others are checked all the same.

    ``values``: those known of the names; ``ask(name)`` gives any other, or raises.
    """
    given, found = _Given(values, ask), []
    for number, check in enumerate(node["config"]["checks"]):
        limits = _limits(check)
        base = {"check": number, "name": check.get("name") or f"{check['type']}_{number + 1}", "type": check["type"],
                "columns": _columns_of(check), "limits": limits, "n_rows": None, "n_failed": None, "pct_failed": None,
                "reason": None, "values": {}}
        try:
            results = [_table_rule(check, given)] if check["type"] == TABLE else _rows_rule(
                table, _given_in(check, node, given), datasets)
        except Exception as exc:  # engines and operations raise many types
            results = [{"passed": False, "severity": _worst(limits), "reason": f"It cannot be checked: {exc}"}]
        found += [{**base, **item} for item in results]
    return found


def stops(results: Sequence[Mapping[str, Any]]) -> Optional[str]:
    """What the critical rules that are not met say, or ``None`` when there are none."""
    critical = [item for item in results if item["severity"] == CRITICAL]
    if not critical:
        return None
    return f"{len(critical)} critical rule{'s' if len(critical) > 1 else ''} not met: " + "; ".join(
        said(item) for item in critical)


def said(item: Mapping[str, Any]) -> str:
    """What a rule that is not met says."""
    if item["reason"] is not None and item["n_failed"] is None:
        return f"'{item['name']}': {item['reason']}"
    if item["type"] == TABLE:
        known = ", ".join(f"{name} = {value}" for name, value in item["values"].items())
        return f"'{item['name']}'" + (f" ({known})" if known else "")
    return f"'{item['name']}' ({item['n_failed']} of {item['n_rows']} rows, {item['pct_failed']:.4g} %)"


def report_table(results: Sequence[Mapping[str, Any]], engine: str) -> Any:
    """What the rules gave as a table, a row for each one."""
    data = {column: [item["name" if column == "check" else column] for item in results] for column in REPORT_COLUMNS}
    if engine == eng.POLARS:
        import polars as pl

        types = {"passed": pl.Boolean, "n_rows": pl.Int64, "n_failed": pl.Int64, "pct_failed": pl.Float64}
        return pl.DataFrame(data, schema={column: types.get(column, pl.String) for column in REPORT_COLUMNS})
    table = pd.DataFrame(data)
    text = pd.Series(["text"]).dtype
    return table.astype({**{column: text for column in ("check", "type", "columns", "severity", "reason")},
                         "passed": "bool", "n_rows": "Int64", "n_failed": "Int64", "pct_failed": "float64"})


def failing_rows(table: Any, node: Mapping[str, Any], number: int, values: Values,
                 datasets: Mapping[str, Any], columns: Optional[str] = None) -> Any:
    """The rows of a table that do not meet the rule ``number`` of an ``assert`` (for its ``columns``, when it looks at
    several one by one), as they are. ``ValueError``: it is about the whole table, or it cannot be checked."""
    check = node["config"]["checks"][number]
    if check["type"] == TABLE:
        raise ValueError("A rule about the whole table has no rows that fail")
    prefix = f"_{uuid.uuid4().hex[:8]}_"
    plans = [plan for plan in _plans(table, _given_in(check, node, values), datasets, prefix)
             if columns is None or plan["columns"] == columns]
    if not plans:
        raise ValueError(f"The rule does not look at '{columns}'")
    names = list(eng.columns(table))
    return validation._failures(validation.flags_frame(table, plans, dict(datasets)), plans)[names]
