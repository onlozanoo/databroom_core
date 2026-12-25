"""What a workflow does around its operations, the same for both engines: taking a value out of a table, putting
together what several branches or rounds gave, and telling whether the rules of a table are met.

The nodes run with these functions and the scripts made from a workflow carry their source (``generators/emitters/
inline.py``), so they only use what those scripts import.
"""

import datetime
from typing import Any, Callable, Dict, List, Optional, Tuple


def typed_value(cell: Any, kind: str, what: str) -> Any:
    """A cell as a value of Python of a type ("integer", "float", "string", "bool" or "date"); ``None`` when it is
    missing. Nothing is converted, but for a number without decimals, which is of both types."""
    value = cell.item() if hasattr(cell, "item") and not isinstance(cell, (str, bytes)) else cell
    if value is None or not isinstance(value, str) and str(value) in ("NaT", "<NA>", "nan"):
        return None
    if type(value).__name__ == "Decimal":
        value = float(value)
    if isinstance(value, datetime.datetime):
        if value.time() != datetime.time():
            raise ValueError(f"{what}: {value} has a time, and a date has none")
        value = value.date()
    number = isinstance(value, (int, float)) and not isinstance(value, bool)
    if kind == "integer" and number and float(value).is_integer():
        return int(value)
    if kind == "float" and number:
        return float(value)
    if kind == "integer" or kind == "float" or not isinstance(
            value, {"string": str, "bool": bool, "date": datetime.date}[kind]):
        raise ValueError(f"{what}: {value!r} is not of the type {kind}")
    return value


def written(value: Any, around: str = "[]") -> str:
    """A value as it is shown in a text."""
    if value is None:
        return "null"
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, dict):
        return "{" + ", ".join(f"{written(key)}: {written(item)}" for key, item in value.items()) + "}"
    if isinstance(value, (list, tuple)):
        first, last = "()" if isinstance(value, tuple) else around
        return first + ", ".join(written(item) for item in value) + last
    return str(value)


def chosen_branch(*tables: Any, optional: bool = False) -> Any:
    """The table of the only branch that ran; the others are ``None``."""
    there = [table for table in tables if table is not None]
    if len(there) > 1:
        raise ValueError(f"{len(there)} branches ran at once, and only one can go on")
    if not there and not optional:
        raise ValueError("None of the branches ran")
    return there[0] if there else None


def stack_plan(columns: List[List[str]], kind: Callable[[int, str], str], align: str,
               source_column: Optional[str]) -> Tuple[List[str], Dict[str, str]]:
    """``(the columns of several tables one after the other, those whose numbers have to become decimal)``. ``kind(i,
    column)``: the type of a column of the table ``i``."""
    found = list(columns[0])
    for number, own in enumerate(columns[1:]):
        if align == "strict" and set(own) != set(found):
            raise ValueError(f"Dataset #{number + 1} has different columns (missing {sorted(set(found) - set(own))}, "
                             f"extra {sorted(set(own) - set(found))}); use align='union' to fill them with missing "
                             "values")
        found += [column for column in own if column not in found]
    if source_column and source_column in found:
        raise ValueError(f"source_column '{source_column}' already exists")
    casts = {}
    for column in found:
        kinds = {kind(number, column) for number, own in enumerate(columns) if column in own}
        if len(kinds) > 1 and not kinds <= {"integer", "float"}:
            raise ValueError(f"Column '{column}' has incompatible types across datasets: {sorted(kinds)}")
        if len(kinds) > 1:
            casts[column] = "float"
    return found, casts


def check_side_by_side(columns: List[List[str]], rows: List[int]) -> None:
    """``ValueError`` when several tables cannot go one next to the other."""
    if len(set(rows)) > 1:
        raise ValueError(f"Horizontal concatenation needs the same number of rows, got {sorted(set(rows))}")
    names = [name for own in columns for name in own]
    twice = sorted({name for name in names if names.count(name) > 1})
    if twice:
        raise ValueError(f"Horizontal concatenation would duplicate columns {twice}; rename them first")


def round_names(values: List[Any], keys: List[str]) -> List[str]:
    """The name of the column of each round."""
    names = [written(value) for value in values]
    twice = next((name for name in names if names.count(name) > 1 or name in keys), None)
    if twice is not None:
        raise ValueError(f"Two columns would be called '{twice}': each round gives one with its own name")
    return names


def check_round(name: str, columns: List[str], needed: List[str], keys: List[str], rows: int, different: int) -> None:
    """``ValueError`` when the table of a round cannot be a column. ``different``: how many different keys it has."""
    missing = [column for column in needed if column not in columns]
    if missing:
        raise ValueError(f"Columns not found for the round '{name}': {missing}")
    if not keys and rows != 1:
        raise ValueError(f"The round '{name}' gives {rows} rows, and with a column for each round and no 'keys' it "
                         "has to be one: say which columns tell the rows apart")
    if keys and different < rows:
        raise ValueError(f"The round '{name}' has several rows with the same {', '.join(keys)}: there would be "
                         "more than one value for the same place")


def rules_report(found: List[Dict[str, Any]], rules: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """What each rule about a table gave. ``found``: how many rows did not meet those that look at rows, in their
    order. In ``rules``, one of those has the percentages it allows in ``limits``; one about the whole table has
    whether it is ``met`` and its ``severity``."""
    report, rows_of = [], iter(found)
    for rule in rules:
        if "met" in rule:
            report.append({"check": rule["name"], "type": "table", "columns": "", "severity": None if rule["met"] else
                           rule["severity"], "passed": bool(rule["met"]), "n_rows": None, "n_failed": None,
                           "pct_failed": None, "reason": None})
            continue
        item = next(rows_of)
        rows, failed = int(item["n_rows"]), int(item["n_failed"])
        part = failed / rows * 100 if rows else 0.0
        severity = next((name for name in ("critical", "warning", "info")
                         if name in rule["limits"] and part > rule["limits"][name]), None)
        report.append({"check": rule["name"], "type": item["type"], "columns": item["columns"],
                       "severity": severity, "passed": severity is None, "n_rows": rows, "n_failed": failed,
                       "pct_failed": part, "reason": rule.get("reason") if failed else None})
    return report


def stop_when_unmet(report: List[Dict[str, Any]], name: str) -> None:
    """Say which rules are not met, and stop when one of them is critical."""
    def said(item: Dict[str, Any]) -> str:
        rows = "" if item["n_rows"] is None else f" ({item['n_failed']} of {item['n_rows']} rows)"
        return f"'{item['check']}'{rows}"

    for item in report:
        if item["severity"] == "warning":
            print(f"Warning in {name}: {said(item)}")
    critical = [said(item) for item in report if item["severity"] == "critical"]
    if critical:
        raise ValueError(f"{name}: these rules are not met: {'; '.join(critical)}")
