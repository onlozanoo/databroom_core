"""What a ``show`` node says: a text with values in it, the first rows of the table it gets, or both.

``config``: ``{"text": "{segment}: {rows} rows, {total:,.2f} in all", "rows": 5}``. Each name of the text has its value
in ``bindings``: a parameter, the value another node gives, an expression or a measure of the table. A name may say how
its number is written, with thousands separators and decimals (``:,``, ``:.2f``, ``:,.1f``, ``:.0%``); two braces are
one that is written. It says it in the record of the run (``NodeRun.shown``), and gives nothing to other nodes.
"""

import datetime
import re
import string
from typing import Any, Dict, List, Mapping, Optional, Set, Tuple

from databroom.core import engine as eng

SHOW = "show"
MAX_SHOWN_ROWS = 50
MAX_TEXT = 10_000        # characters of a text once its values are in place
_MAX_CELL = 200
_FORM = re.compile(r",?(\.\d{1,2}[f%])?")


def _pieces(text: str) -> List[Tuple[str, Optional[str], str]]:
    """``(what is written, the name after it, how its value is written)``. ``ValueError`` when it cannot be read."""
    found = []
    try:
        parsed = list(string.Formatter().parse(text))
    except ValueError as exc:
        raise ValueError(f"'text' cannot be read: {exc}. A brace that is not of a name is written twice") from exc
    for written, name, form, conversion in parsed:
        if name is not None:
            if not name.isidentifier() or conversion:
                raise ValueError(f"'text': between braces goes the name of a value, and '{name}' is not one. A brace "
                                 "that is not of a name is written twice")
            if not _FORM.fullmatch(form or ""):
                raise ValueError(f"'text': '{{{name}:{form}}}' does not say how to write a number; use for example "
                                 "':,', ':.2f', ':,.1f' or ':.0%'")
        found.append((written, name, form or ""))
    return found


def names_shown(text: Any) -> Set[str]:
    """The names of a text; none when it cannot be read."""
    if not isinstance(text, str):
        return set()
    try:
        return {name for _, name, _ in _pieces(text) if name is not None}
    except ValueError:
        return set()


def needs_table(node: Mapping[str, Any]) -> bool:
    """Whether a node cannot say what it has to without a table."""
    return bool(node["config"].get("rows")) or any(
        "measure" in source for source in (node.get("bindings") or {}).values())


def check_show(node: Mapping[str, Any]) -> None:
    """``ValueError`` with what is wrong with the configuration of a node."""
    text, rows = node["config"].get("text"), node["config"].get("rows")
    if text is not None and not isinstance(text, str):
        raise ValueError("'text' must be a text")
    if rows is not None and (not isinstance(rows, int) or isinstance(rows, bool) or not 0 <= rows <= MAX_SHOWN_ROWS):
        raise ValueError(f"'rows' is how many of the first rows it shows, from 0 to {MAX_SHOWN_ROWS}")
    if not (text or "").strip() and not rows:
        raise ValueError("it has nothing to show: give it a 'text', or how many 'rows' of its table")
    unknown = sorted({name for _, name, _ in _pieces(text or "") if name is not None} - set(node.get("bindings") or {}))
    if unknown:
        raise ValueError(f"'{unknown[0]}' has no value: say in 'bindings' where each name of the text comes from")


def said(value: Any) -> str:
    """A value as it is written: a collection with what is in it."""
    if isinstance(value, Mapping):
        items = [f"{said(item[0])}: {said(item[1])}" if value["as"] == "dict" else said(item)
                 for item in value["items"]]
        opened, closed = {"list": "[]", "tuple": "()"}.get(value["as"], "{}")
        return f"{opened}{', '.join(items)}{closed}"
    if value is None:
        return "null"
    return {True: "true", False: "false"}[value] if isinstance(value, bool) else str(value)


def text_of(text: str, values: Mapping[str, Any]) -> str:
    """The text with its values in place."""
    found = []
    for written, name, form in _pieces(text):
        found.append(written)
        if name is not None:
            value = values[name]
            is_number = isinstance(value, (int, float)) and not isinstance(value, bool)
            if form and value is not None and not is_number:
                raise ValueError(f"'{name}' is not a number, and '{{{name}:{form}}}' says how to write one")
            found.append(format(value, form) if form and is_number else said(value))
    whole = "".join(found)
    return whole if len(whole) <= MAX_TEXT else whole[:MAX_TEXT] + "…"


def _cell(value: Any) -> Any:
    """A cell as JSON has it, and never longer than what can be read at a glance."""
    if hasattr(value, "item") and not isinstance(value, (str, bytes)):
        value = value.item()
    if value is None or not isinstance(value, str) and str(value) in ("NaT", "<NA>", "nan"):
        return None
    if isinstance(value, (bool, int)):
        return value
    if isinstance(value, float):
        return value if abs(value) != float("inf") else str(value)
    if isinstance(value, datetime.datetime) and value.time() == datetime.time():
        value = value.date()
    text = str(value)
    return text if len(text) <= _MAX_CELL else text[:_MAX_CELL] + "…"


def first_rows(table: Any, rows: int) -> Dict[str, Any]:
    """The first rows of a table as JSON data, with how many it has."""
    part = eng.head(table, rows)
    names = [str(name) for name in eng.columns(part)]
    cells = part.rows() if eng.is_polars(part) else part.itertuples(index=False, name=None)
    return {"columns": names, "rows": [[_cell(value) for value in row] for row in cells],
            "total": eng.shape(table)[0]}
