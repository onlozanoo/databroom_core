"""The rounds of a loop: which ones there are, the table of each one, and what they give together.

The order is always that of the rounds (the groups as they appear, the values as they are listed, the tables as they
are connected), whichever ends first.
"""

import datetime
from dataclasses import dataclass
from importlib import import_module
from typing import Any, Callable, List, Mapping, Optional, Sequence, Tuple

import pandas as pd

from databroom.core import engine as eng
from databroom.core.ops._common import backend, require_columns
from databroom.workflow.loops import COLUMNS, DEFAULT_ROUNDS, GROUPS, ROWS
from databroom.workflow.model import is_of_type
from databroom.workflow.parameters import plain

FAILED, SUCCESS, NOT_RUN = "failed", "success", "not_run"
Given = Sequence[Tuple[Any, Any]]  # (the value of a round, the table it gave), in the order of the rounds


@dataclass
class Rounds:
    """The rounds there are: the value of each one, and its table (``table(number)``, from 0)."""

    values: List[Any]
    table: Callable[[int], Any]

    def at(self, value: Any) -> Optional[int]:
        """Which round has a value."""
        return next((number for number, own in enumerate(self.values)
                     if own == value and isinstance(own, bool) == isinstance(value, bool)), None)


def _typed(column: str, kind: str, cell: Any) -> Any:
    """The value of a group as JSON has it. A ``ValueError`` when it is of another type than the loop says."""
    value = plain(cell)
    if value is None:
        return None
    if kind == "integer" and isinstance(value, float) and value.is_integer():  # pandas: whole numbers, some missing
        value = int(value)
    if isinstance(cell, datetime.date) != (kind == "date") or not is_of_type(value, kind):
        raise ValueError(f"The column '{column}' has the value {value!r}, and the loop says that they are of the type "
                         f"{kind}")
    return float(value) if kind == "float" else value


def find_rounds(over: Mapping[str, Any], tables: Sequence[Any], names: Sequence[str]) -> Rounds:
    """The rounds of a loop. ``tables``: the one it gets, or all those it goes over, whose names are ``names``."""
    if over["kind"] == GROUPS:
        table, column = tables[0], over["column"]
        require_columns(table, [column], "the groups of a loop")
        flow = backend(table, "flow")
        codes, cells = flow.group_codes(table, column)
        values = [_typed(column, over["type"], cell) for cell in cells]
        return Rounds(values, lambda number: flow.rows_of_group(table, codes, number))
    if names:
        return Rounds(list(names), lambda number: tables[number])
    return Rounds([float(value) if over["type"] == "float" else value for value in over["values"]],
                  lambda number: tables[0])


def too_many(config: Mapping[str, Any], total: int) -> Optional[str]:
    """Why a loop does not start."""
    most = config.get("max_rounds", DEFAULT_ROUNDS)
    return None if total <= most else (f"It would take {total} rounds, and its limit is {most}: nothing ran. Raise "
                                       "'max_rounds' if they have to be that many")


# ---------------------------------------------------------------------------
# What they give together
# ---------------------------------------------------------------------------

def _same_engine(given: Given) -> Tuple[List[Tuple[Any, Any]], Any]:
    """The tables in the engine of the first one, and what works on them there."""
    engine = eng.detect_backend(given[0][1])
    return [(value, eng.convert(table, engine)) for value, table in given], backend(given[0][1], "flow")


def together(config: Mapping[str, Any], over: Mapping[str, Any], kind: str, given: Given) -> Any:
    """What an output of a loop gives, from the tables of its rounds."""
    given, flow = _same_engine(given)
    if config.get("shape", ROWS) == COLUMNS:
        return flow.rounds_side_by_side(given, config["value"], list(config.get("keys", [])))
    return flow.stack_rounds(given, config.get("align", "strict"), config.get("round_column"), kind, over.get("column"))


def without_rounds(config: Mapping[str, Any], over: Mapping[str, Any], kind: str, table: Any) -> Any:
    """The same when there are no rounds: the columns, and no rows. ``table``: what the body gives without data."""
    table = eng.head(table, 0)
    if config.get("shape", ROWS) == ROWS:
        return together(config, over, kind, [(None, table)])
    keys = list(config.get("keys", []))
    require_columns(table, keys, "an output")
    return table.select(keys) if eng.is_polars(table) else table[keys]


def summary_table(ran: Sequence[Mapping[str, Any]], names: Mapping[str, str], kind: str, engine: str) -> Any:
    """A row for each round: its number and value, how it went, what it showed and the rows it gave to each output.
    ``names``: the outputs that are tables, by their port."""
    columns: List[Tuple[str, List[Any], str]] = [
        ("round", [item["number"] for item in ran], "integer"), ("value", [item["value"] for item in ran], kind),
        ("status", [item["status"] for item in ran], "string"),
        ("message", [item["message"] for item in ran], "string"),
        ("shown", ["\n".join(shown["text"] for shown in item["shown"] if shown["text"]) or None for item in ran],
         "string")]
    columns += [(f"rows_{name}", [item["rows"].get(port) for item in ran], "integer") for port, name in names.items()]
    flow = import_module(f"databroom.core.backends.{engine}.flow")
    made = [flow.typed_column(values, own, name) for name, values, own in columns]
    if engine == eng.POLARS:
        import polars as pl

        return pl.DataFrame(made)
    return pd.concat(made, axis=1)
