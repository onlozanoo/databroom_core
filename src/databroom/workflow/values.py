"""What a ``value`` node does: take one value of a declared type out of a table.

``config``: ``{"measure": "max", "column": "balance", "type": "float"}``. Its result is that value, which the bindings
of other nodes use, and the table of one row and one column that holds it.
"""

import datetime
from typing import Any, Dict, Mapping

import pandas as pd

from databroom.core import engine as eng
from databroom.core.broom import Broom
from databroom.core.execution import _apply_at
from databroom.core.ops._common import require_columns
from databroom.workflow.model import is_of_type
from databroom.workflow.parameters import plain
from databroom.workflow.registry import ONLY, VALUE


def take_value(table: Any, config: Mapping[str, Any], sample: bool = False) -> Any:
    """The value, as JSON has it. A ``ValueError`` when there is none, or it is of another type: nothing is converted,
    but for a number without decimals, which is of both types."""
    measure, column, kind = config["measure"], config.get("column"), config["type"]
    if measure == ONLY:
        require_columns(table, [column], "a value")
        if eng.shape(table)[0] != 1:
            raise ValueError(f"The table has {eng.shape(table)[0]} rows, and there is an only value in a table of one: "
                             "choose how to take it out of them")
    else:
        broom = Broom(eng.copy_df(table))
        _apply_at(broom, [{"function": "aggregate", "args": [], "kwargs": {
            "aggs": [{"func": measure, "alias": VALUE, **({} if column is None else {"column": column})}]}}], 0, sample)
        table, column = broom.get_df(), VALUE
    cell = table[column][0] if eng.is_polars(table) else table[column].iloc[0]
    found = plain(cell)
    if found is None:
        raise ValueError("There is no value: the table is empty, or all of it is missing")
    if kind == "integer" and isinstance(found, float) and found.is_integer():
        found = int(found)
    if isinstance(cell, datetime.date) != (kind == "date") or not is_of_type(found, kind):
        raise ValueError(f"The value {found!r} is not of the type {kind}")
    return float(found) if kind == "float" else found


def measure(table: Any, source: Mapping[str, Any], sample: bool = False) -> Any:
    """The value of a measure of a table: what a ``value`` node with that configuration would take."""
    column = source.get("column")
    if source["measure"] == "size":
        rows = eng.shape(table)[0]
        return float(rows) if source["type"] == "float" else rows
    return take_value(table[[column]] if column in eng.columns(table) else table, source, sample)


def value_table(value: Any, kind: str, engine: str) -> Any:
    """The table that holds a value."""
    data: Dict[str, Any] = {VALUE: [datetime.date.fromisoformat(value) if kind == "date" else value]}
    if engine == eng.POLARS:
        import polars as pl

        return pl.DataFrame(data)
    return pd.DataFrame({VALUE: pd.to_datetime(data[VALUE])} if kind == "date" else data)
