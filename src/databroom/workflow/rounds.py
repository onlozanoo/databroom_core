"""The rounds of a loop: which ones there are, the table of each one, and what they give together.

The order is always that of the rounds (the groups as they appear, the values as they are listed, the tables as they
are connected), whichever ends first.
"""

import datetime
from dataclasses import dataclass
from typing import Any, Callable, List, Mapping, Optional, Sequence, Tuple

import numpy as np
import pandas as pd

from databroom.core import engine as eng
from databroom.core import registry
from databroom.core.ops._common import require_columns
from databroom.workflow.loops import COLUMNS, DEFAULT_ROUNDS, GROUPS, ROWS
from databroom.workflow.model import is_of_type
from databroom.workflow.parameters import plain
from databroom.workflow.show import said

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


def _codes(table: Any, column: str) -> Tuple[Any, List[Any]]:
    """``(the group of each row, the values of the groups)``, in the order they appear; the missing ones are one."""
    if eng.is_polars(table):
        import polars as pl

        cells = table[column].fill_nan(None) if table[column].dtype.is_float() else table[column]
        found = cells.unique(maintain_order=True)
        codes = cells.to_frame("v").join(found.to_frame("v").with_row_index("i"), on="v", how="left",
                                         nulls_equal=True, maintain_order="left")["i"]
        return codes.cast(pl.Int64).to_numpy(), found.to_list()
    codes, found = pd.factorize(table[column])
    values, missing = list(found), codes == -1
    if missing.any():
        before = codes[:int(missing.argmax())]
        place = int(before.max()) + 1 if len(before) else 0
        codes = np.where(missing, place, np.where(codes >= place, codes + 1, codes))
        values.insert(place, None)
    return codes, values


def _rows_of(table: Any, codes: Any, number: int) -> Any:
    if eng.is_polars(table):
        import polars as pl

        return table.filter(pl.Series(codes == number))
    return table.take(np.flatnonzero(codes == number)).reset_index(drop=True)


def find_rounds(over: Mapping[str, Any], tables: Sequence[Any], names: Sequence[str]) -> Rounds:
    """The rounds of a loop. ``tables``: the one it gets, or all those it goes over, whose names are ``names``."""
    if over["kind"] == GROUPS:
        table, column = tables[0], over["column"]
        require_columns(table, [column], "the groups of a loop")
        codes, cells = _codes(table, column)
        values = [_typed(column, over["type"], cell) for cell in cells]
        return Rounds(values, lambda number: _rows_of(table, codes, number))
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

def typed_column(values: Sequence[Any], kind: str, engine: str, name: str) -> Any:
    """A column with values of a type, as JSON has them."""
    if engine == eng.POLARS:
        import polars as pl

        types = {"float": pl.Float64, "integer": pl.Int64, "bool": pl.Boolean, "date": pl.Date}
        return pl.Series(name, [datetime.date.fromisoformat(value) if kind == "date" and value is not None else value
                                for value in values], dtype=types.get(kind, pl.String))
    if kind == "date":
        return pd.Series(pd.to_datetime(pd.Series(list(values), dtype="object")), name=name, dtype="datetime64[ns]")
    lacks = any(value is None for value in values)
    dtype: Any = {"float": "float64", "integer": "Int64" if lacks else "int64",
                  "bool": "boolean" if lacks else "bool"}.get(kind, pd.Series(["text"]).dtype)
    return pd.Series(list(values), dtype=dtype, name=name)


def _repeated(column: Any, lengths: Sequence[int]) -> Any:
    """Each value of a column as many times as its round has rows."""
    places = np.repeat(np.arange(len(lengths)), lengths)
    return column[places] if eng.is_polars(column.to_frame()) else column.take(places).reset_index(drop=True)


def _with_first(table: Any, column: Any) -> Any:
    """The table with one more column, before the others."""
    if eng.is_polars(table):
        return table.insert_column(0, column)
    table = table.copy(deep=False)
    table.index = pd.RangeIndex(len(table))
    table.insert(0, column.name, column)
    return table


def _same_engine(given: Given) -> Tuple[List[Any], List[Any], str]:
    engine = eng.detect_backend(given[0][1])
    return [value for value, _ in given], [eng.convert(table, engine) for _, table in given], engine


def stacked(config: Mapping[str, Any], over: Mapping[str, Any], kind: str, given: Given) -> Any:
    """The rows of all the rounds, one after the other, and in ``round_column`` which one each comes from."""
    values, tables, engine = _same_engine(given)
    name = config.get("round_column")
    have = [name in eng.columns(table) for table in tables] if name else []
    own = name == over.get("column") and all(have)  # the column that made the groups is there already
    if any(have) and not own:
        raise ValueError(f"The table of the round '{said(values[have.index(True)])}' has a column '{name}' already: "
                         "give another name to the one that says the round")
    table = tables[0] if len(tables) == 1 else registry.get("concat").impl(
        tables[0], others=tables[1:], how="vertical", align=config.get("align", "strict"))
    if not name or own:
        return table
    return _with_first(eng.copy_df(table), _repeated(typed_column(values, kind, engine, name),
                                                     [eng.shape(part)[0] for part in tables]))


def _fuller(column: pd.Series) -> pd.Series:
    """A column of pandas that can have missing values without becoming another thing."""
    kind = {"i": "Int64", "u": "Int64", "b": "boolean"}.get(getattr(column.dtype, "kind", ""))
    return column.astype(kind) if kind and isinstance(column.dtype, np.dtype) else column


def _beside_pandas(tables: Sequence[Any], keys: List[str], value: str, names: List[str]) -> Any:
    if not keys:
        return pd.concat([table[value].reset_index(drop=True).rename(name) for table, name in zip(tables, names)],
                         axis=1)
    rows = pd.concat([table[keys] for table in tables], ignore_index=True)
    groups = rows.groupby(keys, dropna=False, sort=False).ngroup().to_numpy()
    first = ~pd.Series(groups).duplicated().to_numpy()
    order = groups[first]
    place = np.empty(len(order), dtype=int)  # the groups of ``ngroup`` are numbered, in any order
    place[order] = np.arange(len(order))
    found, start = rows[first].reset_index(drop=True), 0
    for table, name in zip(tables, names):
        at = place[groups[start:start + len(table)]]
        start += len(table)
        column = table[value] if len(at) == len(found) else _fuller(table[value])
        found[name] = pd.Series(column.array, index=at).reindex(range(len(found)))
    return found


def _beside_polars(tables: Sequence[Any], keys: List[str], value: str, names: List[str]) -> Any:
    import polars as pl

    if not keys:
        return pl.DataFrame([table[value].alias(name) for table, name in zip(tables, names)])
    found = pl.concat([table.select(keys) for table in tables], how="vertical_relaxed").unique(maintain_order=True)
    types = {key: found.schema[key] for key in keys}
    for table, name in zip(tables, names):
        found = found.join(table.select(*(pl.col(key).cast(types[key]) for key in keys), pl.col(value).alias(name)),
                           on=keys, how="left", nulls_equal=True, maintain_order="left")
    return found


def side_by_side(config: Mapping[str, Any], given: Given) -> Any:
    """A column for each round, with what it has in ``value`` for each different ``keys``; what a round does not have
    is missing. Without ``keys``, each round has a table of one row."""
    values, tables, _ = _same_engine(given)
    keys, value = list(config.get("keys", [])), config["value"]
    names = [said(own) for own in values]
    twice = next((name for name in names if names.count(name) > 1 or name in keys), None)
    if twice is not None:
        raise ValueError(f"Two columns would be called '{twice}': each round gives one with its own name")
    for name, table in zip(names, tables):
        require_columns(table, [*keys, value], f"the round '{name}'")
        rows = eng.shape(table)[0]
        if not keys and rows != 1:
            raise ValueError(f"The round '{name}' gives {rows} rows, and with a column for each round and no 'keys' it "
                             "has to be one: say which columns tell the rows apart")
        if keys and eng.shape(table.select(keys).unique() if eng.is_polars(table)
                              else table[keys].drop_duplicates())[0] < rows:
            raise ValueError(f"The round '{name}' has several rows with the same {', '.join(keys)}: there would be "
                             "more than one value for the same place")
    beside = _beside_polars if eng.is_polars(tables[0]) else _beside_pandas
    return beside(tables, keys, value, names)


def together(config: Mapping[str, Any], over: Mapping[str, Any], kind: str, given: Given) -> Any:
    """What an output of a loop gives, from the tables of its rounds."""
    if config.get("shape", ROWS) == COLUMNS:
        return side_by_side(config, given)
    return stacked(config, over, kind, given)


def without_rounds(config: Mapping[str, Any], over: Mapping[str, Any], kind: str, table: Any) -> Any:
    """The same when there are no rounds: the columns, and no rows. ``table``: what the body gives without data."""
    table = eng.head(table, 0)
    if config.get("shape", ROWS) == ROWS:
        return stacked(config, over, kind, [(None, table)])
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
    made = [typed_column(values, own, engine, name) for name, values, own in columns]
    if engine == eng.POLARS:
        import polars as pl

        return pl.DataFrame(made)
    return pd.concat(made, axis=1)
