# databroom/core/backends/polars/flow.py
"""polars implementations of what a workflow does around its operations (see ``backends/_flow.py``)."""

import datetime
from typing import Any, Dict, Iterable, List, Optional, Tuple

import polars as pl

from databroom.core.backends._flow import (check_round, check_side_by_side, round_names, rules_report, stack_plan,
                                           stop_when_unmet, typed_value)
from databroom.core.backends.common import dtype_category
from databroom.core.backends.polars.multi import concat
from databroom.core.backends.polars.table import missing_integers_as_float


def kind_of_column(table: pl.DataFrame, column: str) -> str:
    """Portable category of a column."""
    return dtype_category(table.schema[column])


# -- values --------------------------------------------------------------------------------------------

def only_value(table: pl.DataFrame, column: str, kind: str) -> Any:
    """The value of the only row of a table, of the type ``kind``. An error when there is none."""
    if table.height != 1:
        raise ValueError(f"The table has {table.height} rows, and there is an only value in a table of one")
    value = typed_value(table[column][0], kind, f"The value of '{column}'")
    if value is None:
        raise ValueError(f"There is no value in '{column}': the table is empty, or all of it is missing")
    return value


def typed_column(values: List[Any], kind: str, name: str) -> pl.Series:
    """A column with values of a type."""
    types = {"float": pl.Float64, "integer": pl.Int64, "bool": pl.Boolean, "date": pl.Date}
    return pl.Series(name, [datetime.date.fromisoformat(value) if kind == "date" and isinstance(value, str) else value
                            for value in values], dtype=types.get(kind, pl.String))


def value_table(value: Any, kind: str, name: str = "value") -> pl.DataFrame:
    """The table of one row and one column that holds a value."""
    return pl.DataFrame({name: [value]})


# -- branches ------------------------------------------------------------------------------------------

def stack(tables: List[pl.DataFrame], align: str = "strict") -> pl.DataFrame:
    """The rows of several tables, one after the other."""
    columns, casts = stack_plan([list(table.columns) for table in tables],
                                lambda number, column: kind_of_column(tables[number], column), align, None)
    return concat(tables, [""] * len(tables), "vertical", columns, None, casts)


def with_places(table: pl.DataFrame, column: str, parts: List[Tuple[str, int]]) -> pl.DataFrame:
    """The rows of several tables, one after the other, with the name of the one each comes from. ``parts``: the name
    and the rows of each table."""
    if column in table.columns:
        raise ValueError(f"source_column '{column}' already exists")
    labels = [name for name, rows in parts for _ in range(rows)]
    return table.with_columns(pl.Series(column, labels, dtype=pl.String))


def join_present(tables: List[Optional[pl.DataFrame]], how: str = "vertical", align: str = "strict",
                 source_column: Optional[str] = None) -> Optional[pl.DataFrame]:
    """The tables of the branches that ran, together; those that did not are ``None``."""
    there = [(place, table) for place, table in enumerate(tables) if table is not None]
    if not there:
        return None
    found = [table for _, table in there]
    if len(found) == 1:
        result = found[0]
    elif how == "horizontal":
        check_side_by_side([list(table.columns) for table in found], [table.height for table in found])
        result = missing_integers_as_float(concat(found, [""] * len(found), how, [], None, {}))
    else:
        result = missing_integers_as_float(stack(found, align))
    if not source_column:
        return result
    return with_places(result, source_column,
                       [(f"_input{place}" if place else "main", table.height) for place, table in there])


def missing_column(kind: str) -> Any:
    """The type of a column with nothing in it."""
    return {"numeric": pl.Float64, "float": pl.Float64, "integer": pl.Int64, "boolean": pl.Boolean,
            "datetime": pl.Datetime("us"), "category": pl.Categorical}.get(kind, pl.String)


def with_expected(table: pl.DataFrame, expected: List[Dict[str, str]]) -> pl.DataFrame:
    """The table with the expected columns first, in their order, and any other after them. One that is not there is
    added, all of it missing; an error when one is there with another type: nothing is converted."""
    names, wrong = list(table.columns), []
    for column in expected:
        name, kind = column["name"], column["type"]
        actual = kind_of_column(table, name) if name in names else kind
        fits = actual == kind or kind in ("numeric", "float") and actual in ("integer", "float")
        if not fits and not table[name].is_null().all():
            wrong.append(f"'{name}' is {actual} and not {kind}")
    if wrong:
        raise ValueError(f"The columns are not of the expected types: {'; '.join(wrong)}")
    wanted = [column["name"] for column in expected]
    absent = [pl.lit(None, dtype=missing_column(column["type"])).alias(column["name"])
              for column in expected if column["name"] not in names]
    return table.with_columns(absent).select(wanted + [name for name in names if name not in wanted])


# -- the rounds of a loop ------------------------------------------------------------------------------

def group_codes(table: pl.DataFrame, column: str) -> Tuple[Any, List[Any]]:
    """``(the group of each row, the values of the groups)``, in the order they appear; the missing ones are one."""
    cells = table[column].fill_nan(None) if table[column].dtype.is_float() else table[column]
    found = cells.unique(maintain_order=True)
    codes = cells.to_frame("v").join(found.to_frame("v").with_row_index("i"), on="v", how="left",
                                     nulls_equal=True, maintain_order="left")["i"]
    return codes.cast(pl.Int64).to_numpy(), found.to_list()


def rows_of_group(table: pl.DataFrame, codes: Any, number: int) -> pl.DataFrame:
    """The rows of the group ``number``."""
    return table.filter(pl.Series(codes == number))


def each_group(table: pl.DataFrame, column: str, kind: str, most: int) -> Iterable[Tuple[Any, pl.DataFrame]]:
    """``(value, its rows)`` for each value of a column, in the order they appear. An error when there are none, or
    more than ``most``."""
    codes, cells = group_codes(table, column)
    if not 0 < len(cells) <= most:
        raise ValueError(f"There are {len(cells)} groups of '{column}', and there have to be from 1 to {most}")
    values = [typed_value(cell, kind, f"The column '{column}'") for cell in cells]
    return ((value, rows_of_group(table, codes, number)) for number, value in enumerate(values))


def stack_rounds(given: List[Tuple[Any, pl.DataFrame]], align: str = "strict", column: Optional[str] = None,
                 kind: str = "string", grouped_by: Optional[str] = None) -> pl.DataFrame:
    """The rows that each round gave, one after the other. ``column``: the one that says which round each comes from
    (``grouped_by``: the column that made the rounds, which may be there already)."""
    tables = [table for _, table in given]
    have = [column in table.columns for table in tables] if column else []
    own = column == grouped_by and all(have)
    if any(have) and not own:
        raise ValueError(f"The table of a round has a column '{column}' already: give another name to the one that "
                         "says the round")
    result = tables[0] if len(tables) == 1 else stack(tables, align)
    if not column or own:
        return result
    values = typed_column([value for value, _ in given], kind, column)
    first = pl.concat([values.new_from_index(number, table.height) for number, table in enumerate(tables)])
    return result.select(first, pl.all())


def rounds_side_by_side(given: List[Tuple[Any, pl.DataFrame]], value: str, keys: List[str]) -> pl.DataFrame:
    """A column for each round, with what it has in ``value`` for each different ``keys``; what a round does not have
    is missing. Without ``keys``, each round has a table of one row."""
    names, tables = round_names([own for own, _ in given], keys), [table for _, table in given]
    for name, table in zip(names, tables):
        needed = [*keys, value]
        check_round(name, table.columns, needed, keys, table.height,
                    table.select(keys).unique().height if keys and set(needed) <= set(table.columns) else 0)
    if not keys:
        return pl.DataFrame([table[value].alias(name) for table, name in zip(tables, names)])
    found = pl.concat([table.select(keys) for table in tables], how="vertical_relaxed").unique(maintain_order=True)
    types = {key: found.schema[key] for key in keys}
    for table, name in zip(tables, names):
        found = found.join(table.select(*(pl.col(key).cast(types[key]) for key in keys), pl.col(value).alias(name)),
                           on=keys, how="left", nulls_equal=True, maintain_order="left")
    return found


# -- the rules of a table ------------------------------------------------------------------------------

def report_frame(report: List[Dict[str, Any]]) -> pl.DataFrame:
    """What the rules gave as a table, a row for each one."""
    types = {"passed": pl.Boolean, "n_rows": pl.Int64, "n_failed": pl.Int64, "pct_failed": pl.Float64}
    names = ["check", "type", "columns", "severity", "passed", "n_rows", "n_failed", "pct_failed", "reason"]
    return pl.DataFrame({name: [item[name] for item in report] for name in names},
                        schema={name: types.get(name, pl.String) for name in names})


def check_rules(found: Optional[pl.DataFrame], rules: List[Dict[str, Any]], name: str) -> pl.DataFrame:
    """What the rules of a table gave; an error when a critical one is not met. ``found``: what the ones that look at
    rows gave (:func:`rules_report`)."""
    report = rules_report([] if found is None else found.to_dicts(), rules)
    stop_when_unmet(report, name)
    return report_frame(report)
