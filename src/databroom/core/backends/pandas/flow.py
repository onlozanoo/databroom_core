# databroom/core/backends/pandas/flow.py
"""pandas implementations of what a workflow does around its operations (see ``backends/_flow.py``)."""

from typing import Any, Dict, Iterable, List, Optional, Tuple

import numpy as np
import pandas as pd

from databroom.core.backends._flow import (check_round, check_side_by_side, round_names, rules_report, stack_plan,
                                           stop_when_unmet, typed_value)
from databroom.core.backends.common import dtype_category
from databroom.core.backends.pandas.multi import concat


def kind_of_column(table: pd.DataFrame, column: str) -> str:
    """Portable category of a column; a text column with something that is not text is "mixed"."""
    kind = dtype_category(table[column].dtype)
    if kind == "text":
        values = table[column].dropna()
        if len(values) and not values.map(lambda value: isinstance(value, str)).all():
            return "mixed"
    return kind


def text_dtype() -> Any:
    """The type that pandas gives to a column of texts."""
    return pd.Series(["text"]).dtype


# -- values --------------------------------------------------------------------------------------------

def only_value(table: pd.DataFrame, column: str, kind: str) -> Any:
    """The value of the only row of a table, of the type ``kind``. An error when there is none."""
    if len(table) != 1:
        raise ValueError(f"The table has {len(table)} rows, and there is an only value in a table of one")
    value = typed_value(table[column].iloc[0], kind, f"The value of '{column}'")
    if value is None:
        raise ValueError(f"There is no value in '{column}': the table is empty, or all of it is missing")
    return value


def typed_column(values: List[Any], kind: str, name: str) -> pd.Series:
    """A column with values of a type."""
    if kind == "date":
        return pd.Series(pd.to_datetime(pd.Series(list(values), dtype="object")), name=name, dtype="datetime64[ns]")
    lacks = any(value is None for value in values)
    dtype = {"float": "float64", "integer": "Int64" if lacks else "int64",
             "bool": "boolean" if lacks else "bool"}.get(kind, text_dtype())
    return pd.Series(list(values), dtype=dtype, name=name)


def value_table(value: Any, kind: str, name: str = "value") -> pd.DataFrame:
    """The table of one row and one column that holds a value."""
    return pd.DataFrame({name: pd.to_datetime([value]) if kind == "date" else [value]})


# -- branches ------------------------------------------------------------------------------------------

def stack(tables: List[pd.DataFrame], align: str = "strict") -> pd.DataFrame:
    """The rows of several tables, one after the other."""
    columns, casts = stack_plan([list(table.columns) for table in tables],
                                lambda number, column: kind_of_column(tables[number], column), align, None)
    return concat(tables, [""] * len(tables), "vertical", columns, None, casts)


def with_places(table: pd.DataFrame, column: str, parts: List[Tuple[str, int]]) -> pd.DataFrame:
    """The rows of several tables, one after the other, with the name of the one each comes from. ``parts``: the name
    and the rows of each table."""
    if column in table.columns:
        raise ValueError(f"source_column '{column}' already exists")
    labels = np.repeat(np.array([name for name, _ in parts], dtype=object), [rows for _, rows in parts])
    return table.assign(**{column: pd.Series(labels, index=table.index, dtype=text_dtype())})


def join_present(tables: List[Optional[pd.DataFrame]], how: str = "vertical", align: str = "strict",
                 source_column: Optional[str] = None) -> Optional[pd.DataFrame]:
    """The tables of the branches that ran, together; those that did not are ``None``."""
    there = [(place, table) for place, table in enumerate(tables) if table is not None]
    if not there:
        return None
    found = [table for _, table in there]
    if len(found) == 1:
        result = found[0].copy()
    elif how == "horizontal":
        check_side_by_side([list(table.columns) for table in found], [len(table) for table in found])
        result = concat(found, [""] * len(found), how, [], None, {})
    else:
        result = stack(found, align)
    if not source_column:
        return result
    return with_places(result, source_column,
                       [(f"_input{place}" if place else "main", len(table)) for place, table in there])


def missing_column(kind: str, index: Any) -> pd.Series:
    """A column of a type with nothing in it."""
    dtype = {"numeric": "float64", "float": "float64", "integer": "Int64", "boolean": "boolean",
             "datetime": "datetime64[ns]", "category": "category"}.get(kind, text_dtype())
    return pd.Series([None] * len(index), index=index, dtype=dtype)


def with_expected(table: pd.DataFrame, expected: List[Dict[str, str]]) -> pd.DataFrame:
    """The table with the expected columns first, in their order, and any other after them. One that is not there is
    added, all of it missing; an error when one is there with another type: nothing is converted."""
    names, wrong = list(table.columns), []
    for column in expected:
        name, kind = column["name"], column["type"]
        actual = kind_of_column(table, name) if name in names else kind
        fits = actual == kind or kind in ("numeric", "float") and actual in ("integer", "float")
        if not fits and not table[name].isna().all():
            wrong.append(f"'{name}' is {actual} and not {kind}")
    if wrong:
        raise ValueError(f"The columns are not of the expected types: {'; '.join(wrong)}")
    wanted = [column["name"] for column in expected]
    absent = [missing_column(column["type"], table.index).rename(column["name"])
              for column in expected if column["name"] not in names]
    if absent:
        table = pd.concat([table, *absent], axis=1)
    return table[wanted + [name for name in names if name not in wanted]]


# -- the rounds of a loop ------------------------------------------------------------------------------

def group_codes(table: pd.DataFrame, column: str) -> Tuple[Any, List[Any]]:
    """``(the group of each row, the values of the groups)``, in the order they appear; the missing ones are one."""
    codes, found = pd.factorize(table[column])
    values, missing = list(found), codes == -1
    if missing.any():
        before = codes[:int(missing.argmax())]
        place = int(before.max()) + 1 if len(before) else 0
        codes = np.where(missing, place, np.where(codes >= place, codes + 1, codes))
        values.insert(place, None)
    return codes, values


def rows_of_group(table: pd.DataFrame, codes: Any, number: int) -> pd.DataFrame:
    """The rows of the group ``number``."""
    return table.take(np.flatnonzero(codes == number)).reset_index(drop=True)


def each_group(table: pd.DataFrame, column: str, kind: str, most: int) -> Iterable[Tuple[Any, pd.DataFrame]]:
    """``(value, its rows)`` for each value of a column, in the order they appear. An error when there are none, or
    more than ``most``."""
    codes, cells = group_codes(table, column)
    if not 0 < len(cells) <= most:
        raise ValueError(f"There are {len(cells)} groups of '{column}', and there have to be from 1 to {most}")
    values = [typed_value(cell, kind, f"The column '{column}'") for cell in cells]
    return ((value, rows_of_group(table, codes, number)) for number, value in enumerate(values))


def stack_rounds(given: List[Tuple[Any, pd.DataFrame]], align: str = "strict", column: Optional[str] = None,
                 kind: str = "string", grouped_by: Optional[str] = None) -> pd.DataFrame:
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
    places = np.repeat(np.arange(len(tables)), [len(table) for table in tables])
    first = typed_column([value for value, _ in given], kind, column).take(places).reset_index(drop=True)
    result = result.copy(deep=False)
    result.index = pd.RangeIndex(len(result))
    result.insert(0, column, first)
    return result


def fuller(column: pd.Series) -> pd.Series:
    """A column that can have missing values without becoming another thing."""
    kind = {"i": "Int64", "u": "Int64", "b": "boolean"}.get(getattr(column.dtype, "kind", ""))
    return column.astype(kind) if kind and isinstance(column.dtype, np.dtype) else column


def rounds_side_by_side(given: List[Tuple[Any, pd.DataFrame]], value: str, keys: List[str]) -> pd.DataFrame:
    """A column for each round, with what it has in ``value`` for each different ``keys``; what a round does not have
    is missing. Without ``keys``, each round has a table of one row."""
    names, tables = round_names([own for own, _ in given], keys), [table for _, table in given]
    for name, table in zip(names, tables):
        needed = [*keys, value]
        check_round(name, list(table.columns), needed, keys, len(table), len(table[keys].drop_duplicates())
                    if keys and set(needed) <= set(table.columns) else 0)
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
        column = table[value] if len(at) == len(found) else fuller(table[value])
        found[name] = pd.Series(column.array, index=at).reindex(range(len(found)))
    return found


# -- the rules of a table ------------------------------------------------------------------------------

def report_frame(report: List[Dict[str, Any]]) -> pd.DataFrame:
    """What the rules gave as a table, a row for each one."""
    texts = ("check", "type", "columns", "severity", "reason")
    names = ["check", "type", "columns", "severity", "passed", "n_rows", "n_failed", "pct_failed", "reason"]
    return pd.DataFrame({name: [item[name] for item in report] for name in names}).astype({
        **{name: text_dtype() for name in texts}, "passed": "bool", "n_rows": "Int64", "n_failed": "Int64",
        "pct_failed": "float64"})


def check_rules(found: Optional[pd.DataFrame], rules: List[Dict[str, Any]], name: str) -> pd.DataFrame:
    """What the rules of a table gave; an error when a critical one is not met. ``found``: what the ones that look at
    rows gave (:func:`rules_report`)."""
    report = rules_report([] if found is None else found.to_dict("records"), rules)
    stop_when_unmet(report, name)
    return report_frame(report)
