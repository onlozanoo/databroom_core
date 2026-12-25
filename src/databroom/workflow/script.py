"""What the Databroom scripts made from a workflow call, besides the operations: each function works on the table of
pandas or of polars it is given.

The scripts made for pandas or for polars have these same functions inside, so they do not need Databroom.
"""

from importlib import import_module
from typing import Any, Dict, Iterable, List, Optional, Tuple

from databroom.core import engine as eng
from databroom.core.backends._flow import chosen_branch, written


def _flow(table: Any) -> Any:
    return import_module(f"databroom.core.backends.{eng.detect_backend(table)}.flow")


def only_value(table: Any, column: str, kind: str) -> Any:
    """The value of the only row of a table, of the type ``kind`` (``"integer"``, ``"float"``, ``"string"``,
    ``"bool"`` or ``"date"``). An error when there is none."""
    return _flow(table).only_value(table, column, kind)


def kind_of_column(table: Any, column: str) -> str:
    """What a column has: ``"integer"``, ``"float"``, ``"text"``, ``"datetime"``, ``"boolean"``, …"""
    return _flow(table).kind_of_column(table, column)


def join_present(tables: List[Any], how: str = "vertical", align: str = "strict",
                 source_column: Optional[str] = None) -> Any:
    """The tables of the branches that ran, together; those that did not are ``None``."""
    there = next((table for table in tables if table is not None), None)
    return None if there is None else _flow(there).join_present(tables, how, align, source_column)


def with_expected(table: Any, expected: List[Dict[str, str]]) -> Any:
    """The table with the expected columns (``{"name", "type"}``) first, in their order: one that is not there is
    added, all of it missing."""
    return _flow(table).with_expected(table, expected)


def each_group(table: Any, column: str, kind: str, most: int) -> Iterable[Tuple[Any, Any]]:
    """``(value, its rows)`` for each value of a column, in the order they appear. An error when there are none, or
    more than ``most``."""
    return _flow(table).each_group(table, column, kind, most)


def stack_rounds(given: List[Tuple[Any, Any]], align: str = "strict", column: Optional[str] = None,
                 kind: str = "string", grouped_by: Optional[str] = None) -> Any:
    """The rows that each round of a loop gave, one after the other. ``column``: the one that says which round each
    comes from."""
    return _flow(given[0][1]).stack_rounds(given, align, column, kind, grouped_by)


def rounds_side_by_side(given: List[Tuple[Any, Any]], value: str, keys: List[str]) -> Any:
    """A column for each round of a loop, with what it has in ``value`` for each different ``keys``."""
    return _flow(given[0][1]).rounds_side_by_side(given, value, keys)


def check_rules(found: Any, rules: List[Dict[str, Any]], name: str, table: Any = None) -> Any:
    """What the rules of a table gave, a row for each one; an error when a critical one is not met. ``found``: what
    ``validate`` says in its mode ``"summary"``; without it (every rule is about the whole table), ``table``."""
    return _flow(table if found is None else found).check_rules(found, rules, name)


__all__ = ["check_rules", "chosen_branch", "each_group", "join_present", "kind_of_column", "only_value",
           "rounds_side_by_side", "stack_rounds", "with_expected", "written"]
