"""What the decisions of a workflow leave out, and the nodes where its branches come together again. (An output of a
loop that none of its rounds gave anything for leaves out what comes after it, as if it were a branch.)

A node that lacks something it needs because a decision chose another output is left out too, and so is what only feeds
nodes left out: nothing is computed that nobody will use. Two nodes say that they can go on without a branch: a
``select`` gives the table of the only branch that ran, and a ``concat`` with ``config.allow_skipped`` joins those that
did. ``config.expected_columns`` says in both which columns the result always has, whichever branch ran::

    {"kind": "select", "config": {"optional": false, "expected_columns": [{"name": "fee", "type": "float"}]}}
"""

import copy
from dataclasses import dataclass, replace
from typing import Any, Dict, Iterable, List, Mapping, Optional, Sequence, Set, Tuple

import numpy as np
import pandas as pd

from databroom.core import engine as eng
from databroom.core.backends.common import DTYPE_CATEGORIES
from databroom.core.ops._common import column_category
from databroom.workflow.decisions import DECISION_KINDS

SELECT = "select"
ALLOW_SKIPPED, EXPECTED = "allow_skipped", "expected_columns"
# Connections of a node that say nothing of whether it runs
_ALTERNATIVE = "fallback"

Edges = Mapping[str, Sequence[Mapping[str, Any]]]  # node -> the connections into it (bindings to values too)


def joins_branches(node: Mapping[str, Any]) -> bool:
    """Whether a node goes on without the tables of the branches that were left out."""
    return node["kind"] == SELECT or node["kind"] == "combine" and node["config"].get(ALLOW_SKIPPED) is True


def _is_table(edge: Mapping[str, Any]) -> bool:
    return not edge["to"]["port"].startswith("binding:")


@dataclass(frozen=True)
class Omission:
    """Why a node is left out: ``decision`` chose another output than ``port``, or is a loop that gave nothing there.
    ``inside``: the decision next to the node is one of those left out, so that nobody asked it."""

    decision: str
    port: str
    inside: bool = False


class Branches:
    """What is left out in a run, as its decisions are known.

    ``order``: every node, each after those it depends on; ``into``: the connections into each one; ``planned``: those
    that run; ``asked``: those that somebody asked for, which run although nothing uses them. ``shown``: in a preview,
    the one node to see: when a decision leaves it out, the preview goes on as if it had been chosen."""

    def __init__(self, nodes: Mapping[str, Mapping[str, Any]], order: Sequence[str], into: Edges,
                 planned: Iterable[str], asked: Iterable[str] = (), shown: Optional[str] = None):
        self.nodes, self._order, self._into = nodes, order, into
        self._asked, self._shown = set(asked), shown
        self._users: Dict[str, List[str]] = {node_id: [] for node_id in planned}
        for node_id in self._users:
            for edge in into.get(node_id, ()):
                if edge["from"]["node"] in self._users:
                    self._users[edge["from"]["node"]].append(node_id)
        self.chosen: Dict[str, str] = {}  # decision -> the output it chose
        self._empty: Dict[str, Set[str]] = {}  # loop -> its outputs that gave nothing
        self._supposed: Dict[str, str] = {}  # the same as ``chosen``, where the preview goes on as if it were another
        self._left: Dict[str, Omission] = {}
        self._really: Dict[str, Omission] = {}

    def undecided(self) -> "Branches":
        """The same, when nothing is known of what the decisions choose."""
        found = copy.copy(self)
        found.chosen, found._empty, found._supposed, found._left, found._really = {}, {}, {}, {}, {}
        return found

    def decided(self, node_id: str, port: str) -> None:
        """A decision chose one of its outputs."""
        self.chosen[node_id] = port
        self._update()

    def gave_nothing(self, node_id: str, ports: Iterable[str]) -> None:
        """A loop is done, and none of its rounds gave anything for some of its outputs."""
        self._empty[node_id] = set(ports)
        self._update()

    def _update(self) -> None:
        before = dict(self._supposed)
        lost = self._lacking({**self.chosen, **self._supposed})
        while self._shown in lost:
            omission = lost[self._shown]
            if omission.decision in self._supposed or omission.decision in self._empty:
                # it would need two branches of the same decision, or something that there is not
                self._supposed = before
                lost = self._lacking({**self.chosen, **self._supposed})
                break
            self._supposed[omission.decision] = omission.port
            lost = self._lacking({**self.chosen, **self._supposed})
        self._left = {**lost, **self._unused(lost)}
        self._really = self._lacking(self.chosen) if self._supposed else self._left

    def left_out(self, node_id: str) -> Optional[Omission]:
        """Why a node does not run, or ``None`` when it does."""
        return self._left.get(node_id)

    def not_chosen(self, node_id: str) -> Optional[Omission]:
        """Why a node that a preview shows would not run."""
        return self._really.get(node_id)

    def arrives(self, edge: Mapping[str, Any]) -> bool:
        """Whether something comes through a connection."""
        return self._lost(edge, self._left, {**self.chosen, **self._supposed}) is None

    def _lost(self, edge: Mapping[str, Any], left: Mapping[str, Omission],
              chosen: Mapping[str, str]) -> Optional[Omission]:
        origin, port = edge["from"]["node"], edge["from"]["port"]
        if origin in left:
            return left[origin]
        if port in self._empty.get(origin, ()):
            return Omission(origin, port)
        return Omission(origin, port) if origin in chosen and chosen[origin] != port else None

    def _lacking(self, chosen: Mapping[str, str]) -> Dict[str, Omission]:
        """The nodes that lack something they need."""
        found: Dict[str, Omission] = {}
        for node_id in self._order:
            node = self.nodes[node_id]
            tables: List[Optional[Omission]] = []
            omission: Optional[Omission] = None
            for edge in self._into.get(node_id, ()):
                if edge["to"]["port"] == _ALTERNATIVE:
                    continue
                lost = self._lost(edge, found, chosen)
                if joins_branches(node) and _is_table(edge):
                    tables.append(lost)
                elif lost is not None and omission is None:
                    omission = lost
            if omission is None and tables and all(tables):
                if node["kind"] != SELECT or node["config"].get("optional") or all(
                        item is not None and item.inside for item in tables):
                    omission = tables[0]
            if omission is not None:
                found[node_id] = replace(omission, inside=True) if node["kind"] in DECISION_KINDS else omission
        return found

    def _unused(self, lost: Mapping[str, Omission]) -> Dict[str, Omission]:
        """The nodes that only feed others that are left out."""
        found: Dict[str, Omission] = {}
        for node_id in reversed(self._order):
            users = self._users.get(node_id)
            if not users or node_id in lost or node_id in self._asked:
                continue
            reasons = [lost.get(user) or found.get(user) for user in users]
            if reasons[0] is not None and all(reasons):
                found[node_id] = reasons[0]
        return found


# ---------------------------------------------------------------------------
# The order: decisions before what may not be needed
# ---------------------------------------------------------------------------

def _reaches(start: str, target: str, forward: Mapping[str, Set[str]]) -> bool:
    seen, pending = {start}, [start]
    while pending:
        for node_id in forward.get(pending.pop(), ()):
            if node_id == target:
                return True
            if node_id not in seen:
                seen.add(node_id)
                pending.append(node_id)
    return False


def may_leave_out(nodes: Mapping[str, Mapping[str, Any]], order: Sequence[str], into: Edges) -> Dict[str, Set[str]]:
    """The decisions that may leave out each node, whatever they choose: what :class:`Branches` could find."""
    found: Dict[str, Set[Tuple[str, bool]]] = {}  # with whether the decision next to the node would be left out too
    for node_id in order:
        node, own = nodes[node_id], set()
        tables: List[Set[Tuple[str, bool]]] = []
        for edge in into.get(node_id, ()):
            origin = edge["from"]["node"]
            if edge["to"]["port"] == _ALTERNATIVE:
                continue
            by = set(found.get(origin, ()))
            if nodes.get(origin, {}).get("kind") in DECISION_KINDS:
                by = {(decision, True) for decision, _ in by} | {(origin, False)}
            if joins_branches(node) and _is_table(edge):
                tables.append({item for item in by if item[1]} if node["kind"] == SELECT
                              and not node["config"].get("optional") else by)
            else:
                own |= by
        found[node_id] = own.union(*tables) if all(tables) else own
    return {node_id: {decision for decision, _ in by} for node_id, by in found.items()}


def decisions_first(order: Sequence[str], pairs: Iterable[Tuple[str, str]], before: Mapping[str, Set[str]],
                    asked: Iterable[str] = ()) -> List[Tuple[str, str]]:
    """``(decision, node)`` for each node that only feeds what the decision may leave out, so that it waits to know
    whether anybody needs it. ``order``: the nodes that run, each after those it depends on by ``pairs``; ``before``:
    :func:`may_leave_out`."""
    if not any(before.get(node_id) for node_id in order):
        return []
    asked = set(asked)
    forward: Dict[str, Set[str]] = {node_id: set() for node_id in order}
    for origin, node_id in pairs:
        if origin in forward and node_id in forward:
            forward[origin].add(node_id)
    waits: Dict[str, Set[str]] = {}
    for node_id in reversed(order):
        users = [before[user] | waits[user] for user in forward[node_id]]
        waits[node_id] = set().union(*users) if users and all(users) and node_id not in asked else set()
    found = []
    for node_id in sorted(order):  # by id: the same whatever the order was
        for decision in sorted(waits[node_id] - {node_id} - before[node_id]):
            if decision in forward and not _reaches(node_id, decision, forward):
                forward[decision].add(node_id)
                found.append((decision, node_id))
    return found


# ---------------------------------------------------------------------------
# The columns a result always has
# ---------------------------------------------------------------------------

def expected_problem(expected: Any) -> Optional[str]:
    """What is wrong with ``expected_columns``, if anything is."""
    if not isinstance(expected, list) or not expected:
        return f"'{EXPECTED}' is a list of {{\"name\", \"type\"}}, at least one"
    names = []
    for column in expected:
        if not isinstance(column, dict) or not isinstance(column.get("name"), str) or not column["name"]:
            return f"'{EXPECTED}': each column needs its 'name'"
        if column.get("type") not in DTYPE_CATEGORIES:
            return f"'{EXPECTED}': the 'type' of '{column['name']}' is one of {', '.join(DTYPE_CATEGORIES)}"
        names.append(column["name"])
    twice = next((name for name in names if names.count(name) > 1), None)
    return None if twice is None else f"'{EXPECTED}': '{twice}' is there twice"


def _missing_pandas(kind: str, index: Any) -> pd.Series:
    dtype: Any = {"numeric": "float64", "float": "float64", "integer": "Int64", "boolean": "boolean",
                  "datetime": "datetime64[ns]", "category": "category"}.get(kind)
    return pd.Series([None] * len(index), index=index, dtype=pd.Series(["text"]).dtype if dtype is None else dtype)


def _missing_polars(kind: str) -> Any:
    import polars as pl

    return {"numeric": pl.Float64, "float": pl.Float64, "integer": pl.Int64, "boolean": pl.Boolean,
            "datetime": pl.Datetime("us"), "category": pl.Categorical}.get(kind, pl.String)


def with_places(table: Any, column: str, parts: Sequence[Tuple[str, int]]) -> Any:
    """The rows of several tables, one after the other, with the name of the one each comes from. ``parts``: the name
    and the rows of each table."""
    if column in eng.columns(table):
        raise ValueError(f"source_column '{column}' already exists")
    labels = np.repeat(np.array([name for name, _ in parts], dtype=object), [rows for _, rows in parts])
    if eng.is_polars(table):
        import polars as pl

        return table.with_columns(pl.Series(column, labels.tolist(), dtype=pl.String))
    return table.assign(**{column: pd.Series(labels, index=table.index, dtype=pd.Series(["text"]).dtype)})


def _fits(table: Any, name: str, kind: str) -> bool:
    actual = column_category(table, name)
    if actual == kind or kind in ("numeric", "float") and actual in ("integer", "float"):
        return True
    return bool(table[name].is_null().all() if eng.is_polars(table) else table[name].isna().all())


def with_expected(table: Any, expected: Sequence[Mapping[str, str]]) -> Any:
    """The table with the expected columns first, in their order, and any other after them. One that is not there is
    added, all of it missing; ``ValueError`` when one is there with another type: nothing is converted."""
    names = [str(name) for name in eng.columns(table)]
    wrong = [f"'{column['name']}' is {column_category(table, column['name'])} and not {column['type']}"
             for column in expected if column["name"] in names and not _fits(table, column["name"], column["type"])]
    if wrong:
        raise ValueError(f"The columns are not of the expected types: {'; '.join(wrong)}")
    order = [column["name"] for column in expected] + [
        name for name in names if name not in {column["name"] for column in expected}]
    absent = [column for column in expected if column["name"] not in names]
    if eng.is_polars(table):
        import polars as pl

        return table.with_columns([pl.lit(None, dtype=_missing_polars(column["type"])).alias(column["name"])
                                   for column in absent]).select(order)
    if absent:
        table = pd.concat([table, *(_missing_pandas(column["type"], table.index).rename(column["name"])
                                    for column in absent)], axis=1)
    return table[order]
