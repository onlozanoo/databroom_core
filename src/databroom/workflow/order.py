"""In which order the nodes of a workflow are written in a script.

It says nothing of how the workflow runs, where what can go at once does. Three ways, kept in the file of the workflow
(``export_preferences``: ``{"order_mode", "preferred_order"}``):

- ``automatic``: always the same one for the same graph, with the nodes of a branch together.
- ``assisted``: the automatic one, but where several nodes could go, those of ``preferred_order`` go before.
- ``manual``: ``preferred_order`` is the whole order.

A preference never goes against what depends on what. When the graph changed after it was chosen, what no longer fits is
put right, and :class:`ExportOrder` says what that was.
"""

import heapq
from dataclasses import dataclass, field
from typing import Any, Dict, Iterable, List, Mapping, Sequence, Set, Tuple

from databroom.workflow.blocks import Needs, kept_open
from databroom.workflow.graph import plan_nodes, planned
from databroom.workflow.model import WorkflowDefinition, WorkflowError, parse_workflow

AUTOMATIC, ASSISTED, MANUAL = "automatic", "assisted", "manual"
ORDER_MODES = (AUTOMATIC, ASSISTED, MANUAL)
Pairs = Iterable[Tuple[str, str]]


@dataclass(frozen=True)
class ExportOrder:
    """The order in which the nodes are written.

    ``nodes``: all of them, each after those it depends on. ``choices``: for each node that was not the only one that
    could go in its place, the others. ``needs``: for each node, those that it has to go after. When the preference and
    the graph do not match: ``added``, the nodes that a manual order does not have; ``removed``, those it has and are
    not in the workflow; ``moved``, those that had to wait for something they depend on, which is after them there."""

    mode: str
    nodes: Tuple[str, ...]
    choices: Dict[str, Tuple[str, ...]] = field(default_factory=dict)
    added: Tuple[str, ...] = ()
    removed: Tuple[str, ...] = ()
    moved: Tuple[str, ...] = ()
    needs: Dict[str, Tuple[str, ...]] = field(default_factory=dict)

    @property
    def changed(self) -> bool:
        """Whether the preference had to be put right."""
        return bool(self.added or self.removed or self.moved)

    def to_dict(self) -> Dict[str, Any]:
        """The order as JSON data."""
        return {"mode": self.mode, "nodes": list(self.nodes),
                "choices": {node_id: list(others) for node_id, others in self.choices.items()},
                "needs": {node_id: list(others) for node_id, others in self.needs.items()},
                "added": list(self.added), "removed": list(self.removed), "moved": list(self.moved),
                "changed": self.changed}


def _wrong(message: str, node_id: Any = None) -> WorkflowError:
    return WorkflowError("invalid_order", message, node_id)


def _preference(workflow: WorkflowDefinition) -> Tuple[str, List[str]]:
    given = workflow.document.get("export_preferences", {})
    mode, order = given.get("order_mode") or AUTOMATIC, given.get("preferred_order") or []
    if mode not in ORDER_MODES:
        raise _wrong(f"'export_preferences.order_mode' is one of {', '.join(ORDER_MODES)}")
    if not isinstance(order, list) or not all(isinstance(item, str) for item in order):
        raise _wrong("'export_preferences.preferred_order' is a list with the ids of the nodes")
    return mode, list(dict.fromkeys(order))


class _Waiting:
    """The nodes that are not placed yet, and which of them could be the next one."""

    def __init__(self, nodes: Iterable[str], pairs: Pairs):
        self.left = {node_id: 0 for node_id in nodes}
        self.after: Dict[str, List[str]] = {node_id: [] for node_id in self.left}
        for before, node_id in set(pairs):
            if before in self.left and node_id in self.left:
                self.left[node_id] += 1
                self.after[before].append(node_id)
        self.ready: Set[str] = {node_id for node_id, count in self.left.items() if not count}

    def place(self, node_id: str) -> None:
        self.ready.discard(node_id)
        for other in self.after[node_id]:
            self.left[other] -= 1
            if not self.left[other]:
                self.ready.add(other)


def _together(workflow: WorkflowDefinition, wanted: Set[str], pairs: List[Tuple[str, str]], plan: Sequence[str],
              targets: Sequence[str], preferred: Sequence[str] = ()) -> List[str]:
    """The automatic order: what goes in the same block, and what uses what was just made, one after the other. Where
    several could go, those of ``preferred`` go before."""
    needs, waiting = Needs(workflow, plan, targets), _Waiting(wanted, pairs)
    rank = {node_id: place for place, node_id in enumerate(preferred)}
    used_by: Dict[str, Set[str]] = {node_id: set() for node_id in wanted}
    for before, node_id in pairs:
        if before in used_by:
            used_by[before].add(node_id)
    order: List[str] = []
    while waiting.ready:
        last = order[-1] if order else None
        now = needs.of(last) if last else ()

        def cost(node_id: str) -> Tuple[int, int, int, int, str]:
            own = needs.of(node_id)
            shared = kept_open(now, own)
            return (rank.get(node_id, len(rank)), len(now) - shared, len(own) - shared,
                    int(last is None or node_id not in used_by[last]), node_id)

        chosen = min(waiting.ready, key=cost)
        order.append(chosen)
        waiting.place(chosen)
    return order


def _by_preference(wanted: Set[str], pairs: List[Tuple[str, str]], plan: Sequence[str],
                   preferred: Sequence[str]) -> List[str]:
    """The nodes in the preferred order as far as what they depend on lets them. One that is not in it goes right
    after what it needs, or right before what needs it."""
    rank: Dict[str, Tuple[int, int, str]] = {node_id: (place, 0, node_id) for place, node_id in enumerate(preferred)
                                             if node_id in wanted}
    before: Dict[str, List[str]] = {node_id: [] for node_id in wanted}
    after: Dict[str, List[str]] = {node_id: [] for node_id in wanted}
    for one, other in pairs:
        if one in wanted and other in wanted:
            before[other].append(one)
            after[one].append(other)
    for node_id in plan:
        if node_id in rank:
            continue
        if before[node_id]:
            place, step, _ = max(rank[other] for other in before[node_id])
            rank[node_id] = place, step + 1, node_id
        else:
            using = [rank[other][0] for other in after[node_id] if other in rank]
            rank[node_id] = (min(using) if using else len(preferred)), -1, node_id
    waiting = _Waiting(wanted, pairs)
    ready = [rank[node_id] for node_id in waiting.ready]
    heapq.heapify(ready)
    order: List[str] = []
    while ready:
        chosen = heapq.heappop(ready)[2]
        order.append(chosen)
        known = set(waiting.ready)
        waiting.place(chosen)
        for node_id in waiting.ready - known:
            heapq.heappush(ready, rank[node_id])
    return order


def _choices(order: Sequence[str], pairs: List[Tuple[str, str]]) -> Dict[str, Tuple[str, ...]]:
    waiting, found = _Waiting(order, pairs), {}
    for node_id in order:
        others = tuple(sorted(waiting.ready - {node_id}))
        if others:
            found[node_id] = others
        waiting.place(node_id)
    return found


def _needed(order: Sequence[str], pairs: List[Tuple[str, str]]) -> Dict[str, Tuple[str, ...]]:
    before: Dict[str, Set[str]] = {}
    written = set(order)
    for one, other in pairs:
        if one in written and other in written:
            before.setdefault(other, set()).add(one)
    return {node_id: tuple(one for one in order if one in before[node_id]) for node_id in order if node_id in before}


def _had_to_wait(order: Sequence[str], pairs: List[Tuple[str, str]], preferred: Sequence[str]) -> Tuple[str, ...]:
    """The nodes of ``preferred`` that depend on another that is after them there."""
    rank = {node_id: place for place, node_id in enumerate(preferred)}
    before: Dict[str, Set[str]] = {node_id: set() for node_id in order}
    for one, other in pairs:
        if one in before and other in before:
            before[other].add(one)
    last: Dict[str, int] = {}  # the latest place in the preference of all that a node depends on
    for node_id in order:
        last[node_id] = max((max(last[one], rank.get(one, -1)) for one in before[node_id]), default=-1)
    return tuple(node_id for node_id in preferred if node_id in last and last[node_id] > rank[node_id])


def export_order(workflow: WorkflowDefinition, *, scope: str = "all", targets: Sequence[str] = ()) -> ExportOrder:
    """
    The order in which a script writes the nodes, from the preference of the workflow and what its graph is now.

    ``scope`` and ``targets`` say which nodes, as in :func:`plan_nodes`. The preference is about the whole workflow: of
    a part of it, only that part is looked at.

    Raises:
        WorkflowError: as :func:`plan_nodes`, or ``invalid_order`` when the preference cannot be read.
    """
    mode, preferred = _preference(workflow)
    wanted, pairs = planned(workflow, scope=scope, targets=targets)
    plan = plan_nodes(workflow, scope=scope, targets=targets)
    if mode == AUTOMATIC or not preferred:
        order = _together(workflow, wanted, pairs, plan, targets)
        return ExportOrder(mode, tuple(order), _choices(order, pairs), needs=_needed(order, pairs))
    order = _together(workflow, wanted, pairs, plan, targets, preferred) if mode == ASSISTED else _by_preference(
        wanted, pairs, plan, preferred)
    exist = {node["id"] for node in workflow.nodes}
    return ExportOrder(mode, tuple(order), _choices(order, pairs),
                       added=tuple(node_id for node_id in order if mode == MANUAL and node_id not in preferred),
                       removed=tuple(node_id for node_id in preferred if node_id not in exist),
                       moved=_had_to_wait(order, pairs, preferred), needs=_needed(order, pairs))


def with_export_order(workflow: WorkflowDefinition, mode: str, order: Sequence[str] = ()) -> WorkflowDefinition:
    """
    The workflow with another preference for the order of its nodes in scripts. What it does does not change.

    Args:
        mode: ``"automatic"``, ``"assisted"`` or ``"manual"``.
        order: the ids of the nodes. For ``"manual"``, all of them, each after those it depends on; for ``"assisted"``,
            those that go before others where several could; for ``"automatic"``, none.

    Raises:
        WorkflowError: ``invalid_order``.
    """
    if mode not in ORDER_MODES:
        raise _wrong(f"The order is one of {', '.join(ORDER_MODES)}")
    order = list(order)
    if mode == AUTOMATIC and order:
        raise _wrong("The automatic order takes no list of nodes")
    exist = {node["id"] for node in workflow.nodes}
    unknown = next((node_id for node_id in order if node_id not in exist), None)
    if unknown is not None:
        raise _wrong(f"There is no node '{unknown}' to put in order")
    twice = next((node_id for node_id in order if order.count(node_id) > 1), None)
    if twice is not None:
        raise _wrong(f"'{twice}' is twice in the order", twice)
    if mode == MANUAL:
        wanted, pairs = planned(workflow)
        missing = sorted(wanted - set(order))
        if missing:
            raise _wrong(f"The manual order needs every node, and '{missing[0]}' is not in it", missing[0])
        place = {node_id: number for number, node_id in enumerate(order)}
        for before, node_id in sorted(set(pairs)):
            if before in wanted and node_id in wanted and place[before] > place[node_id]:
                raise _wrong(f"'{node_id}' cannot go before '{before}': it depends on it", node_id)
    document: Dict[str, Any] = workflow.document
    given: Mapping[str, Any] = document.get("export_preferences", {})
    document["export_preferences"] = {**given, "order_mode": mode, "preferred_order": order}
    return parse_workflow(document)
