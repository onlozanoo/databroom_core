"""In which block of a script each node of a workflow goes.

A node after a decision only runs in the branch that was chosen. A script says so with a block: ``if`` for each thing
that has to be so. Those *conditions* of a node are found here, the outermost first: that a decision chose an output,
or that the result of a node that may give none is there.
"""

from dataclasses import dataclass
from typing import Any, Dict, List, Mapping, Optional, Sequence, Set, Tuple

from databroom.workflow.branches import SELECT, joins_branches
from databroom.workflow.decisions import DECISION_KINDS, outputs_of
from databroom.workflow.graph import edges_into, whole_order
from databroom.workflow.loops import OUT, body_of, outputs_inside
from databroom.workflow.model import FOR_EACH, WorkflowDefinition


@dataclass(frozen=True)
class Condition:
    """What has to be so for a node to run: ``node``, a decision, chose its output ``port``; or, when ``there``, what
    ``node`` gives through ``port`` is not missing."""

    node: str
    port: str
    there: bool = False


Conditions = Tuple[Condition, ...]


def _shared(several: Sequence[Conditions]) -> Conditions:
    """Those that are in all of them."""
    return tuple(item for item in several[0] if all(item in other for other in several[1:])) if several else ()


def _always_one(several: Sequence[Set[Condition]], nodes: Mapping[str, Mapping[str, Any]]) -> bool:
    """Whether the conditions of one of them are met, whatever the decisions choose."""
    if any(not conditions for conditions in several):
        return True
    decision = next((item.node for conditions in several for item in sorted(conditions, key=str) if not item.there),
                    None)
    if decision is None:
        return False
    for port in outputs_of(nodes[decision]):
        chosen = Condition(decision, port)
        left = [conditions - {chosen} for conditions in several
                if not any(item.node == decision and not item.there and item != chosen for item in conditions)]
        if not left or not _always_one(left, nodes):
            return False
    return True


def may_give_nothing(workflow: WorkflowDefinition, loop: Mapping[str, Any]) -> Set[str]:
    """The outputs of a loop that may have nothing, because each round may leave them out."""
    body = body_of(workflow, loop)
    needs = Needs(body, whole_order(body))
    return {OUT + inner["id"] for inner in outputs_inside(loop) if needs.of(inner["id"])}


class Needs:
    """The conditions of each node of ``plan`` (the nodes that run, each after those it depends on; ``asked``: those
    that run although nobody uses what they give)."""

    def __init__(self, workflow: WorkflowDefinition, plan: Sequence[str], asked: Sequence[str] = ()):
        self.nodes = {node["id"]: node for node in workflow.nodes}
        self.maybe: Set[str] = set()  # the nodes that may give nothing when their turn comes
        self.uncovered: Set[str] = set()  # the "select" that may get no branch, which is an error of theirs
        self._empty = {node["id"]: may_give_nothing(workflow, node) for node in workflow.nodes
                       if node["kind"] == FOR_EACH and "snapshot" not in node}
        self._into = edges_into(workflow)
        self._place = {node_id: place for place, node_id in enumerate(plan)}
        self._found: Dict[str, Conditions] = {}
        for node_id in whole_order(workflow):
            self._found[node_id] = self._own(node_id)
        self._found = {node_id: self.in_order(tuple(item for item in self._found[node_id] if item.node in self._place))
                       for node_id in plan}
        self._only_where_used(plan, set(asked))

    def of(self, node_id: str) -> Conditions:
        """What has to be so for a node to run."""
        return self._found[node_id]

    def through(self, origin: str, port: str) -> Conditions:
        """What has to be so for something to come out of an output."""
        found = self._found.get(origin, ())
        if self.nodes[origin]["kind"] in DECISION_KINDS and "snapshot" not in self.nodes[origin]:
            return (*found, Condition(origin, port))
        if origin in self.maybe or port in self._empty.get(origin, ()):
            return (*found, Condition(origin, port, there=True))
        return found

    def _merged(self, several: Sequence[Conditions]) -> Conditions:
        return tuple(dict.fromkeys(item for conditions in several for item in conditions))

    def _outer(self, conditions: Conditions) -> Conditions:
        """Those that say whether one of the other decisions is asked at all."""
        inside = {item for other in conditions for item in self._found.get(other.node, ())}
        return tuple(item for item in conditions if item in inside)

    def _own(self, node_id: str) -> Conditions:
        node = self.nodes[node_id]
        needed: List[Conditions] = []
        tables: List[Conditions] = []
        for edge in self._into.get(node_id, ()):
            port, origin = edge["to"]["port"], edge["from"]["node"]
            if port == "fallback" or origin not in self._found:
                continue
            apart = joins_branches(node) and not port.startswith("binding:")
            (tables if apart else needed).append(self.through(origin, edge["from"]["port"]))
        if tables:
            covered = _always_one([set(conditions) - set(_shared(tables)) for conditions in tables], self.nodes)
            if covered:
                needed.append(_shared(tables))
            elif node["kind"] == SELECT and not node["config"].get("optional"):
                needed.append(_shared([self._outer(conditions) for conditions in tables]))
                self.uncovered.add(node_id)
            else:
                needed.append(_shared(tables))
                self.maybe.add(node_id)
        return self._merged(needed)

    def _only_where_used(self, plan: Sequence[str], asked: Set[str]) -> None:
        """What only feeds a branch goes in it: nothing is computed that nobody will use."""
        users: Dict[str, List[str]] = {node_id: [] for node_id in plan}
        for node_id in plan:
            for edge in self._into.get(node_id, ()):
                if "snapshot" not in self.nodes[node_id] and edge["from"]["node"] in users:
                    users[edge["from"]["node"]].append(node_id)
        for node_id in reversed(plan):
            if not users[node_id] or node_id in asked:
                continue
            place, own = self._place, self._found[node_id]
            shared = _shared([self._found[user] for user in users[node_id]])
            more = [item for item in shared if item not in own and place[item.node] < place[node_id]]
            self._found[node_id] = self.in_order((*own, *more))

    def in_order(self, conditions: Conditions, place: Optional[Mapping[str, int]] = None) -> Conditions:
        """The conditions in the order of what they are about, the outermost first."""
        where = place or self._place
        return tuple(sorted(conditions, key=lambda item: where[item.node]))


def kept_open(before: Conditions, after: Conditions) -> int:
    """How many blocks two nodes that go one after the other share."""
    count = 0
    for one, other in zip(before, after):
        if one != other:
            break
        count += 1
    return count
