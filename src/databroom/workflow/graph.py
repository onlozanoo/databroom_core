"""The connections of a workflow: what is wrong with them and in which order its nodes run.

Nothing here looks at data: the columns and values are checked when a node runs.
"""

import heapq
from collections import deque
from typing import Any, Dict, Iterable, List, Optional, Sequence, Set, Tuple

from databroom.workflow import registry
from databroom.workflow.bindings import links
from databroom.workflow.branches import decisions_first, may_leave_out
from databroom.workflow.components import component_problem
from databroom.workflow.decisions import DECISION_KINDS, type_problem, uncovered_choices
from databroom.workflow.loops import (GIVING_KINDS, LoopProblem, body_of, inner_nodes, is_loop_over_tables,
                                      place_problem, table_names)
from databroom.workflow.model import FOR_EACH, WorkflowDefinition, WorkflowError
from databroom.workflow.parameters import bound_types, own_values, sampled, target_types

SCOPES = ("all", "until", "selection", "branch")
NOTHING_GIVEN = "nothing_given"  # by a loop: it stops the workflow, but not a look at what is inside


def _neighbours(nodes: Iterable[str], edges: Iterable[Tuple[str, str]]) -> Dict[str, List[str]]:
    found: Dict[str, List[str]] = {node: [] for node in nodes}
    for source, target in edges:
        if source in found and target in found:
            found[source].append(target)
    return found


def _reached(start: Iterable[str], neighbours: Dict[str, List[str]]) -> Set[str]:
    """The nodes reached from ``start`` through one connection or more."""
    found: Set[str] = set()
    pending = list(start)
    while pending:
        for node in neighbours[pending.pop()]:
            if node not in found:
                found.add(node)
                pending.append(node)
    return found


def _cycle_through(node: str, neighbours: Dict[str, List[str]]) -> Optional[List[str]]:
    """The shortest way from ``node`` back to itself, or ``None``."""
    came_from: Dict[str, str] = {}
    pending = deque([node])
    while pending:
        current = pending.popleft()
        for target in sorted(neighbours[current]):
            if target == node:
                path = [current]
                while path[-1] != node:
                    path.append(came_from[path[-1]])
                return path[::-1] + [node]
            if target not in came_from:
                came_from[target] = current
                pending.append(target)
    return None


def _cycles(neighbours: Dict[str, List[str]]) -> List[WorkflowError]:
    problems = []
    for node in sorted(neighbours):
        path = _cycle_through(node, neighbours)
        if path:
            problems.append(WorkflowError("cycle", f"Node '{node}' is part of a cycle: {' → '.join(path)}", node))
    return problems


def _pairs(edges: List[Dict[str, Any]], without: Iterable[str] = ()) -> List[Tuple[str, str]]:
    """``(from, to)`` of every connection, but of those into ``without``."""
    return [(edge["from"]["node"], edge["to"]["node"]) for edge in edges if edge["to"]["node"] not in without]


def frozen_nodes(workflow: WorkflowDefinition) -> Set[str]:
    """The nodes that give a snapshot: they depend on nothing, whatever is connected to them."""
    return {node["id"] for node in workflow.nodes if "snapshot" in node}


def _idle(targets: Dict[str, List[str]], frozen: Set[str]) -> Set[str]:
    """The nodes that only feed frozen ones: nobody would use what they give."""
    found: Set[str] = set()
    while True:
        more = {node for node, used_by in targets.items()
                if node not in found and used_by and all(user in frozen or user in found for user in used_by)}
        if not more:
            return found
        found |= more


def input_edges(workflow: WorkflowDefinition, node_id: str) -> Dict[str, List[Dict[str, Any]]]:
    """The connections into a node, by port; those of one port in their ``order``."""
    found: Dict[str, List[Dict[str, Any]]] = {}
    for edge in sorted(workflow.edges, key=lambda item: (item.get("order", 0), item["id"])):
        if edge["to"]["node"] == node_id:
            found.setdefault(edge["to"]["port"], []).append(edge)
    return found


def dependencies(workflow: WorkflowDefinition) -> List[Dict[str, Any]]:
    """The connections, and with them the bindings of a node to a value that another one gives."""
    return workflow.edges + links(workflow.nodes)


def incoming(workflow: WorkflowDefinition) -> Dict[str, Dict[str, List[Dict[str, Any]]]]:
    """:func:`input_edges` of every node, with the bindings to the values of others, each one in a port of its own."""
    found: Dict[str, Dict[str, List[Dict[str, Any]]]] = {node["id"]: {} for node in workflow.nodes}
    for edge in sorted(dependencies(workflow), key=lambda item: (item.get("order", 0), item["id"])):
        if edge["to"]["node"] in found:
            found[edge["to"]["node"]].setdefault(edge["to"]["port"], []).append(edge)
    return found


def whole_order(workflow: WorkflowDefinition) -> List[str]:
    """Every node after those it is connected to, also a frozen one; those of a cycle go at the end."""
    nodes = [node["id"] for node in workflow.nodes]
    order = _sorted(nodes, _pairs(dependencies(workflow)))
    placed = set(order)
    return order + sorted(node for node in nodes if node not in placed)


def _controls(workflow: WorkflowDefinition) -> List[Tuple[str, str]]:
    """``(decision, frozen node)``: a snapshot takes the place of what a node computes, and not of the decisions that
    say whether its branch runs."""
    nodes = {node["id"]: node for node in workflow.nodes}
    frozen = frozen_nodes(workflow)
    if not frozen or not any(node["kind"] in DECISION_KINDS for node in nodes.values()):
        return []
    before = may_leave_out(nodes, whole_order(workflow), edges_into(workflow))
    return [(decision, node_id) for node_id in sorted(frozen) for decision in sorted(before[node_id])]


def edges_into(workflow: WorkflowDefinition) -> Dict[str, List[Dict[str, Any]]]:
    """The connections and the bindings to values into each node, in their order."""
    return {node_id: [edge for edges in ports.values() for edge in edges]
            for node_id, ports in incoming(workflow).items()}


def decisions_before(workflow: WorkflowDefinition, plan: Sequence[str],
                     asked: Iterable[str] = ()) -> Tuple[Dict[str, Set[str]], Dict[str, Set[str]]]:
    """``(controls, waits)`` of the nodes of a plan: the decisions that say whether a frozen node runs, and those that
    a node waits for because they say whether anybody needs it."""
    controls: Dict[str, Set[str]] = {}
    waits: Dict[str, Set[str]] = {}
    nodes = {node["id"]: node for node in workflow.nodes}
    if any(nodes[node_id]["kind"] in DECISION_KINDS for node_id in plan):
        pairs = _controls(workflow)
        for decision, node_id in pairs:
            controls.setdefault(node_id, set()).add(decision)
        before = may_leave_out(nodes, whole_order(workflow), edges_into(workflow))
        for decision, node_id in decisions_first(
                plan, _pairs(dependencies(workflow), frozen_nodes(workflow)) + pairs, before, asked):
            waits.setdefault(node_id, set()).add(decision)
    return controls, waits


def _check_links(nodes: Dict[str, Dict[str, Any]], given: Dict[str, Dict[str, registry.Port]],
                 checked: Set[str]) -> List[WorkflowError]:
    """What is wrong with the bindings to the values that other nodes give."""
    problems = []
    for link in links([node for node_id, node in nodes.items() if node_id in checked]):
        source, node_id, target = link["from"], link["to"]["node"], link["to"]["port"].partition(":")[2]
        what = f"Node '{node_id}': the value of '{target}'"
        try:
            types = target_types(nodes[node_id], target)
        except WorkflowError as exc:
            problems.append(exc)
            continue
        if source["node"] not in nodes:
            problems.append(WorkflowError("unknown_node", f"{what} comes from the node '{source['node']}', which does "
                                                          "not exist", node_id))
        elif source["node"] in given and source["port"] not in given[source["node"]]:
            problems.append(WorkflowError("unknown_port", f"{what}: node '{source['node']}' has no output "
                                                          f"'{source['port']}'", node_id))
        elif source["node"] in given and types is not None:
            kind = given[source["node"]][source["port"]].type
            if not any(kind in registry.PORT_TYPES[into].accepts for into in types):
                problems.append(WorkflowError("incompatible_type", f"{what} is a {kind}, and it takes a "
                                                                   f"{' or a '.join(types)}", node_id))
    return problems


def _values_given(nodes: Dict[str, Dict[str, Any]]) -> Dict[Tuple[str, str], str]:
    """The type of each output that gives a value, or a collection of them, and not a table."""
    found = {}
    for node_id, node in nodes.items():
        if node["kind"] in (registry.VALUE, FOR_EACH):
            for port in (registry.fixed_ports(node) or ([], []))[1]:
                if port.type != "dataset":
                    found[node_id, port.name] = port.type
    return found


def _check_loop(workflow: WorkflowDefinition, node: Dict[str, Any]) -> List[WorkflowError]:
    """What is wrong with the graph inside a loop and with what it takes from the workflow."""
    node_id, name = node["id"], node["config"].get("variable")
    problems = []
    if any(parameter["id"] == name for parameter in workflow.parameters):
        problems.append(WorkflowError("duplicate_id", f"Node '{node_id}': the value of its rounds and a parameter of "
                                                      f"the workflow are both called '{name}'", node_id))
    if is_loop_over_tables(node):
        try:
            table_names(node, {item["id"]: item for item in workflow.nodes},
                        input_edges(workflow, node_id).get(registry.EACH_TABLE.name, []))
        except (LoopProblem, AttributeError) as exc:  # what is wrong with 'names' is said by its own check
            if isinstance(exc, LoopProblem):
                problems.append(WorkflowError("invalid_config", f"Node '{node_id}': {exc}", node_id))
    if not any(inner["kind"] in GIVING_KINDS for inner in inner_nodes(node)):
        problems.append(WorkflowError(NOTHING_GIVEN, f"Node '{node_id}': nothing comes out of it: put inside an "
                                                     "output, a collection or a node that shows something", node_id))
    for problem in _check_graph(body_of(workflow, node), None, node_id):
        found = WorkflowError(problem.code, f"Inside '{node_id}': {problem.message}", node_id)
        found.inside, found.inside_edge = problem.node_id, problem.edge_id
        problems.append(found)
    return problems


def check_graph(workflow: WorkflowDefinition, node_ids: Optional[Iterable[str]] = None) -> List[WorkflowError]:
    """Every problem of the graph, or of ``node_ids`` and the connections into them: nodes that are not supported or
    badly configured, unknown ports, incompatible types, missing or repeated connections, values that do not fit where
    they go and cycles, also inside the loops (``inside``: which of the nodes in there). An empty list: it can run, once
    its sources have data and its parameters a value. (What does not stop it but may not be what was meant is in
    :func:`graph_notices`.)"""
    return _check_graph(workflow, node_ids)


def _check_graph(workflow: WorkflowDefinition, node_ids: Optional[Iterable[str]] = None,
                 loop: Optional[str] = None) -> List[WorkflowError]:
    """:func:`check_graph` of a workflow, or of the body of ``loop``."""
    written = workflow
    made_from = {node["id"]: node for node in workflow.nodes if "component" in node}
    workflow, wrong_values = own_values(workflow)
    nodes = {node["id"]: node for node in workflow.nodes}
    checked = set(nodes) if node_ids is None else set(node_ids)
    problems: List[WorkflowError] = [problem for problem in wrong_values if problem.node_id in checked]
    declared = {parameter["id"]: parameter["type"] for parameter in workflow.parameters}
    measured = _values_given(nodes)
    ports: Dict[str, Tuple[Dict[str, registry.Port], Dict[str, registry.Port]]] = {}
    partial = set()  # nodes wrongly configured: their ref: inputs cannot be told
    for node_id, node in nodes.items():
        misplaced = place_problem(node, loop)
        if misplaced is not None:
            if node_id in checked:
                problems.append(misplaced)
            continue
        try:
            tried = sampled(node, bound_types(node, declared, measured)) if node.get("bindings") else node
            registry.check_measures(node)  # they have a value in the one that is tried
            inputs, outputs = registry.ports_of(tried)
            wrong_types = type_problem(tried) if node["kind"] in DECISION_KINDS else None
            if wrong_types is not None and node_id in checked:
                problems.append(WorkflowError("incompatible_type", f"Node '{node_id}': {wrong_types}", node_id))
            changed = component_problem(made_from[node_id]) if node_id in checked and node_id in made_from else None
            if changed is not None:
                problems.append(changed)
        except WorkflowError as exc:
            # a node that gives its snapshot does not need its component
            if node_id in checked and not (exc.code == "unresolved_component" and "snapshot" in node):
                problems.append(exc)
            fixed = registry.fixed_ports(node)
            if fixed is None:
                continue
            inputs, outputs = fixed
            partial.add(node_id)
        ports[node_id] = ({port.name: port for port in inputs}, {port.name: port for port in outputs})

    edges = [edge for edge in workflow.edges if node_ids is None or edge["to"]["node"] in checked]
    connected: Dict[Tuple[str, str], List[Dict[str, Any]]] = {}
    for edge in edges:
        source, target = edge["from"], edge["to"]
        missing = next((end["node"] for end in (source, target) if end["node"] not in nodes), None)
        if missing is not None:
            problems.append(WorkflowError("unknown_node", f"Connection '{edge['id']}': there is no node "
                                                          f"'{missing}'", edge_id=edge["id"]))
            continue
        given = taken = None
        if source["node"] in ports:
            given = ports[source["node"]][1].get(source["port"])
            if given is None:
                problems.append(WorkflowError("unknown_port", f"Node '{source['node']}' has no output "
                                                              f"'{source['port']}'", source["node"], edge["id"]))
                continue
        if target["node"] in ports:
            taken = ports[target["node"]][0].get(target["port"])
            if taken is None:
                if target["node"] in partial and target["port"].startswith("ref:"):
                    continue
                problems.append(WorkflowError("unknown_port", f"Node '{target['node']}' has no input "
                                                              f"'{target['port']}'", target["node"], edge["id"]))
                continue
        if given and taken and given.type not in registry.PORT_TYPES[taken.type].accepts:
            problems.append(WorkflowError("incompatible_type", f"A {given.type} cannot go into the input "
                                                               f"'{taken.name}' of '{target['node']}', which takes "
                                                               f"a {taken.type}", target["node"], edge["id"]))
        already = connected.setdefault((target["node"], target["port"]), [])
        already.append(edge)
        if taken and not taken.variadic and len(already) == 2:
            problems.append(WorkflowError("port_in_use", f"The input '{taken.name}' of '{target['node']}' takes "
                                                         "one connection", target["node"], edge["id"]))

    for node_id in nodes:
        if node_id not in checked or node_id not in ports:
            continue
        for port in ports[node_id][0].values():
            found = connected.get((node_id, port.name), [])
            if port.required and len(found) < port.min:
                needed = f"at least {port.min} connections" if port.min > 1 else "a connection"
                problems.append(WorkflowError("missing_input", f"The input '{port.name}' of '{node_id}' needs "
                                                               f"{needed}", node_id))
            elif port.variadic and len({edge.get("order", 0) for edge in found}) < len(found):
                problems.append(WorkflowError("ambiguous_order", f"Give each connection into '{port.name}' of "
                                                                 f"'{node_id}' its own 'order'", node_id))

    problems += _check_links(nodes, {node_id: outputs for node_id, (_, outputs) in ports.items()}, checked)
    cycles = _cycles(_neighbours(nodes, _pairs(dependencies(workflow))))
    problems += [problem for problem in cycles if problem.node_id in checked]
    if loop is None:
        for node in written.nodes:
            if node["kind"] == FOR_EACH and node["id"] in checked and "snapshot" not in node:
                problems += [problem for problem in _check_loop(written, node)
                             if (problem.code, problem.message) not in {(own.code, own.message) for own in problems}]
    return problems


def graph_notices(workflow: WorkflowDefinition) -> List[WorkflowError]:
    """What does not stop the workflow but may not be what was meant: ``choices_without_case``, a ``switch`` that looks
    at a parameter some of whose ``choices`` are in none of its cases (they are its ``values``). The switches inside
    loops too."""
    parameters = {parameter["id"]: parameter for parameter in workflow.parameters}
    found = []
    for node in workflow.nodes:
        if node["kind"] == FOR_EACH:
            for inner in graph_notices(body_of(workflow, node)):
                notice = WorkflowError(inner.code, f"Inside '{node['id']}': {inner.message}", node["id"])
                notice.values, notice.inside = inner.values, inner.node_id
                found.append(notice)
        left = uncovered_choices(node, parameters)
        if left:
            notice = WorkflowError("choices_without_case", f"Node '{node['id']}': no case has "
                                                           f"{', '.join(map(repr, left))}, which the parameter can "
                                                           "be: it goes to 'other'", node["id"])
            notice.values = tuple(left)
            found.append(notice)
    return found


def validate_graph(workflow: WorkflowDefinition, node_ids: Optional[Iterable[str]] = None) -> None:
    """Raise the first problem of :func:`check_graph`."""
    problems = check_graph(workflow, node_ids)
    if problems:
        raise problems[0]


def descendants(workflow: WorkflowDefinition, node_ids: Iterable[str]) -> frozenset:
    """The nodes that depend on ``node_ids``, directly or not. A node with a snapshot depends on none."""
    neighbours = _neighbours([node["id"] for node in workflow.nodes],
                             _pairs(dependencies(workflow), frozen_nodes(workflow)))
    return frozenset(_reached([node for node in node_ids if node in neighbours], neighbours))


def _sorted(nodes: Iterable[str], pairs: Iterable[Tuple[str, str]]) -> List[str]:
    """``nodes``, each after those it depends on; ties go by id. Those of a cycle, and what is after, are not there."""
    waiting = {node: 0 for node in nodes}
    forward: Dict[str, List[str]] = {node: [] for node in waiting}
    for source, target in pairs:
        if source in waiting and target in waiting:
            waiting[target] += 1
            forward[source].append(target)
    ready = [node for node, count in waiting.items() if not count]
    heapq.heapify(ready)
    order: List[str] = []
    while ready:
        node = heapq.heappop(ready)
        order.append(node)
        for target in forward[node]:
            waiting[target] -= 1
            if not waiting[target]:
                heapq.heappush(ready, target)
    return order


def plan_nodes(workflow: WorkflowDefinition, *, scope: str = "all",
               targets: Sequence[str] = ()) -> Tuple[str, ...]:
    """The nodes to run, each after those it depends on; ties go by id, so the order does not depend on the file.

    ``scope``: ``all`` (no ``targets``); ``until`` or ``selection``: the ``targets`` and what they need;
    ``branch``: the ``targets``, everything that depends on them and what all of that needs. A node with a snapshot
    needs nothing but the decisions that say whether its branch runs, and ``all`` leaves out the nodes that only feed
    one. What only feeds the branches of a decision goes after it.
    """
    return tuple(_sorted(*planned(workflow, scope=scope, targets=targets)))


def planned(workflow: WorkflowDefinition, *, scope: str = "all",
            targets: Sequence[str] = ()) -> Tuple[Set[str], List[Tuple[str, str]]]:
    """The nodes of :func:`plan_nodes`, and ``(before, after)`` for all that says which of them go first."""
    nodes = [node["id"] for node in workflow.nodes]
    edges = dependencies(workflow)
    pairs = _pairs(edges)
    unknown = sorted({node for pair in pairs for node in pair} - set(nodes))
    if unknown:
        raise WorkflowError("unknown_node", f"A connection names the node '{unknown[0]}', which does not exist")
    if scope not in SCOPES or bool(targets) == (scope == "all"):
        raise WorkflowError("invalid_request", f"'scope' is one of {', '.join(SCOPES)}; every one but 'all' needs "
                                               "'targets', and 'all' takes none")
    for target in targets:
        if target not in nodes:
            raise WorkflowError("unknown_node", f"There is no node '{target}'", target)

    frozen = frozen_nodes(workflow)
    wanted = set(nodes) - _idle(_neighbours(nodes, pairs), frozen)
    pairs = _pairs(edges, frozen) + _controls(workflow)
    if scope != "all":
        wanted = set(targets)
        if scope == "branch":
            wanted |= _reached(targets, _neighbours(nodes, _pairs(edges, frozen)))
    wanted |= _reached(list(wanted), _neighbours(nodes, [(target, source) for source, target in pairs]))

    order = _sorted(wanted, pairs)
    if len(order) < len(wanted):
        raise _cycles(_neighbours(wanted, pairs))[0]
    waits = decisions_before(workflow, order, targets)[1]
    return wanted, pairs + [(decision, node) for node, found in waits.items() for decision in sorted(found)]
