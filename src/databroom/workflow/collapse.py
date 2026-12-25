"""Turning a chain of nodes into one subpipeline node.

The new node holds a copy of what the nodes did, as the steps of a pipeline, so nothing outside it changes it. What
the chain read besides its main input stays explicit: a ``ref:<name>`` input of the new node for each dataset that
came from a connection.
"""

import copy
import uuid
from typing import Any, Dict, List, Optional, Sequence, Set, Tuple

from databroom.core import pipeline_io, registry
from databroom.workflow.branches import joins_branches
from databroom.workflow.engines import checked_engine
from databroom.workflow.graph import input_edges, validate_graph
from databroom.workflow.limits import AUTO, resolve_cache_policies, strictest
from databroom.workflow.model import WorkflowDefinition, WorkflowError, parse_workflow
from databroom.workflow.registry import RESULT, own_rule, ports_of

COLLAPSIBLE_KINDS = ("operation", "combine", "validation", "custom", "subpipeline")


def _not_linear(message: str, node_id: Optional[str] = None) -> WorkflowError:
    return WorkflowError("not_linear", message, node_id)


def _conflict(alias: str, node_id: str) -> WorkflowError:
    return WorkflowError("conflicting_datasets", f"Node '{node_id}': two different datasets would be called "
                                                 f"'{alias}' inside the subpipeline", node_id)


def _main_port(node: Dict[str, Any]) -> str:
    return ports_of(node)[0][0].name


def _chain(workflow: WorkflowDefinition, members: Dict[str, Dict[str, Any]]) -> List[str]:
    """The members in the order they run, when each one only feeds the main input of the next."""
    following: Dict[str, str] = {}
    fed: Set[str] = set()
    for edge in workflow.edges:
        source, target = edge["from"]["node"], edge["to"]["node"]
        if source in members and target in members:
            first = input_edges(workflow, target)[_main_port(members[target])][0]
            if source in following or target in fed or edge["id"] != first["id"]:
                raise _not_linear("Only nodes that follow one another through their main input can become a "
                                  "subpipeline", target)
            following[source] = target
            fed.add(target)
        elif source in members and source in following:
            raise _not_linear(f"The result of node '{source}' is also used outside the chain", source)
    heads = [node_id for node_id in members if node_id not in fed]
    if len(heads) != 1:
        raise _not_linear("The nodes are not connected one after another")
    chain = heads
    while chain[-1] in following:
        chain.append(following[chain[-1]])
    if len(chain) != len(members):
        raise _not_linear("The nodes are not connected one after another")
    for edge in workflow.edges:  # only what the last one gives can be read from outside
        source = edge["from"]["node"]
        if source in members and source != chain[-1] and edge["to"]["node"] not in members:
            raise _not_linear(f"The result of node '{source}' is also used outside the chain", source)
    return chain


class _Datasets:
    """The names the steps give to what they read besides the table they change."""

    def __init__(self, reserved: Set[str]):
        self.reserved = reserved                            # names the chain already uses
        self.connected: Dict[str, Dict[str, Any]] = {}      # name -> the connection it comes from
        self.pinned: Dict[str, Dict[str, Any]] = {}         # name -> snapshot carried by a member

    def connect(self, alias: str, edge: Dict[str, Any], node_id: str) -> str:
        known = self.connected.get(alias)
        if alias in self.pinned or (known is not None and known["from"] != edge["from"]):
            raise _conflict(alias, node_id)
        self.connected.setdefault(alias, edge)
        return alias

    def pin(self, alias: str, source: Dict[str, Any], node_id: str) -> None:
        if alias in self.connected or self.pinned.get(alias, source) != source:
            raise _conflict(alias, node_id)
        self.pinned[alias] = source

    def name(self, edge: Dict[str, Any], source: Dict[str, Any], node_id: str) -> str:
        """The name of a connected dataset: the one it already has, or one made from the source's."""
        for alias, known in self.connected.items():
            if known["from"] == edge["from"]:
                return alias
        base = source["config"].get("source") if source["kind"] == "source" else None
        base = base if registry.valid_alias(base) else "data"
        alias, number = base, 1
        while alias in self.connected or alias in self.pinned or alias in self.reserved:
            number += 1
            alias = f"{base}_{number}"
        return self.connect(alias, edge, node_id)


def _reserved(chain: List[Dict[str, Any]]) -> Set[str]:
    """Names that cannot be given to a connected dataset: those of the ``ref:`` inputs, of snapshots and of what
    the steps store."""
    found: Set[str] = set()
    for node in chain:
        found.update(port.name[len("ref:"):] for port in ports_of(node)[0] if port.name.startswith("ref:"))
        if node["kind"] == "subpipeline":
            document = pipeline_io.migrate(node["config"]["pipeline"])
            found.update(document["datasets"])
            found.update(step["kwargs"]["output"] for step in document["steps"]
                         if isinstance(step["kwargs"].get("output"), str))
    return found


def _steps(node: Dict[str, Any], workflow: WorkflowDefinition, datasets: _Datasets,
           main: Optional[str]) -> List[Dict[str, Any]]:
    """The steps that do what ``node`` does. ``main``: the connection that gives it the table it changes."""
    config, node_id = node["config"], node["id"]
    by_id = {item["id"]: item for item in workflow.nodes}
    edges = input_edges(workflow, node_id)
    secondary = [(port.name, edge) for port in ports_of(node)[0] for edge in edges.get(port.name, [])
                 if edge["id"] != main]
    for port, edge in secondary:
        if port.startswith("ref:"):
            datasets.connect(port[len("ref:"):], edge, node_id)

    if node["kind"] == "subpipeline":
        document = pipeline_io.migrate(config["pipeline"])
        for alias, source in document["datasets"].items():
            if isinstance(source, dict) and source.get("sha256"):
                datasets.pin(alias, source, node_id)
        return document["steps"]
    if node["kind"] == "custom":
        return [{"function": config["operation"], "kwargs": copy.deepcopy(config.get("kwargs", {}))}]

    spec = registry.get(config["operation"])
    params = copy.deepcopy(dict(spec.bind(config.get("args", []), config.get("kwargs", {}))))
    others = [edge for port, edge in secondary if not port.startswith("ref:")]
    if others:
        dataset = spec.dataset_params()[0]
        if params.get("source_column"):  # the names are written in the data: keep the ones a run uses
            aliases = [datasets.connect(f"_input{number}", edge, node_id) for number, edge in enumerate(others, 1)]
        else:
            aliases = [datasets.name(edge, by_id[edge["from"]["node"]], node_id) for edge in others]
        params[dataset.name] = aliases if dataset.kind == "datasets" else aliases[0]
    return [{"function": spec.name, "kwargs": params}]


def _new_id(workflow: WorkflowDefinition) -> str:
    used = {node["id"] for node in workflow.nodes}
    while True:
        node_id = f"sub_{uuid.uuid4().hex[:8]}"
        if node_id not in used:
            return node_id


def _presented(presentation: Dict[str, Any], chain: List[str], node_id: str) -> None:
    """The new node takes the place of the first one in the canvas, and the groups and comments of all of them."""
    positions = presentation.get("positions")
    if positions:
        first = positions.get(chain[0])
        for member in chain:
            positions.pop(member, None)
        if first is not None:
            positions[node_id] = first
    for group in presentation.get("groups", []):
        inside = group.get("nodes")
        if inside and set(inside) & set(chain):
            group["nodes"] = [item for item in inside if item not in chain] + [node_id]
    notes = presentation.get("annotations", [])
    comments = sorted((note for note in notes if note.get("type") == "comment" and note.get("node") in chain),
                      key=lambda note: chain.index(note["node"]))
    if len(comments) > 1:  # a node has one comment: the first keeps what all of them say
        comments[0]["text"] = "\n\n".join(note["text"] for note in comments if note.get("text"))
        dropped = {note["id"] for note in comments[1:]}
        presentation["annotations"] = notes = [note for note in notes if note["id"] not in dropped]
    for note in notes:
        if note.get("node") in chain:
            note["node"] = node_id


def collapse_to_subpipeline(workflow: WorkflowDefinition, node_ids: Sequence[str], *,
                            label: Optional[str] = None) -> Tuple[WorkflowDefinition, str]:
    """
    The workflow with the chain of ``node_ids`` as one subpipeline node, and that node's id. ``workflow`` is not
    changed. Nothing runs. Of where their results may be kept (``cache``), the new node takes the strictest.

    Raises:
        WorkflowError: ``invalid_request`` (no node, or one that is not there), ``not_linear`` (they are not a chain
            of steps whose only result used outside is the last), ``conflicting_datasets``, ``mixed_engines``
            (some have an engine of their own that is not that of the others), ``own_error_rule`` (one has an
            ``on_error``), ``frozen_node`` (one gives a snapshot), ``live_component`` (one follows the latest version
            of a component), ``bound_values`` (one has ``bindings``), or the problem of a node that could not run.
    """
    by_id = {node["id"]: node for node in workflow.nodes}
    wanted = set(node_ids)
    if not wanted or wanted - set(by_id):
        raise WorkflowError("invalid_request", "Name the nodes of the workflow to put in the subpipeline")
    members = {node["id"]: node for node in workflow.nodes if node["id"] in wanted}
    for node_id, node in members.items():
        if node["kind"] not in COLLAPSIBLE_KINDS:
            raise _not_linear(f"Node '{node_id}': a '{node['kind']}' node stays outside a subpipeline", node_id)
        if joins_branches(node):
            raise _not_linear(f"Node '{node_id}' goes on without the branches that a decision leaves out, which a step "
                              "of a subpipeline cannot", node_id)
        if own_rule(node):
            raise WorkflowError("own_error_rule", f"Node '{node_id}' says what to do when it fails, which a step of a "
                                                  "subpipeline cannot; remove its 'on_error' first", node_id)
        if "snapshot" in node:
            raise WorkflowError("frozen_node", f"Node '{node_id}' gives a snapshot, which a step of a subpipeline "
                                               "cannot; remove its 'snapshot' first", node_id)
        if node.get("component", {}).get("mode") == "live":
            raise WorkflowError("live_component", f"Node '{node_id}' follows the latest version of a component, which "
                                                  "a step of a subpipeline cannot; pin it at one first", node_id)
        if node.get("bindings"):
            raise WorkflowError("bound_values", f"Node '{node_id}' takes values from parameters or from other nodes, "
                                                "which a step of a subpipeline cannot; write them in it first", node_id)
    validate_graph(workflow, node_ids=members)
    order = _chain(workflow, members)
    engines = {checked_engine(node["config"].get("engine")) for node in members.values()}
    if len(engines) > 1:  # a subpipeline works in one
        raise WorkflowError("mixed_engines", "The nodes work in different engines: give them the same one first")
    engine = engines.pop()

    datasets = _Datasets(_reserved([members[node_id] for node_id in order]))
    steps: List[Dict[str, Any]] = []
    main: Optional[Dict[str, Any]] = None
    for position, node_id in enumerate(order):
        node = members[node_id]
        first = input_edges(workflow, node_id)[_main_port(node)][0]
        if position == 0:
            main = first
        steps.extend(_steps(node, workflow, datasets, first["id"]))

    new_id = _new_id(workflow)
    node = {"id": new_id, "kind": "subpipeline",
            "config": {"pipeline": pipeline_io.build_document(steps, datasets.pinned),
                       **({"engine": engine} if engine else {})}}
    policies = resolve_cache_policies(workflow)
    policy = strictest(policies[member] for member in members)
    if policy != (workflow.document.get("execution", {}).get("cache_policy") or AUTO):
        node["cache"] = policy
    if label:
        node["label"] = label

    document = copy.deepcopy(workflow.document)
    definition = document["definition"]
    nodes: List[Dict[str, Any]] = []
    for item in definition["nodes"]:
        if item["id"] == order[0]:
            nodes.append(node)
        elif item["id"] not in wanted:
            nodes.append(item)
    definition["nodes"] = nodes

    edges = [edge for edge in definition["edges"] if edge["to"]["node"] not in wanted]
    for edge in edges:
        if edge["from"]["node"] == order[-1]:
            edge["from"] = {"node": new_id, "port": RESULT.name}
    edges.append({**copy.deepcopy(main), "to": {"node": new_id, "port": "input"}})
    for alias, source in datasets.connected.items():
        used = {edge["id"] for edge in edges}
        edge_id = f"{new_id}.{alias}"
        while edge_id in used:
            edge_id += "_"
        edges.append({"id": edge_id, "from": dict(source["from"]), "to": {"node": new_id, "port": f"ref:{alias}"}})
    for edge in edges:
        if edge["to"]["node"] == new_id:
            edge.pop("order", None)
    definition["edges"] = edges

    if "presentation" in document:
        _presented(document["presentation"], order, new_id)
    return parse_workflow(document), new_id
