"""Nodes made from a component: a pipeline, a function or a macro that is kept somewhere else, to be used again.

A ``subpipeline`` or ``custom`` node says in ``component`` which one it was made from and how it follows it::

    {"id": "pl_3f…", "mode": "pinned", "digest": "9c…", "name": "Clean customers"}

``pinned``: the node carries that version and stays at it; content with another digest is refused. ``live``: the node
carries none and always gets the latest version, from whoever runs it; ``digest`` is the last one that was reviewed.
Without ``component`` the content is a copy of the node's own, whatever it was made from.

Here a version of a component, its *content*, is the part of the ``config`` of a node that comes from it:
``{"pipeline": …}``, ``{"operation": "custom_function", "kwargs": {"name", "source"}}`` or
``{"operation": "macro", "kwargs": {"definition"}}``. The rest of the node is its own: its name, the values of its
fields, its engine, what is done when it fails and its connections. Another version never changes those: what does not
fit is a problem of the graph, to be corrected.

A component holds all it uses (the macros of a pipeline are inside its steps) and no step runs another component, so
none can be made from itself.
"""

import copy
import difflib
import hashlib
import json
from pathlib import Path
from typing import Any, Dict, Iterator, List, Mapping, Optional, Tuple

from databroom.core import custom, macros, pipeline_io
from databroom.core.registry import OperationError
from databroom.workflow.bindings import takes
from databroom.workflow.cache import digest
from databroom.workflow.loops import inner_nodes
from databroom.workflow.model import COMPONENT_MODES, WorkflowDefinition, WorkflowError, parse_workflow
from databroom.workflow.paths import real_path
from databroom.workflow.registry import COMPONENT_KINDS, ports_of

PINNED, LIVE = COMPONENT_MODES
PIPELINE, FUNCTION, MACRO = "pipeline", "function", "macro"
_OF_COMPONENT = ("name", "source", "definition")  # of the ``kwargs`` of a custom node; its ``params`` are its own


def _invalid(message: str, node_id: Optional[str] = None) -> WorkflowError:
    return WorkflowError("invalid_component", message, node_id)


def _read(content: Any) -> Tuple[str, Any]:
    """The kind of a component and what it says: a pipeline document, or the definition of a function or a macro."""
    if not isinstance(content, Mapping):
        raise _invalid("A component is an object with a 'pipeline', or with the 'operation' and the 'kwargs' of a "
                       "function or a macro")
    kwargs = content.get("kwargs")
    try:
        if "pipeline" in content:
            return PIPELINE, pipeline_io.migrate(content["pipeline"])
        if content.get("operation") == custom.OPERATION and isinstance(kwargs, Mapping):
            return FUNCTION, custom.read_definition(kwargs.get("source"), kwargs.get("name"))
        if content.get("operation") == macros.OPERATION and isinstance(kwargs, Mapping):
            return MACRO, macros.read_macro(kwargs.get("definition"))
    except (OperationError, pipeline_io.PipelineFormatError) as exc:
        raise _invalid(f"The component cannot be used: {exc}") from exc
    raise _invalid("A component has a pipeline, a function with its 'source' or a macro with its 'definition'")


def _carried(pipeline: Mapping[str, Any]) -> Dict[str, Dict[str, Any]]:
    """The datasets a pipeline carries, by name: which data and how it is read, not where it is."""
    return {alias: {"sha256": source["sha256"], "file_type": source.get("file_type"),
                    "read_options": source.get("read_options") or {}}
            for alias, source in pipeline["datasets"].items() if isinstance(source, Mapping) and source.get("sha256")}


def component_digest(content: Mapping[str, Any]) -> str:
    """
    The identity of a version of a component: SHA-256 of what it says. The paths of the data it carries and the
    version of databroom that wrote it are not part of it, so it is the same wherever the component is.

    Raises:
        WorkflowError: ``invalid_component``.
    """
    kind, found = _read(content)
    if kind == PIPELINE:
        return digest({"steps": [[step["function"], step["args"], step["kwargs"], step.get("comment")]
                                 for step in found["steps"]], "datasets": _carried(found)})
    if kind == MACRO:
        return hashlib.sha256(json.dumps(found.document, sort_keys=True, ensure_ascii=False)
                              .encode("utf-8")).hexdigest()
    try:
        alone = custom.read_definition(found.source).name == found.name
    except custom.DefinitionError:
        alone = False
    # the text says it all, unless it has several functions
    return found.sha256 if alone else digest({"source": found.sha256, "name": found.name})


def _split(node: Mapping[str, Any]) -> Tuple[Dict[str, Any], Dict[str, Any]]:
    """The ``config`` of a node in two: the part that comes from its component and its own."""
    config = dict(node["config"])
    if node["kind"] == "subpipeline":
        return ({"pipeline": config.pop("pipeline")} if "pipeline" in config else {}), config
    kwargs = config.pop("kwargs", None)
    kwargs = dict(kwargs) if isinstance(kwargs, Mapping) else {}
    content: Dict[str, Any] = {"operation": config.pop("operation")} if "operation" in config else {}
    taken = {key: kwargs.pop(key) for key in _OF_COMPONENT if key in kwargs}
    if taken:
        content["kwargs"] = taken
    return content, ({**config, "kwargs": kwargs} if kwargs else config)


def component_problem(node: Mapping[str, Any]) -> Optional[WorkflowError]:
    """What is wrong with a node whose ``config`` is right, if it is not at the version it says."""
    component = node.get("component")
    if component is None or component["mode"] != PINNED or component_digest(_split(node)[0]) == component["digest"]:
        return None
    return WorkflowError("component_changed", f"Node '{node['id']}': what it carries is not the version of "
                         f"'{component.get('name') or component['id']}' it is pinned at; choose the version again, or "
                         "make it an independent copy", node["id"])


def every_node(nodes: List[Dict[str, Any]]) -> Iterator[Tuple[Optional[str], Dict[str, Any]]]:
    """``(the loop it is in, the node)`` of each node, and of those inside loops."""
    for node in nodes:
        yield None, node
        for inner in inner_nodes(node):
            yield node["id"], inner


def changed_components(workflow: WorkflowDefinition) -> List[WorkflowError]:
    """:func:`component_problem` of the pipelines that take values in their steps, or that are inside a loop."""
    found = []
    for loop, node in every_node(workflow.nodes):
        if node["kind"] == "subpipeline" and (node.get("bindings") or loop is not None) and "component" in node:
            try:
                problem = component_problem(node)
            except WorkflowError:  # what it carries is wrong, which its own check says
                continue
            if problem is not None and loop is not None:
                inside, problem = problem, WorkflowError(problem.code, f"Inside '{loop}': {problem.message}", loop)
                problem.inside = inside.node_id
            if problem is not None:
                found.append(problem)
    return found


def _fields(definition: Any) -> Dict[str, Dict[str, Any]]:
    return {param["name"]: param for param in definition.spec().describe()["params"]}


def _placed(node: Dict[str, Any], content: Mapping[str, Any], component: Optional[Mapping[str, Any]],
            drop: bool) -> None:
    """Put a version in a node. ``drop``: without the values of the fields it does not have."""
    kind, found = _read(content)
    if (kind == PIPELINE) != (node["kind"] == "subpipeline"):
        raise WorkflowError("invalid_request", f"Node '{node['id']}': a {kind} does not go in a '{node['kind']}' node",
                            node["id"])
    own = _split(node)[1]
    values = (own.pop("kwargs", None) or {}).get("params") if kind != PIPELINE else None
    if drop and isinstance(values, Mapping):
        known = _fields(found)
        values = {name: value for name, value in values.items() if name in known}
    config = own
    if component is None or component["mode"] == PINNED:
        config = {**own, **copy.deepcopy(dict(content))}
        if kind == FUNCTION:
            config["kwargs"]["name"] = found.name
    if kind != PIPELINE and (values is not None or "kwargs" in config):
        config["kwargs"] = {**config.get("kwargs", {}), "params": values or {}}
    node["config"] = config
    if drop and node.get("bindings"):
        carried = copy.deepcopy(dict(content))
        if kind != PIPELINE:
            carried["kwargs"] = {**carried.get("kwargs", {}), "params": values or {}}
        found = takes({"kind": node["kind"], "config": carried})
        if found is not None:  # the fields and the names in expressions that the version has
            node["bindings"] = {target: source for target, source in node["bindings"].items()
                                if target in found.params or target in found.names}
    node.pop("component", None)
    if component is not None:
        node["component"] = {key: value for key, value in component.items() if value is not None}


def use_component(workflow: WorkflowDefinition, node_id: str, content: Mapping[str, Any], *,
                  component_id: Optional[str] = None, mode: str = PINNED,
                  name: Optional[str] = None) -> WorkflowDefinition:
    """
    The workflow with a node at a version of a component. ``workflow`` is not changed.

    What is of the node stays: its name, its engine, its rules, its connections (also the ones the version has no place
    for: :func:`check_graph` says which) and the values of its fields, without those of fields the version does not
    have.

    Args:
        content: the version (see :func:`read_component`).
        component_id: the stable id of the component. Without it the node has an independent copy.
        mode: ``"pinned"``: the node stays at this version; ``"live"``: it always gets the latest one, which
            :func:`run_workflow` is given in ``components``, and this one counts as reviewed.
        name: what the component is called, for messages.
    """
    if mode not in COMPONENT_MODES or (component_id is None and mode == LIVE):
        raise WorkflowError("invalid_request", f"'mode' is one of {', '.join(COMPONENT_MODES)}, and '{LIVE}' needs the "
                                               "'component_id' of what is followed")
    document = workflow.document
    node = next((item for item in document["definition"]["nodes"] if item["id"] == node_id), None)
    if node is None:
        raise WorkflowError("unknown_node", f"There is no node '{node_id}'", node_id)
    if node["kind"] not in COMPONENT_KINDS:
        raise WorkflowError("invalid_request", f"Node '{node_id}': a '{node['kind']}' node is not made from a "
                                               "component", node_id)
    component = None if component_id is None else {"id": component_id, "mode": mode,
                                                  "digest": component_digest(content), "name": name}
    _placed(node, content, component, drop=True)
    return parse_workflow(document)


def resolve_components(workflow: WorkflowDefinition, components: Mapping[str, Mapping[str, Any]]) -> WorkflowDefinition:
    """
    The workflow with each live component pinned at the version ``components`` gives for its id: what a run with them
    computes. The ones nobody gives stay live, and cannot run. ``workflow`` is not changed.

    Raises:
        WorkflowError: ``invalid_component``, or ``invalid_request`` when one is not of the kind of its node.
    """
    document, changed = workflow.document, False
    for _, node in every_node(document["definition"]["nodes"]):
        component = node.get("component")
        if component is None or component["mode"] != LIVE or component["id"] not in components:
            continue
        content = components[component["id"]]
        _placed(node, content, {**component, "mode": PINNED, "digest": component_digest(content)}, drop=False)
        changed = True
    return parse_workflow(document) if changed else workflow


def given_components(workflow: WorkflowDefinition, components: Optional[Mapping[str, Mapping[str, Any]]]
                     ) -> Tuple[WorkflowDefinition, Dict[Any, Dict[str, Any]]]:
    """The workflow as it runs with ``components``, and what a run says of the component of each node; those inside a
    loop, by ``(the loop, the node)``."""
    def named(loop: Optional[str], node: Mapping[str, Any]) -> Any:
        return node["id"] if loop is None else (loop, node["id"])

    modes = {named(loop, node): node["component"]["mode"] for loop, node in every_node(workflow.nodes)
             if "component" in node}
    followed = {node["component"]["id"] for loop, node in every_node(workflow.nodes)
                if modes.get(named(loop, node)) == LIVE}
    unknown = sorted(set(components or {}) - followed)
    if unknown:
        raise WorkflowError("invalid_request", f"No node follows the latest version of the component '{unknown[0]}'")
    resolved = resolve_components(workflow, components or {})
    return resolved, {named(loop, node): {"id": node["component"]["id"], "name": node["component"].get("name"),
                                          "mode": modes[named(loop, node)], "digest": node["component"].get("digest")}
                      for loop, node in every_node(resolved.nodes) if "component" in node}


# ---------------------------------------------------------------------------
# What changes from one version to another
# ---------------------------------------------------------------------------

def _named(before: Mapping[str, Any], after: Mapping[str, Any]) -> Dict[str, List[str]]:
    return {"added": [name for name in after if name not in before],
            "removed": [name for name in before if name not in after],
            "changed": [name for name in after if name in before and after[name] != before[name]]}


def _step_changes(before: List[Dict[str, Any]], after: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    def change(kind: str, one: Optional[int], other: Optional[int]) -> Dict[str, Any]:
        return {"change": kind, "before_at": one, "after_at": other, "before": None if one is None else before[one],
                "after": None if other is None else after[other]}

    texts = [[json.dumps(step, sort_keys=True, default=str) for step in steps] for steps in (before, after)]
    found = []
    for tag, start, end, new_start, new_end in difflib.SequenceMatcher(None, *texts, autojunk=False).get_opcodes():
        if tag == "equal":
            continue
        old, new = list(range(start, end)), list(range(new_start, new_end))
        while old or new:
            # the same operation with other values, in the order both have
            pair = next(((one, other) for one in old for other in new
                         if before[one]["function"] == after[other]["function"]), None)
            one, other = pair or (end, new_end)
            found.extend(change("removed", index, None) for index in old if index < one)
            found.extend(change("added", None, index) for index in new if index < other)
            if pair:
                found.append(change("changed", one, other))
            old, new = [index for index in old if index > one], [index for index in new if index > other]
    return found


def _asked(content: Mapping[str, Any]) -> List[str]:
    """The datasets a component asks to be connected; none when they cannot be told."""
    try:
        inputs, _ = ports_of({"id": "component", "kind": "subpipeline", "config": dict(content)})
    except WorkflowError:
        return []
    return [port.name[len("ref:"):] for port in inputs if port.name.startswith("ref:")]


def compare_components(before: Mapping[str, Any], after: Mapping[str, Any]) -> Dict[str, Any]:
    """
    What changes from a version of a component to another one of the same kind, as JSON data:

    - ``same``: nothing does.
    - ``steps``: of a pipeline or a macro, ``{"change": "added" | "removed" | "changed", "before", "after",
      "before_at", "after_at"}`` (the step and its position, from 0, in each version).
    - ``datasets``: of the data a pipeline carries, and ``fields``: of what a function or a macro asks for:
      ``{"added", "removed", "changed"}``, by name.
    - ``inputs``: the datasets a pipeline asks to be connected, ``{"added", "removed"}``.
    - ``code``: of a function, the lines of both versions, each after ``" "``, ``"-"`` or ``"+"``; otherwise ``None``.
    """
    (kind, old), (other, new) = _read(before), _read(after)
    if kind != other:
        raise WorkflowError("invalid_request", f"A {kind} cannot be compared with a {other}")
    steps: List[Dict[str, Any]] = []
    datasets = fields = _named({}, {})
    asked: Tuple[List[str], List[str]] = ([], [])
    code = None
    if kind == PIPELINE:
        steps, datasets = _step_changes(old["steps"], new["steps"]), _named(_carried(old), _carried(new))
        asked = _asked(before), _asked(after)
    else:
        fields = _named(_fields(old), _fields(new))
        if kind == MACRO:
            steps = _step_changes(old.document["steps"], new.document["steps"])
        elif old.source != new.source:
            lines = old.source.splitlines(), new.source.splitlines()
            code = [line[0] + line[2:] for line in difflib.ndiff(*lines) if line[0] in " -+"]
    return {"same": component_digest(before) == component_digest(after), "steps": copy.deepcopy(steps),
            "datasets": datasets, "fields": fields, "code": code,
            "inputs": {"added": [name for name in asked[1] if name not in asked[0]],
                       "removed": [name for name in asked[0] if name not in asked[1]]}}


# ---------------------------------------------------------------------------
# Files
# ---------------------------------------------------------------------------

def read_component(path: Any) -> Dict[str, Any]:
    """
    A version of a component from its file: a pipeline or a macro (``.json``) or a function (``.py``). Nothing in it is
    run. The data a pipeline carries is named by its full path.

    Raises:
        WorkflowError: ``invalid_component``.
        OSError: the file cannot be read.
    """
    file = Path(path)
    try:
        text = file.read_text(encoding="utf-8-sig")
        if file.suffix.lower() == ".py":
            content = {"operation": custom.OPERATION, "kwargs": {"name": custom.read_definition(text).name,
                                                                 "source": custom.normalize_source(text)}}
        elif file.suffix.lower() == ".json":
            document = json.loads(text)
            if isinstance(document, Mapping) and document.get("format") == macros.FORMAT_NAME:
                content = {"operation": macros.OPERATION,
                           "kwargs": {"definition": macros.read_macro(document).document}}
            else:
                content = {"pipeline": pipeline_io.migrate(document)}
                for source in content["pipeline"]["datasets"].values():
                    if isinstance(source, dict) and isinstance(source.get("path"), str):
                        source["path"] = real_path(file.parent / source["path"])
        else:
            raise _invalid(f"'{file}': a component is a .json or a .py file")
    except (ValueError, OperationError) as exc:
        if isinstance(exc, WorkflowError):
            raise
        raise _invalid(f"'{file}': {exc}") from exc
    return content
