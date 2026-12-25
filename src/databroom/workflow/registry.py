"""What the nodes of a workflow are: their ports, the types of the ports and what each one accepts.

The operations come from the operation registry (:mod:`databroom.core.registry`), which already says what parameters
they take and which of them name other datasets: nothing is described twice. A node kind only says which ports a node
has and whether its ``config`` is right; :mod:`databroom.workflow.graph` checks connections from that, so a new node
kind or port type needs no change there.
"""

from dataclasses import asdict, dataclass
from typing import Any, Callable, Dict, List, Optional, Sequence, Tuple

from databroom.core import custom, guides, macros, pipeline_io, registry
from databroom.core.ops.aggregation import NUMERIC_AGGS
from databroom.workflow import checks, collected, decisions, loops
from databroom.workflow.bindings import (ASSERT, COLLECTED, KEEPING_KINDS, MEASURING_KINDS, accepted_types, names_in,
                                         takes)
from databroom.workflow.branches import ALLOW_SKIPPED, EXPECTED, SELECT, expected_problem
from databroom.workflow.collected import COLLECTION
from databroom.workflow.decisions import DECISION_KINDS, IF, SWITCH
from databroom.workflow.loops import LOOP_INPUT, LoopProblem
from databroom.workflow.model import ENGINES as ENGINE_CHOICES
from databroom.workflow.model import FOR_EACH, PARAMETER_TYPES, WorkflowError
from databroom.workflow.parameters import target_types
from databroom.workflow.show import MAX_SHOWN_ROWS, SHOW, check_show, needs_table

ENGINES = ("pandas", "polars")
# The operation registry's kind of each node kind that runs one operation
OPERATION_KINDS = {"operation": registry.TRANSFORM, "combine": registry.INTEGRATION,
                   "validation": registry.VALIDATION}
# What a "custom" node runs: a user's function (its code) or a macro (operations of the catalog)
CUSTOM_OPERATIONS = (custom.OPERATION, macros.OPERATION)
# How much of the history of its data a source goes through, besides {"step": id}
CURRENT, ORIGINAL = "current", "original"
SOURCE_STATES = (CURRENT, ORIGINAL)
# The kinds that can be made from a component: a pipeline, or a function or a macro of the user
COMPONENT_KINDS = ("subpipeline", "custom")
# The kinds that can take values from somewhere else ("bindings")
BOUND_KINDS = (*OPERATION_KINDS, *COMPONENT_KINDS, *KEEPING_KINDS)
# The kinds that give the table they get, in the engine it is in, or none
PASSING_KINDS = (*DECISION_KINDS, SELECT, ASSERT, "output", SHOW, LOOP_INPUT, COLLECTION)
# The node that takes one value out of a table: how, besides taking the only one there is
VALUE = "value"
ONLY = "only"
MEASURES = (ONLY, "min", "max", "sum", "mean", "median", "std", "var", "first", "last", "count", "nunique", "size")


@dataclass(frozen=True)
class PortType:
    """A kind of value that goes through a connection. ``accepts``: the types that can be connected to it."""

    name: str
    accepts: Tuple[str, ...]


@dataclass(frozen=True)
class Port:
    """A connection point of a node. A ``variadic`` one takes several connections, at least ``min``, in the order
    of their ``order``; any other takes one."""

    name: str
    type: str = "dataset"
    required: bool = True
    variadic: bool = False
    min: int = 1


@dataclass(frozen=True)
class NodeType:
    """A node kind. ``ports(node)`` gives its ``(inputs, outputs)``, and raises ``WorkflowError`` when the node's
    ``config`` is wrong, since its ports cannot be told then."""

    kind: str
    ports: Callable[[Dict[str, Any]], Tuple[List[Port], List[Port]]]
    effects: Tuple[str, ...] = ()


PORT_TYPES: Dict[str, PortType] = {}
NODE_TYPES: Dict[str, NodeType] = {}


def register_port_type(name: str, accepts: Sequence[str] = ()) -> None:
    PORT_TYPES[name] = PortType(name, (name, *accepts))


def register_node_type(node_type: NodeType) -> None:
    NODE_TYPES[node_type.kind] = node_type


def ports_of(node: Dict[str, Any]) -> Tuple[List[Port], List[Port]]:
    """``(inputs, outputs)`` of a node (``unsupported_node``, ``unknown_operation``, ``invalid_config``...)."""
    node_type = NODE_TYPES.get(node["kind"])
    if node_type is None:
        raise WorkflowError("unsupported_node", f"Node '{node['id']}': '{node['kind']}' nodes are not supported",
                            node["id"])
    if node.get("bindings") and node["kind"] not in BOUND_KINDS:
        raise _wrong(node, f"a '{node['kind']}' node takes no values from other places ('bindings')")
    check_measures(node)
    _check_rule(node)
    if node["kind"] == "output":
        if node["config"].get("engine") not in (None, "inherit"):
            raise WorkflowError("invalid_config", f"Node '{node['id']}': an output gives the table it gets, so it has "
                                                  "no 'engine'", node["id"])
        if "snapshot" in node:
            raise _wrong(node, "an output gives the table it gets, so it has no 'snapshot'; freeze the node before it")
    elif node["kind"] in PASSING_KINDS:
        if node["config"].get("engine") not in (None, "inherit"):
            raise _wrong(node, "it gives the table it gets, in the engine it is in, so it has no 'engine'")
        if "snapshot" in node and node["kind"] != SELECT:
            raise _wrong(node, "it has to look at the table each time, so it has no 'snapshot'; freeze the node before "
                               "it")
    elif node["config"].get("engine") not in (None, *ENGINE_CHOICES):
        raise WorkflowError("invalid_config", f"Node '{node['id']}': 'engine' is one of {', '.join(ENGINE_CHOICES)}",
                            node["id"])
    if "component" in node:
        _check_component(node)
    inputs, outputs = node_type.ports(node)
    problem = unsafe_retry(node, runs_own_code(node))
    if problem is not None:
        raise problem
    return inputs + _alternative_port(node), outputs


FALLBACK = "fallback"


def _alternative_port(node: Dict[str, Any]) -> List[Port]:
    return [Port(FALLBACK)] if (node.get("on_error") or {}).get("fallback") == "connection" else []


def own_rule(node: Dict[str, Any]) -> bool:
    """Whether a node says something of its own about what to do when it fails."""
    rule = node.get("on_error") or {}
    return bool(rule.get("retries") or rule.get("fallback"))


def runs_own_code(node: Dict[str, Any]) -> bool:
    """Whether a node runs a function of the user, which may do anything (the history of a source is not here)."""
    config = node["config"]
    if node["kind"] == FOR_EACH:
        return any(runs_own_code(inner) for inner in loops.inner_nodes(node))
    if node["kind"] == "custom":
        return config.get("operation") == custom.OPERATION
    if node["kind"] != "subpipeline":
        return False
    return any(step["function"] == custom.OPERATION for step in pipeline_io.migrate(config.get("pipeline"))["steps"])


def unsafe_retry(node: Dict[str, Any], own_code: bool) -> Optional[WorkflowError]:
    """The problem of trying again code that may have done something outside before it failed."""
    rule = node.get("on_error") or {}
    if not own_code or not rule.get("retries") or rule.get("safe_to_repeat"):
        return None
    return _wrong(node, "it runs your own code, which may have effects outside; to try it again say that it can be "
                        "repeated ('on_error.safe_to_repeat': true)")


def measure_problem(measure: Any, column: Any, kind: Any) -> Optional[str]:
    """What is wrong with a measure of a table, if anything is."""
    if measure not in MEASURES:
        return f"'measure' is one of {', '.join(MEASURES)}"
    if measure != "size" and not (isinstance(column, str) and column.strip()):  # that is how many rows there are
        return "'column' must be a non-empty string"
    if kind not in measure_types(measure):
        return f"'type' is one of {', '.join(measure_types(measure))} with the measure '{measure}'"
    return None


def check_measures(node: Dict[str, Any]) -> None:
    """Raise what is wrong with the values that a node takes from measures of its table."""
    for target, source in (node.get("bindings") or {}).items():
        if "measure" not in source:
            continue
        if node["kind"] not in MEASURING_KINDS:
            raise _wrong(node, f"the value of '{target}' is a measure of its table, which only "
                               f"{', '.join(MEASURING_KINDS)} nodes take; for others, take it with a 'value' node")
        problem = measure_problem(source["measure"], source.get("column"), source["type"])
        if problem is not None:
            raise _wrong(node, f"the value of '{target}': {problem}")
        types = target_types(node, target) or ()
        if source["type"] not in types:
            raise _wrong(node, f"the value of '{target}' is a {source['type']}, and it takes a {' or a '.join(types)}",
                         "incompatible_type")


def _check_rule(node: Dict[str, Any]) -> None:
    if node["kind"] == FOR_EACH and own_rule(node):
        raise _wrong(node, "a loop gives several things, and no table can take their place: it has no 'on_error'. The "
                           "nodes inside have their own, and 'on_round_error' says what to do when a round fails")
    if node["kind"] in (SHOW, COLLECTION, LOOP_INPUT) and own_rule(node):
        raise _wrong(node, "it would do the same again, and no table can take its place: it has no 'on_error'")
    if node["kind"] in (*DECISION_KINDS, SELECT) and own_rule(node):
        raise _wrong(node, "no table can take the place of what it chooses, and trying again would choose the same: it "
                           "has no 'on_error'")
    if node["kind"] == ASSERT and own_rule(node) and (node["on_error"].get("retries")
                                                      or node["on_error"].get("fallback") == "input"):
        raise _wrong(node, "its rules would say the same again, and what it gets is what they refuse: it has no "
                           "'retries', and its 'fallback' can only be another table ('connection')")
    if node["kind"] == "output" and own_rule(node):
        raise _wrong(node, "an output gives the table it gets, so it has no 'on_error'")
    if node["kind"] == VALUE and (node.get("on_error") or {}).get("fallback"):
        raise _wrong(node, "it gives a value, so no table can take its place: it has no 'fallback'")
    if node["kind"] == "source" and (node.get("on_error") or {}).get("fallback") == "input":
        raise _wrong(node, "a source has no input to give in its place; use 'fallback': 'connection'")


def _check_component(node: Dict[str, Any]) -> None:
    """A node that follows the latest version of a component has none until it is given."""
    component = node["component"]
    if node["kind"] not in COMPONENT_KINDS:
        raise _wrong(node, f"only {' and '.join(COMPONENT_KINDS)} nodes are made from a 'component'")
    if component["mode"] != "live":
        return
    kwargs = node["config"].get("kwargs")
    if "pipeline" in node["config"] or "operation" in node["config"] or (
            isinstance(kwargs, dict) and set(kwargs) - {"params"}):
        raise _wrong(node, "it follows the latest version of its component, so it carries none of its own")
    raise _wrong(node, f"it follows the latest version of '{component.get('name') or component['id']}': give that "
                       f"version as the component '{component['id']}', or pin the node at one", "unresolved_component")


def fixed_ports(node: Dict[str, Any]) -> Optional[Tuple[List[Port], List[Port]]]:
    """The ports a node has however it is configured, for one whose ``config`` is wrong (one just placed, without
    its parameters), so that its connections can still be checked. ``None`` when nothing tells them. The ``ref:``
    inputs of a referential check are not among them: they are named by its parameters."""
    kind, config, other = node["kind"], node["config"], _alternative_port(node)
    if kind == "source":
        return other, [Port("dataset")]
    if kind == "output":
        return [Port("input")], []
    if kind in ("custom", "subpipeline"):
        return [Port("input")] + other, [RESULT]
    if kind == VALUE and config.get("type") in PARAMETER_TYPES:
        return [Port("input")], [Port(VALUE, config["type"])]
    if kind in DECISION_KINDS:
        return [Port("input")], [Port(name) for name in decisions.outputs_of(node)]
    if kind == SELECT:
        return [BRANCHES], [RESULT]
    if kind == ASSERT:
        return [Port("input")] + other, ASSERT_OUTPUTS
    if kind == FOR_EACH:
        return _loop_inputs(node), _loop_outputs(node)
    if kind == LOOP_INPUT:
        return [], [Port("dataset")]
    if kind == COLLECTION:
        return [], []
    if kind == SHOW:
        return [Port("input", required=False)], []
    name = config.get("operation")
    if kind in OPERATION_KINDS and isinstance(name, str) and registry.exists(name):
        spec = registry.get(name)
        if not spec.internal and spec.kind == OPERATION_KINDS[kind]:
            return operation_inputs(spec) + other, [RESULT]
    return None


# ---------------------------------------------------------------------------
# Node kinds
# ---------------------------------------------------------------------------

RESULT = Port("result")
BRANCHES = Port("inputs", variadic=True, min=2)
EACH_TABLE = Port("inputs", variadic=True, min=1)
ASSERT_OUTPUTS = [Port(checks.DATA), Port(checks.REPORT)]


def _wrong(node: Dict[str, Any], message: str, code: str = "invalid_config") -> WorkflowError:
    return WorkflowError(code, f"Node '{node['id']}': {message}", node["id"])


def _named(node: Dict[str, Any], key: str) -> str:
    value = node["config"].get(key)
    if not isinstance(value, str) or not value.strip():
        raise _wrong(node, f"'{key}' must be a non-empty string")
    return value


def _source_ports(node):
    _named(node, "source")
    state = node["config"].get("state")
    if state not in (None, *SOURCE_STATES) and not (
            isinstance(state, dict) and isinstance(state.get("step"), str) and state["step"]):
        raise _wrong(node, f"'state' is one of {', '.join(SOURCE_STATES)}, or {{'step': the id of the last step of its "
                           "history that is applied}")
    return [], [Port("dataset")]


def _output_ports(node):
    _named(node, "name")
    return [Port("input")], []


def _spec(node: Dict[str, Any], name: str) -> registry.OperationSpec:
    if not registry.exists(name) or registry.get(name).internal:
        raise _wrong(node, f"there is no operation '{name}'", "unknown_operation")
    return registry.get(name)


def operation_inputs(spec: registry.OperationSpec) -> List[Port]:
    """One port per table the operation works on: the datasets it names come from connections."""
    datasets = spec.dataset_params()
    if not datasets:
        return [Port("input")]
    if any(param.kind == "datasets" for param in datasets):  # the current table and the others, in order
        return [BRANCHES]
    return [Port("left"), Port("right", required=datasets[0].required)]


def _left_out(spec: registry.OperationSpec, param: registry.Param) -> Optional[str]:
    """Why the configuration of a node does not take ``param``, or ``None`` when it does."""
    if param.kind in ("dataset", "datasets"):
        return f"'{param.name}' comes from a connection, not from the configuration"
    if param.name == "output" and spec.supports_output:
        return "'output' is not used here: the result of the node is its 'result' port"
    return None


def _check_values(node: Dict[str, Any], spec: registry.OperationSpec, args: list, kwargs: dict) -> Dict[str, Any]:
    """Check the parameters as far as it can be done without data, and give them by name. Those that come from
    somewhere else, and the expressions with names that do, are checked when their values are known."""
    bound = spec.bind(args, kwargs)
    elsewhere = set(node.get("bindings") or {})
    for param in spec.params:
        left_out = _left_out(spec, param)
        if left_out is not None:
            if param.name in bound or param.name in elsewhere:
                raise _wrong(node, left_out)
        elif param.name in elsewhere:
            if param.name in bound:
                raise _wrong(node, f"'{param.name}' has a value of its own and another that comes from somewhere else: "
                                   "leave one")
        elif elsewhere and param.name in bound and names_in(spec, param.name, bound[param.name]) & elsewhere:
            continue
        elif param.name not in bound:
            if param.required:
                raise _wrong(node, f"'{spec.name}' needs '{param.name}'")
        elif not spec.legacy:  # the original operations take their parameters untouched
            registry._normalize_value(spec.name, param, bound[param.name], None, None)
    return bound


def _references(node: Dict[str, Any], spec: registry.OperationSpec, params: Dict[str, Any]) -> List[str]:
    """The datasets named inside the parameters (referential checks)."""
    if spec.dataset_refs is None:
        return []
    try:
        found = spec.dataset_refs(params)
    except TypeError:  # values that cannot even be compared
        found = [None]
    if not all(registry.valid_alias(alias) for alias in found):
        raise _wrong(node, "a referential check needs the name of a dataset in 'other' (letters, digits and '_')")
    return found


def _operation_ports(kind: str):
    def ports(node):
        config = node["config"]
        spec = _spec(node, _named(node, "operation"))
        if spec.kind != OPERATION_KINDS[kind]:
            right = next(other for other, expected in OPERATION_KINDS.items() if expected == spec.kind)
            raise _wrong(node, f"'{spec.name}' goes in a '{right}' node, not in a '{kind}' one")
        args, kwargs = config.get("args", []), config.get("kwargs", {})
        if not isinstance(args, list) or not isinstance(kwargs, dict):
            raise _wrong(node, "'args' must be a list and 'kwargs' an object")
        _check_omissions(node)
        try:
            references = _references(node, spec, _check_values(node, spec, args, kwargs))
        except registry.OperationError as exc:
            raise _wrong(node, str(exc)) from exc
        return operation_inputs(spec) + [Port(f"ref:{alias}") for alias in references], [RESULT]

    return ports


def _check_omissions(node: Dict[str, Any]) -> None:
    """What a node that joins several tables says of the branches that may not run."""
    config = node["config"]
    allowed, expected = config.get(ALLOW_SKIPPED), config.get(EXPECTED)
    if allowed is None and expected is None:
        return
    if config["operation"] != "concat":
        raise _wrong(node, f"only 'concat' has '{ALLOW_SKIPPED}' and '{EXPECTED}'")
    if not isinstance(allowed, (bool, type(None))):
        raise _wrong(node, f"'{ALLOW_SKIPPED}' must be true or false")
    if expected is not None:
        problem = expected_problem(expected) if allowed else (
            f"'{EXPECTED}' is for a concat that goes on without the branches left out ('{ALLOW_SKIPPED}': true)")
        if problem is not None:
            raise _wrong(node, problem)


def _custom_ports(node):
    config = node["config"]
    name = config.get("operation")
    if name not in CUSTOM_OPERATIONS:
        raise _wrong(node, f"'operation' is one of {', '.join(CUSTOM_OPERATIONS)}")
    args, kwargs = config.get("args", []), config.get("kwargs", {})
    if args != [] or not isinstance(kwargs, dict):
        raise _wrong(node, "a custom node takes its parameters by name, in 'kwargs'")
    try:
        given = registry.get(name).bind([], kwargs)
        values = given.get("params") or {}
        if not isinstance(values, dict):
            raise _wrong(node, "'params' must be an object")
        if name == custom.OPERATION:
            if not isinstance(given.get("name"), str) or not isinstance(given.get("source"), str):
                raise _wrong(node, "a function needs its 'name' and its 'source'")
            definition = custom.read_definition(given["source"], given["name"])  # read, never run
        else:
            definition = macros.read_macro(given.get("definition"))
        _check_values(node, definition.spec(), [], values)
    except registry.OperationError as exc:
        raise _wrong(node, str(exc)) from exc
    return [Port("input")], [RESULT]


def _pinned(node: Dict[str, Any], alias: str, source: Any) -> bool:
    """Whether a dataset of a subpipeline's pipeline is a snapshot it carries (a file with its digest)."""
    if not isinstance(source, dict) or not source.get("sha256"):
        return False
    if not isinstance(source.get("path"), str) or not source["path"]:
        raise _wrong(node, f"the snapshot '{alias}' needs a 'path'")
    if not isinstance(source.get("read_options") or {}, dict):
        raise _wrong(node, f"the 'read_options' of the snapshot '{alias}' must be an object")
    return True


def _external_datasets(node: Dict[str, Any], document: Dict[str, Any]) -> List[str]:
    """The datasets the steps of a pipeline read that neither an earlier step makes nor a pinned file holds."""
    made = {alias for alias, source in document["datasets"].items() if _pinned(node, alias, source)}
    needed: Dict[str, None] = {}
    for step in document["steps"]:
        name = step["function"]
        if not registry.exists(name):
            raise _wrong(node, f"there is no operation '{name}'", "unknown_operation")
        spec = registry.get(name)
        try:
            params = spec.bind(step["args"], step["kwargs"])
        except registry.OperationError as exc:
            raise _wrong(node, str(exc)) from exc
        needed.update(dict.fromkeys(alias for alias in guides.datasets_used(name, params) if alias not in made))
        if spec.supports_output and params.get("output"):
            made.add(params["output"])
    return list(needed)


def _subpipeline_ports(node):
    try:
        document = pipeline_io.migrate(node["config"].get("pipeline"))
    except pipeline_io.PipelineFormatError as exc:
        raise _wrong(node, str(exc)) from exc
    if not document["steps"]:
        raise _wrong(node, "the pipeline has no steps")
    return [Port("input")] + [Port(f"ref:{alias}") for alias in _external_datasets(node, document)], [RESULT]


def measure_types(measure: str) -> Tuple[str, ...]:
    """The types of value that a measure can give."""
    return ("float", "integer") if measure in NUMERIC_AGGS or measure in ("count", "nunique", "size") else (
        PARAMETER_TYPES)


def _value_ports(node):
    config = node["config"]
    problem = measure_problem(config.get("measure"), config.get("column"), config.get("type"))
    if problem is not None:
        raise _wrong(node, problem)
    return [Port("input")], [Port(VALUE, config["type"])]


def _decision_ports(node):
    try:
        decisions.check_decision(node)
    except ValueError as exc:
        raise _wrong(node, str(exc)) from exc
    return [Port("input")], [Port(name) for name in decisions.outputs_of(node)]


def _select_ports(node):
    config = node["config"]
    if not isinstance(config.get("optional", False), bool):
        raise _wrong(node, "'optional' must be true or false")
    problem = expected_problem(config[EXPECTED]) if config.get(EXPECTED) is not None else None
    if problem is not None:
        raise _wrong(node, problem)
    return [BRANCHES], [RESULT]


def _assert_ports(node):
    try:
        checks.check_checks(node)
    except ValueError as exc:
        raise _wrong(node, str(exc)) from exc
    others = checks.references(node)
    if not all(registry.valid_alias(alias) for alias in others):
        raise _wrong(node, "a referential check needs the name of a dataset in 'other' (letters, digits and '_')")
    return [Port("input")] + [Port(f"ref:{alias}") for alias in others], ASSERT_OUTPUTS


def _loop_inputs(node: Dict[str, Any]) -> List[Port]:
    return [EACH_TABLE if loops.is_loop_over_tables(node) else Port("input"),
            *(Port(loops.TABLE + name) for name in loops.fixed_tables(node))]


def _loop_outputs(node: Dict[str, Any]) -> List[Port]:
    """What a loop gives. A frozen one gives the only table it has."""
    return [Port(name, kind) for name, kind in loops.given_types(node).items()
            if "snapshot" not in node or name != loops.SUMMARY]


def _loop_ports(node):
    try:
        loops.check_loop(node)
    except LoopProblem as exc:
        problem = _wrong(node, str(exc))
        problem.inside = exc.inside
        raise problem from exc
    if "snapshot" in node and list(loops.given_types(node).values()) != ["dataset", "dataset"]:
        raise _wrong(node, "a snapshot holds one table, so only a loop that gives a single table can be frozen")
    return _loop_inputs(node), _loop_outputs(node)


def _loop_input_ports(node):
    return [], [Port("dataset")]


def _collection_ports(node):
    _named(node, "name")
    problem = collected.collection_problem(node["config"])
    if problem is not None:
        raise _wrong(node, problem)
    if COLLECTED not in (node.get("bindings") or {}):
        raise _wrong(node, f"say in 'bindings' where the '{COLLECTED}' of each round comes from")
    return [], []


def _show_ports(node):
    try:
        check_show(node)
    except ValueError as exc:
        raise _wrong(node, str(exc)) from exc
    return [Port("input", required=needs_table(node))], []


for _name in ("dataset", *PARAMETER_TYPES):
    # a whole number is a valid decimal one; nothing else is converted
    register_port_type(_name, ("integer",) if _name == "float" else ())
for _name in (*collected.LIST_TYPES, *collected.DICT_TYPES):
    register_port_type(_name, collected.accepted_from(_name))

register_node_type(NodeType("source", _source_ports, ("reads_file",)))
for _kind in OPERATION_KINDS:
    register_node_type(NodeType(_kind, _operation_ports(_kind)))
register_node_type(NodeType("custom", _custom_ports, ("runs_code",)))
register_node_type(NodeType("subpipeline", _subpipeline_ports))
register_node_type(NodeType(VALUE, _value_ports))
for _kind in DECISION_KINDS:
    register_node_type(NodeType(_kind, _decision_ports))
register_node_type(NodeType(SELECT, _select_ports))
register_node_type(NodeType(ASSERT, _assert_ports))
register_node_type(NodeType(FOR_EACH, _loop_ports))
register_node_type(NodeType(LOOP_INPUT, _loop_input_ports))
register_node_type(NodeType(COLLECTION, _collection_ports))
register_node_type(NodeType(SHOW, _show_ports))
register_node_type(NodeType("output", _output_ports, ("writes_file",)))


# ---------------------------------------------------------------------------
# The catalog, for interfaces
# ---------------------------------------------------------------------------

def node_ports(node: Dict[str, Any]) -> Dict[str, List[Dict[str, Any]]]:
    """``{"inputs": [...], "outputs": [...]}`` of a configured node: some ports depend on its ``config``."""
    inputs, outputs = ports_of(node)
    return {"inputs": [asdict(port) for port in inputs], "outputs": [asdict(port) for port in outputs]}


def node_bindings(node: Dict[str, Any]) -> Dict[str, List[Any]]:
    """What a node can take from somewhere else with ``bindings``: ``params`` (``{"name", "types"}``), of its operation,
    function or macro, and ``names``: those its expressions use, which are columns unless they are bound. In a node
    that decides, in the rules of an ``assert`` about the whole table and in the text of a ``show``, every name has to
    be bound. Nothing when the node takes no values or what it does cannot be read."""
    found = takes(node) if node["kind"] in BOUND_KINDS else None
    if found is None:
        return {"params": [], "names": []}
    if node["kind"] == COLLECTION or node["kind"] == SWITCH and node["config"].get("mode") == decisions.BY_VALUE:
        return {"params": [{"name": name, "types": list(found.types)} for name in found.names], "names": []}
    params = [] if found.spec is None else [{"name": name, "types": list(accepted_types(found.spec, param))}
                                            for name, param in found.params.items()
                                            if _left_out(found.spec, param) is None]
    return {"params": [item for item in params if item["types"]], "names": sorted(found.names)}


def port_types() -> List[Dict[str, Any]]:
    """The port types and, for each one, the types that can be connected to it."""
    return [{"name": item.name, "accepts": list(item.accepts)} for item in PORT_TYPES.values()]


def _translations(spec: registry.OperationSpec) -> List[str]:
    """The languages that have a translation of the operation. Some parameter values may still have none."""
    from databroom.generators.base import LANGUAGE_LABELS
    from databroom.generators.emitters import get_emitter, lower, steps_from_history

    # presets and composite operations are translated as the operations they expand to
    steps = lower(steps_from_history([{"function": spec.name, "kwargs": dict(spec.example or {})}]))
    found = []
    for language in LANGUAGE_LABELS:
        emitter = get_emitter(language).emitter if language != "broom" else None
        if emitter is None or all(emitter.supports(step.function) and step.function not in emitter.refused
                                  for step in steps):
            found.append(language)
    return found


def _operation_entry(spec: registry.OperationSpec) -> Dict[str, Any]:
    return {"name": spec.name, "inputs": [asdict(port) for port in operation_inputs(spec)],
            "outputs": [asdict(RESULT)], "engines": list(ENGINES), "deterministic": True, "effects": [],
            "params": [param.name for param in spec.params if _left_out(spec, param) is None],
            "translations": _translations(spec)}


def _measures() -> List[Dict[str, Any]]:
    return [{"name": measure, "types": list(measure_types(measure)), "column": measure != "size"}
            for measure in MEASURES]


def describe_nodes() -> List[Dict[str, Any]]:
    """The node kinds. Those that run an operation list their ``operations`` (parameters and texts are in the
    operation registry); the others give their ports. ``places``: where each one can be, in the ``workflow`` or inside
    a ``loop``."""
    found = []
    for node_type in NODE_TYPES.values():
        item: Dict[str, Any] = {"kind": node_type.kind, "effects": list(node_type.effects),
                                "places": [place for place, others in (("workflow", loops.INNER_KINDS),
                                                                       ("loop", loops.OUTER_KINDS))
                                           if node_type.kind not in others]}
        kind = OPERATION_KINDS.get(node_type.kind)
        if kind is not None:
            item["operations"] = [_operation_entry(spec) for spec in registry.all_operations() if spec.kind == kind]
        elif node_type.kind == "source":
            item.update(inputs=[], outputs=[asdict(Port("dataset"))])
        elif node_type.kind == "output":
            item.update(inputs=[asdict(Port("input"))], outputs=[])
        elif node_type.kind in ("custom", "subpipeline"):
            item.update(inputs=[asdict(Port("input"))], outputs=[asdict(RESULT)])
        elif node_type.kind == VALUE:  # the type of its output is the one it is configured with
            item.update(inputs=[asdict(Port("input"))], outputs=[asdict(Port(VALUE, PARAMETER_TYPES[0]))],
                        measures=_measures())
        elif node_type.kind == SELECT:
            item.update(inputs=[asdict(BRANCHES)], outputs=[asdict(RESULT)])
        elif node_type.kind == ASSERT:
            item.update(inputs=[asdict(Port("input"))], outputs=[asdict(port) for port in ASSERT_OUTPUTS],
                        measures=_measures(), severities=list(checks.SEVERITIES),
                        checks=[{"type": name, "keys": checks.check_keys(name)} for name in checks.CHECK_TYPES])
        elif node_type.kind == FOR_EACH:  # with an input for each fixed table, and an output for each thing it gives
            item.update(inputs=[asdict(Port("input"))], outputs=[asdict(Port(loops.SUMMARY))],
                        over=list(loops.LOOPS_OVER), shapes=list(loops.SHAPES), align=list(loops.ALIGNMENTS),
                        on_round_error=list(loops.ROUND_ERRORS), default_rounds=loops.DEFAULT_ROUNDS,
                        max_rounds=loops.MAX_ROUNDS)
        elif node_type.kind == LOOP_INPUT:
            item.update(inputs=[], outputs=[asdict(Port("dataset"))])
        elif node_type.kind == COLLECTION:
            item.update(inputs=[], outputs=[], forms=list(collected.FORMS), types=list(PARAMETER_TYPES))
        elif node_type.kind == SHOW:
            item.update(inputs=[asdict(Port("input", required=False))], outputs=[], measures=_measures(),
                        max_rows=MAX_SHOWN_ROWS)
        elif node_type.kind in DECISION_KINDS:  # a switch has one more output for each of its cases
            names = decisions.outputs_of({"kind": node_type.kind, "config": {}})
            item.update(inputs=[asdict(Port("input"))], outputs=[asdict(Port(name)) for name in names],
                        measures=_measures(), **({"modes": list(decisions.SWITCH_MODES)} if node_type.kind != IF
                                                 else {}))
        found.append(item)
    return found
