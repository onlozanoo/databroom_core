"""What of a node can take its value from somewhere else, and how the value gets there.

A binding (``node["bindings"][target]``) goes either into a parameter of the operation that holds one value (a number, a
text, a column…), or into a name that the expressions of the node use. What holds an expression, a list or an object
takes none: a value is always a value, and never read as an expression.

The nodes that decide (``if``, ``switch``) or check (``assert``) take values too, which can also be a measure of the
table they get. Theirs stay in ``bindings``, written as constants once they are known.
"""

import copy
import datetime
from dataclasses import dataclass
from typing import Any, Callable, Dict, FrozenSet, List, Mapping, Optional, Set, Tuple

from databroom.core import custom, macros, pipeline_io, registry
from databroom.core.expr import ExpressionError, bind_names, free_names, parse_expression
from databroom.workflow.decisions import DATUM, DATUM_TYPES, DECISION_KINDS, expressions_of, names_of
from databroom.workflow.model import PARAMETER_TYPES, type_of

ASSERT = "assert"
# The kinds whose values may be a measure of the table they get, and stay in their "bindings"
MEASURING_KINDS = (*DECISION_KINDS, ASSERT)

# The types that each kind of parameter of an operation takes
_KIND_TYPES = {"int": ("integer",), "float": ("float", "integer"), "bool": ("bool",), "str": ("string",),
               "column": ("string",), "new_column": ("string",), "any": ("float", "integer", "string", "bool")}
# A value of each type, to check an expression before the real one is known
SAMPLES = {"float": 1.0, "integer": 1, "string": "2000-01-01", "bool": True, "date": "2000-01-01"}

Change = Callable[[str], str]


def accepted_types(spec: registry.OperationSpec, param: registry.Param) -> Tuple[str, ...]:
    """The types of value a parameter can be given; none when it does not hold a single value."""
    if param.kind == "choice":
        return tuple(kind for kind in PARAMETER_TYPES if kind in {type_of(choice) for choice in param.choices})
    found = _KIND_TYPES.get(param.kind, ())
    # what expands into a formula takes a date as {"date": …}
    return (*found, "date") if param.kind == "any" and spec.expand is not None else found


# ---------------------------------------------------------------------------
# The expressions of a node
# ---------------------------------------------------------------------------

def _condition(value: Any, change: Change) -> Any:
    """A condition: an expression, or the structured form, which has them in ``{"expr": …}``."""
    if isinstance(value, str):
        return change(value)
    if isinstance(value, list):
        return [_condition(item, change) for item in value]
    if isinstance(value, dict):
        return {key: _condition(item, change) if key in ("all", "any", "not", "expr") else item
                for key, item in value.items()}
    return value


def _operand(value: Any, change: Change) -> Any:
    """A value that may be ``{"expr": …}``."""
    if isinstance(value, dict) and set(value) == {"expr"} and isinstance(value["expr"], str):
        return {"expr": change(value["expr"])}
    return value


def _each(changes: Mapping[str, Callable[[Any, Change], Any]]) -> Callable[[Any, Change], Any]:
    """A list of objects with expressions in some of their keys."""
    def walk(value: Any, change: Change) -> Any:
        if not isinstance(value, list):
            return value
        return [{key: changes[key](item, change) if key in changes else item for key, item in entry.items()}
                if isinstance(entry, dict) else entry for entry in value]

    return walk


def _columns(value: Any, change: Change) -> Any:
    """``{column: expression}``."""
    if not isinstance(value, dict):
        return value
    return {key: change(item) if isinstance(item, str) else item for key, item in value.items()}


# The parameters that hold expressions inside a list or an object
_INSIDE = {("derive", "expressions"): _columns,
           ("case_when", "rules"): _each({"when": _condition, "then": _operand}),
           ("validate", "checks"): _each({"expr": _condition, "min": _operand, "max": _operand})}


def change_checks(checks: Any, change: Change) -> Any:
    """The rules of ``validate`` or of an ``assert`` with ``change`` made to each expression in them."""
    return _INSIDE["validate", "checks"](checks, change)


def _changed(spec: registry.OperationSpec, name: str, value: Any, change: Change) -> Any:
    """The value of a parameter with ``change`` made to each expression in it."""
    if (spec.name, name) in _INSIDE:
        return _INSIDE[spec.name, name](value, change)
    kind = next((param.kind for param in spec.params if param.name == name), None)
    if kind == "condition" or kind == "expression" and isinstance(value, str):
        return _condition(value, change)
    return _operand(value, change) if kind == "any" else value


def names_in(spec: registry.OperationSpec, name: str, value: Any) -> Set[str]:
    """The bare names in the expressions of a parameter: columns, or names that a binding gives a value to."""
    found: Set[str] = set()

    def collect(text: str) -> str:
        found.update(free_names(text))
        return text

    _changed(spec, name, value, collect)
    return found


# ---------------------------------------------------------------------------
# Nodes
# ---------------------------------------------------------------------------

def _own(node: Mapping[str, Any]) -> Tuple[registry.OperationSpec, Dict[str, Any]]:
    """What a node that runs one operation asks for, and the values it is configured with."""
    config = node["config"]
    kwargs = config.get("kwargs") or {}
    if node["kind"] != "custom":
        spec = registry.get(config["operation"])
        return spec, dict(spec.bind(config.get("args") or [], kwargs))
    if config["operation"] == custom.OPERATION:
        spec = custom.read_definition(kwargs["source"], kwargs["name"]).spec()
    else:
        spec = macros.read_macro(kwargs["definition"]).spec()
    return spec, dict(kwargs.get("params") or {})


def _steps(node: Mapping[str, Any]) -> List[Dict[str, Any]]:
    """The steps of a subpipeline, with their parameters by name."""
    steps = []
    for step in pipeline_io.migrate(node["config"]["pipeline"])["steps"]:
        params = dict(registry.get(step["function"]).bind(step["args"], step["kwargs"]))
        steps.append({**step, "args": [], "kwargs": params})
    return steps


@dataclass(frozen=True)
class Takes:
    """What a node can be given: the ``params`` of its operation (none in a subpipeline, whose steps have their own),
    those that have a value already (``filled``) and the ``names`` that its expressions use, in all its steps, with the
    ``types`` that they take when it is not any."""

    spec: Optional[registry.OperationSpec]
    params: Dict[str, registry.Param]
    filled: FrozenSet[str]
    names: FrozenSet[str]
    types: Tuple[str, ...] = tuple(SAMPLES)


def _taken_to_look(node: Mapping[str, Any]) -> Takes:
    """What a node that decides or checks can be given."""
    if node["kind"] in DECISION_KINDS:
        names = names_of(node)
        by_value = names == {DATUM} and node["config"].get("mode") == DATUM
        return Takes(None, {}, frozenset(), frozenset(names), DATUM_TYPES if by_value else tuple(SAMPLES))
    names = set()

    def collect(text: str) -> str:
        names.update(free_names(text))
        return text

    change_checks(node["config"].get("checks"), collect)
    return Takes(None, {}, frozenset(), frozenset(names))


def unreadable(node: Mapping[str, Any]) -> Optional[str]:
    """What is wrong with the first expression that cannot be read of a node that decides or checks: its names are not
    known."""
    texts: List[str] = []
    if node["kind"] in DECISION_KINDS:
        texts = expressions_of(node)
    elif node["kind"] == ASSERT:
        change_checks(node["config"].get("checks"), lambda text: (texts.append(text), text)[1])
    for text in texts:
        try:
            parse_expression(text)
        except ExpressionError as exc:
            return str(exc)
    return None


def takes(node: Mapping[str, Any]) -> Optional[Takes]:
    """What a node can be given, or ``None`` when what it does cannot be read."""
    if node["kind"] in MEASURING_KINDS:
        return _taken_to_look(node)
    try:
        if node["kind"] == "subpipeline":
            return Takes(None, {}, frozenset(), frozenset(
                name for step in _steps(node) for key, value in step["kwargs"].items()
                for name in names_in(registry.get(step["function"]), key, value)))
        spec, values = _own(node)
    except (registry.OperationError, pipeline_io.PipelineFormatError, KeyError, TypeError, AttributeError):
        return None
    return Takes(spec, {param.name: param for param in spec.params}, frozenset(values),
                 frozenset(name for key, value in values.items() for name in names_in(spec, key, value)))


def literal(kind: Optional[str], value: Any) -> Any:
    """What a JSON value of a type is in an expression."""
    if value is None:
        return None
    if kind == "date":
        return datetime.date.fromisoformat(value)
    return float(value) if kind == "float" else value


def with_values(node: Mapping[str, Any], values: Mapping[str, Tuple[Optional[str], Any]]) -> Dict[str, Any]:
    """The node with ``values`` (target -> its type and the value) in their place, and without those bindings. One that
    decides or checks has them in its bindings, as constants."""
    if node["kind"] in MEASURING_KINDS:
        return {**node, "bindings": {**(node.get("bindings") or {}), **{
            name: {"value": value, **({"type": kind} if kind else {})} for name, (kind, value) in values.items()}}}
    found = takes(node)
    if found is None or not values:
        return dict(node)
    names = {name: literal(*given) for name, given in values.items() if name not in found.params}

    def change(text: str) -> str:
        return bind_names(text, names)

    config = copy.deepcopy(dict(node["config"]))
    if found.spec is None:
        config["pipeline"] = {**pipeline_io.migrate(config["pipeline"]), "steps": [
            {**step, "kwargs": {key: _changed(registry.get(step["function"]), key, value, change)
                                for key, value in step["kwargs"].items()}} for step in _steps(node)]}
    else:
        own = {key: _changed(found.spec, key, value, change) for key, value in _own(node)[1].items()}
        for name, (kind, value) in values.items():
            if name in found.params:
                own[name] = {"date": value} if kind == "date" and value is not None else (
                    float(value) if kind == "float" and value is not None else value)
        if node["kind"] == "custom":
            config["kwargs"] = {**config.get("kwargs", {}), "params": own}
        else:
            config.pop("args", None)
            config["kwargs"] = own
    left = {target: source for target, source in (node.get("bindings") or {}).items() if target not in values}
    # with values in its steps, a pipeline is not the version of the component it was made from any more
    changed = ("bindings", "component") if found.spec is None else ("bindings",)
    rest = {key: value for key, value in node.items() if key not in changed}
    return {**rest, "config": config, **({"bindings": left} if left else {})}


def links(nodes: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """The bindings to what another node gives, as the connections they are."""
    return [{"id": f"binding:{node['id']}:{target}",
             "from": {"node": source["node"], "port": source.get("port", "value")},
             "to": {"node": node["id"], "port": f"binding:{target}"}}
            for node in nodes for target, source in (node.get("bindings") or {}).items() if "node" in source]
