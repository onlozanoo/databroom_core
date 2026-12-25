"""Parameters of a workflow: values of a fixed type that its nodes use, and that a run can change.

A workflow declares in ``definition.parameters`` every one it uses. The value is the nearest one:

1. the one given for a run, unless the parameter is ``locked``;
2. the ``default`` the workflow declares;
3. the ``default`` of the parameter of the same id in the project;
4. the same, in the computer.

The last two are given by whoever runs the workflow and are only read. A value is never converted, wherever it comes
from: it has to be of the type the workflow declares (a whole number is a valid ``float``) and within its limits.

A node takes its values from ``bindings`` (:mod:`databroom.workflow.bindings`): a constant, a parameter, the value
another node gives, or an expression made of parameters. As :func:`databroom.workflow.resolve_components` does with the
content of components, :func:`resolve_parameters` puts the values in the configuration of the nodes, so that everything
after it (the cache, the fingerprints, what is old after a change) only sees what each node computes.
"""

import datetime
import decimal
import math
import warnings
from dataclasses import dataclass
from typing import Any, Dict, List, Mapping, Optional, Sequence, Tuple

import pandas as pd

from databroom.core.expr import ExpressionError, bind_names, columns_used, evaluate_pandas, free_names, parse_expression
from databroom.workflow.bindings import SAMPLES, accepted_types, literal, takes, unreadable, with_values
from databroom.workflow.loops import body_of, inner_nodes
from databroom.workflow.model import (WorkflowDefinition, WorkflowError, parse_parameters, parse_workflow, type_of,
                                      value_problem)

RUN, WORKFLOW, PROJECT, GLOBAL = "run", "workflow", "project", "global"
MISSING = "missing_parameter"
_ROUND = "waits_for_round"  # of the value of a round, until there is one
_OUTSIDE = {PROJECT: "of the project", GLOBAL: "of the computer"}


@dataclass(frozen=True)
class ParameterValue:
    """What a parameter is worth and the ``level`` it comes from: ``"run"``, ``"workflow"``, ``"project"``,
    ``"global"``, or ``None`` when no level gives one, and then it is null. ``code`` and ``message``: why it cannot be
    used."""

    id: str
    type: str
    value: Any = None
    level: Optional[str] = None
    code: Optional[str] = None
    message: Optional[str] = None

    def to_dict(self) -> Dict[str, Any]:
        return {"id": self.id, "type": self.type, "value": self.value, "level": self.level}


def _fits(kind: str, into: str) -> bool:
    return kind == into or (kind, into) == ("integer", "float")


def _inherited(own: Mapping[str, Any], level: str, outer: Mapping[str, Any]) -> ParameterValue:
    name, value = own["id"], outer["default"]
    problem = value_problem(own, value, f"the value {_OUTSIDE[level]}") if _fits(outer["type"], own["type"]) else (
        WorkflowError("incompatible_type", f"Parameter '{name}': the one {_OUTSIDE[level]} is a {outer['type']}, and "
                                           f"the workflow uses a {own['type']}"))
    if problem is not None:
        return ParameterValue(name, own["type"], None, level, problem.code, problem.message)
    return ParameterValue(name, own["type"], value, level)


def parameter_values(workflow: WorkflowDefinition, *, parameters: Optional[Mapping[str, Any]] = None,
                     project_parameters: Optional[Sequence[Mapping[str, Any]]] = None,
                     global_parameters: Optional[Sequence[Mapping[str, Any]]] = None) -> List[ParameterValue]:
    """
    What each parameter of the workflow is worth, in the order they are declared. One without a value, or whose value
    from outside is not what the workflow declares, says why in ``code``.

    Args:
        parameters: the values for one run, by id.
        project_parameters, global_parameters: declarations like those of the workflow, whose ``default`` is used where
            the workflow has none.

    Raises:
        WorkflowError: a value for a run is of a parameter that does not exist (``unknown_parameter``) or cannot be
            changed (``locked_parameter``), or is not valid (``incompatible_type``, ``invalid_value``); or a list from
            outside is wrong.
    """
    given = dict(parameters or {})
    outside = [(level, {item["id"]: item for item in parse_parameters(list(items or []))})
               for level, items in ((PROJECT, project_parameters), (GLOBAL, global_parameters))]
    declared = workflow.parameters
    unknown = sorted(set(given) - {item["id"] for item in declared})
    if unknown:
        raise WorkflowError("unknown_parameter", f"The workflow has no parameter '{unknown[0]}'")
    found = []
    for own in declared:
        name, kind = own["id"], own["type"]
        if name in given:
            if own.get("locked", False):
                raise WorkflowError("locked_parameter", f"Parameter '{name}': its value is set in the workflow, and a "
                                                        "run cannot change it")
            problem = value_problem(own, given[name], "the value")
            if problem is not None:
                raise problem
            found.append(ParameterValue(name, kind, given[name], RUN))
        elif "default" in own:
            found.append(ParameterValue(name, kind, own["default"], WORKFLOW))
        else:
            level, outer = next(((level, items[name]) for level, items in outside if "default" in items.get(name, {})),
                                (None, None))
            if level is not None and outer is not None:
                found.append(_inherited(own, level, outer))
            elif own.get("nullable", False) and not own.get("required", False):
                found.append(ParameterValue(name, kind))
            else:
                found.append(ParameterValue(name, kind, code=MISSING, message=(
                    f"The parameter '{name}' has no value: give it one for this run, or a default")))
    return found


# ---------------------------------------------------------------------------
# A value of its own type
# ---------------------------------------------------------------------------

def plain(value: Any) -> Any:
    """A value of pandas, polars or numpy as JSON has it (a date as its text), or ``None`` when it is missing. A
    ``ValueError`` when a parameter cannot hold it."""
    if hasattr(value, "item") and not isinstance(value, (str, bytes)):
        value = value.item()
    if isinstance(value, decimal.Decimal):
        value = float(value)
    if value is None or value is pd.NaT or value is pd.NA or isinstance(value, float) and math.isnan(value):
        return None
    if isinstance(value, datetime.datetime):
        if value.time() != datetime.time():
            raise ValueError(f"{value} has a time, and a date has none")
        value = value.date()
    if isinstance(value, datetime.date):
        return value.isoformat()
    if type_of(value) is None:
        raise ValueError(f"{value!r} is not a number, a text, a date, true or false")
    return value


def _evaluated(text: str, known: Mapping[str, ParameterValue], what: str, node_id: str) -> Tuple[str, Any]:
    """The type and the value of an expression made of parameters."""
    def wrong(code: str, message: str) -> WorkflowError:
        return WorkflowError(code, f"{what}: {message}", node_id)

    names = free_names(text)
    unknown = sorted(names - set(known))
    if unknown:
        raise wrong("unknown_parameter", f"the workflow has no parameter '{unknown[0]}'")
    for name in sorted(names):
        if known[name].code is not None:
            raise WorkflowError(known[name].code or "", f"{what}: {known[name].message}", node_id)
    literals = {name: literal(known[name].type, known[name].value) for name in names}
    try:
        node = parse_expression(bind_names(text, literals))
        columns = columns_used(node)
        if columns:
            raise ExpressionError(f"an expression of parameters has no columns ('{columns[0]}')")
    except ExpressionError as exc:
        raise wrong("invalid_config", str(exc)) from exc
    try:
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            result = evaluate_pandas(node, pd.DataFrame(index=[0]))
        result = result.iloc[0] if isinstance(result, pd.Series) else result
        is_date = isinstance(result, datetime.date)
        value = plain(result)
    except (TypeError, ValueError, ArithmeticError) as exc:
        raise wrong("invalid_value", f"{text!r} cannot be computed: {exc}") from exc
    if value is None:
        raise wrong("invalid_value", f"{text!r} gives no value")
    return "date" if is_date else type_of(value) or "", value


# ---------------------------------------------------------------------------
# Into the nodes
# ---------------------------------------------------------------------------

def _what(node: Mapping[str, Any], target: str) -> str:
    return f"Node '{node['id']}': the value of '{target}'"


def target_types(node: Mapping[str, Any], target: str) -> Optional[Tuple[str, ...]]:
    """The types a target of a node takes. ``None``: what the node does cannot be read, or the target has a value
    already, which the check of the node says. ``invalid_config`` when nothing there takes a value."""
    found = takes(node)
    if found is None or target in found.filled:
        return None
    if found.spec is not None and target in found.params:
        types = accepted_types(found.spec, found.params[target])
        if not types:
            raise WorkflowError("invalid_config", f"Node '{node['id']}': '{target}' cannot come from another value, "
                                                  "because it does not hold one; the names in its expressions can",
                                node["id"])
        return types
    if target not in found.names:
        problem = unreadable(node)
        if problem is not None:
            raise WorkflowError("invalid_config", f"Node '{node['id']}': {problem}", node["id"])
        raise WorkflowError("invalid_config", f"Node '{node['id']}': nothing uses the value given to '{target}': it is "
                                              "neither a parameter of the operation nor a name in its expressions",
                            node["id"])
    return found.types


def _check_type(node: Mapping[str, Any], target: str, types: Tuple[str, ...], kind: str) -> None:
    if not any(_fits(kind, into) for into in types):
        raise WorkflowError("incompatible_type", f"{_what(node, target)} is a {kind}, and it takes a "
                                                 f"{' or a '.join(types)}", node["id"])


def _value_of(node: Mapping[str, Any], target: str, source: Mapping[str, Any], types: Tuple[str, ...],
              known: Mapping[str, ParameterValue]) -> Tuple[Optional[str], Any]:
    """The type and the value that a binding gives, when it is not another node who gives it."""
    if "value" in source:
        value = source["value"]
        kind = source.get("type") or type_of(value)
    elif "parameter" in source:
        parameter = known.get(source["parameter"])
        if parameter is None:
            raise WorkflowError("unknown_parameter", f"{_what(node, target)}: the workflow has no parameter "
                                                     f"'{source['parameter']}'", node["id"])
        _check_type(node, target, types, parameter.type)
        if parameter.code is not None:
            raise WorkflowError(parameter.code, f"{_what(node, target)}: {parameter.message}", node["id"])
        kind, value = parameter.type, parameter.value
    else:
        kind, value = _evaluated(source["expression"], known, _what(node, target), node["id"])
        if kind == "float" and "float" not in types and "integer" in types and value == int(value):
            kind, value = "integer", int(value)  # a division gives a decimal number, whole or not
    if value is not None:
        _check_type(node, target, types, kind or "")
    return kind, value


def _inside(workflow: WorkflowDefinition, node: Dict[str, Any], known: Sequence[ParameterValue],
            problems: List[WorkflowError]) -> Dict[str, Any]:
    """A loop with the values in the nodes of its body. The value of the round is not known yet: what uses it stays
    bound, with the other values already in its expression."""
    name = node["config"].get("variable")
    body = body_of(workflow, node)
    waiting = ParameterValue(name, next((item["type"] for item in body.parameters if item["id"] == name), "string"),
                             code=_ROUND)
    filled, _, wrong = put_values(body, [*(item for item in known if item.id != name), waiting])
    for problem in wrong:
        if problem.code != _ROUND:
            found = WorkflowError(problem.code, f"Inside '{node['id']}': {problem.message}", node["id"])
            found.inside = problem.node_id
            problems.append(found)
    return {**node, "config": {**node["config"], "body": {**node["config"]["body"], "nodes": filled.nodes}}}


def _partly(source: Mapping[str, Any], known: Mapping[str, ParameterValue]) -> Mapping[str, Any]:
    """A binding that waits for the value of the round, with the other values already in its expression."""
    if "expression" not in source:
        return source
    return {**source, "expression": bind_names(source["expression"], {
        name: literal(known[name].type, known[name].value) for name in free_names(source["expression"])
        if name in known and known[name].code is None})}


def put_values(workflow: WorkflowDefinition, known: Sequence[ParameterValue]) -> Tuple[
        WorkflowDefinition, Dict[str, Dict[str, Any]], List[WorkflowError]]:
    """``(the workflow with the values in its nodes, the ones each node got, what is wrong with the others)``. What has
    a problem stays bound, and so does what another node gives."""
    by_id = {item.id: item for item in known}
    given: Dict[str, Dict[str, Any]] = {}
    problems: List[WorkflowError] = []
    document = workflow.document
    nodes = document["definition"]["nodes"]
    for index, node in enumerate(nodes):
        if any(inner.get("bindings") for inner in inner_nodes(node)):
            nodes[index] = _inside(workflow, node, known, problems)
            continue
        found: Dict[str, Tuple[Optional[str], Any]] = {}
        for target, source in (node.get("bindings") or {}).items():
            if "node" in source or "measure" in source:  # known when it runs
                continue
            try:
                types = target_types(node, target)
                if types is not None:
                    found[target] = _value_of(node, target, source, types, by_id)
            except WorkflowError as exc:
                problems.append(exc)
                if exc.code == _ROUND:
                    node["bindings"][target] = _partly(source, by_id)
        if found:
            nodes[index] = with_values(node, found)
            given[node["id"]] = {target: value for target, (_, value) in found.items()}
    for parameter in document["definition"].get("parameters", []):
        worth = by_id[parameter["id"]]
        if worth.level is not None and worth.code is None:
            parameter["default"] = worth.value
    return parse_workflow(document), given, problems


def resolve_parameters(workflow: WorkflowDefinition, *, parameters: Optional[Mapping[str, Any]] = None,
                       project_parameters: Optional[Sequence[Mapping[str, Any]]] = None,
                       global_parameters: Optional[Sequence[Mapping[str, Any]]] = None) -> WorkflowDefinition:
    """
    The workflow with the values of its parameters in the nodes that use them and as their defaults: what a run with the
    same arguments computes. The nodes whose values cannot be told stay as they were, and what another node gives stays
    bound to it. ``workflow`` is not changed. The arguments and the errors are those of :func:`parameter_values`.
    """
    return put_values(workflow, parameter_values(workflow, parameters=parameters, project_parameters=project_parameters,
                                                 global_parameters=global_parameters))[0]


def own_values(workflow: WorkflowDefinition) -> Tuple[WorkflowDefinition, List[WorkflowError]]:
    """The workflow with the values it has by itself, and what is wrong with its bindings. That a parameter has no value
    is not: as the data of a source, it can be given when it runs."""
    if not any(item.get("bindings") for node in workflow.nodes for item in (node, *inner_nodes(node))):
        return workflow, []
    resolved, _, problems = put_values(workflow, parameter_values(workflow))
    return resolved, [problem for problem in problems if problem.code != MISSING]


def sampled(node: Dict[str, Any], types: Mapping[str, Optional[str]]) -> Dict[str, Any]:
    """The node with a value of each type in the names that are still bound, to check its expressions."""
    found = takes(node)
    if found is None:
        return node
    values = {target: (kind, SAMPLES[kind]) for target, kind in types.items()
              if kind in SAMPLES and target in found.names and target not in found.params}
    return with_values(node, values) if values else node


def bound_types(node: Mapping[str, Any], declared: Mapping[str, str],
                given: Mapping[Tuple[str, str], str]) -> Dict[str, Any]:
    """The type of each value still bound, where it is known: that of its parameter (``declared``), of the output of
    the node that gives it (``given``) or of the measure."""
    return {target: declared.get(source["parameter"]) if "parameter" in source else
            source.get("type") if "measure" in source else
            given.get((source.get("node", ""), source.get("port", "value")))
            for target, source in (node.get("bindings") or {}).items()}
