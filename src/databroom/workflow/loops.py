"""Loops: a node with a graph of its own, which runs once for each group, value or table.

``for_each`` holds that graph, its *body*, and what each round goes over::

    {"kind": "for_each", "config": {
        "over": {"kind": "groups", "column": "segment", "type": "string"},
        "variable": "segment", "tables": ["rates"], "max_rounds": 100, "on_round_error": "stop",
        "body": {"nodes": […], "edges": […]}}}

- ``over``: ``{"kind": "groups", "column", "type"}``: the rows of each value of a column, in the order they appear (the
  missing ones are a group too); ``{"kind": "values", "type", "values"}``: the whole table with each of some values; or
  ``{"kind": "tables", "names"?}``: each of the tables connected, by their order. The name of a table is that of its
  source, or the id of its node; ``names`` gives others (``{"<node>:<port>": name}``).
- ``variable``: the name that the value of the round has inside: a parameter more for the bindings of the body.
- ``tables``: the names of other tables that are the same in every round, each one an input ``table:<name>``.
- ``max_rounds``: with more, nothing starts. ``on_round_error``: ``stop``, or ``continue`` with the other rounds.

Inside, a ``loop_input`` node gives the data of the round (``{"input": "round"}``) or one of the other tables
(``{"input": "table:rates"}``). What the loop gives is what comes out of its body: each ``output`` (a table made of
those of all the rounds, in the ``shape`` it says), each ``collection`` (:mod:`databroom.workflow.collected`), as the
outputs ``out:<node id>``, and always a ``summary`` with a row per round. There are no loops inside a loop, and no
sources: all the data comes in through the connections of the loop.
"""

from typing import Any, Dict, List, Mapping, Optional, Sequence, Tuple

from databroom.core import registry
from databroom.core.expr import free_names
from databroom.workflow.collected import COLLECTION, collection_problem, collection_type
from databroom.workflow.model import (FOR_EACH, FORMAT_NAME, FORMAT_VERSION, PARAMETER_TYPES, WorkflowDefinition,
                                      WorkflowError, is_of_type, parse_workflow)
from databroom.workflow.show import SHOW

LOOP_INPUT = "loop_input"
GROUPS, VALUES, TABLES = "groups", "values", "tables"
LOOPS_OVER = (GROUPS, VALUES, TABLES)
STOP, CONTINUE = "stop", "continue"
ROUND_ERRORS = (STOP, CONTINUE)
DEFAULT_ROUNDS = 100
MAX_ROUNDS = 10_000
ROUND, TABLE = "round", "table:"      # what a "loop_input" gives
OUT, SUMMARY = "out:", "summary"      # the outputs of a loop
ROWS, COLUMNS = "rows", "columns"     # the shapes of an inner output
SHAPES = (ROWS, COLUMNS)
ALIGNMENTS = ("strict", "union")
# What a body gives: without any of them there is nothing to run it for
GIVING_KINDS = ("output", COLLECTION, SHOW)
# The kinds that are only inside a loop, and those that are never there
INNER_KINDS = (LOOP_INPUT, COLLECTION)
OUTER_KINDS = ("source", FOR_EACH)


class LoopProblem(ValueError):
    """What is wrong with a loop, in its node ``inside`` when it is about one."""

    def __init__(self, message: str, inside: Optional[str] = None):
        super().__init__(message)
        self.inside = inside


def inner_nodes(node: Mapping[str, Any]) -> List[Dict[str, Any]]:
    """The nodes inside a loop; none in any other."""
    return (node["config"].get("body") or {}).get("nodes", []) if node["kind"] == FOR_EACH else []


def is_loop_over_tables(node: Mapping[str, Any]) -> bool:
    over = node["config"].get("over")
    return isinstance(over, Mapping) and over.get("kind") == TABLES


def variable_type(node: Mapping[str, Any]) -> str:
    """The type of the value of each round."""
    over = node["config"].get("over")
    if isinstance(over, Mapping) and over.get("kind") != TABLES and over.get("type") in PARAMETER_TYPES:
        return str(over["type"])
    return "string"


def fixed_tables(node: Mapping[str, Any]) -> List[str]:
    """The names of the tables that are the same in every round, as far as they can be read."""
    names = node["config"].get("tables")
    return [name for name in dict.fromkeys(names) if registry.valid_alias(name)] if isinstance(names, list) and all(
        isinstance(name, str) for name in names) else []


def outputs_inside(node: Mapping[str, Any]) -> List[Dict[str, Any]]:
    """The nodes of the body that give what the loop gives: tables and collections."""
    return [inner for inner in inner_nodes(node) if inner["kind"] in ("output", COLLECTION)]


def given_types(node: Mapping[str, Any]) -> Dict[str, str]:
    """The type of each output of a loop: ``dataset`` but for the collections. One that is not well configured is not
    there."""
    found = {}
    for inner in outputs_inside(node):
        if inner["kind"] == "output":
            found[OUT + inner["id"]] = "dataset"
        elif collection_problem(inner["config"]) is None:
            found[OUT + inner["id"]] = collection_type(inner["config"], variable_type(node))
    return {**found, SUMMARY: "dataset"}


def main_output(node: Mapping[str, Any]) -> str:
    """The output that is seen when none is asked for: its first table, or its summary."""
    return next((OUT + inner["id"] for inner in outputs_inside(node) if inner["kind"] == "output"), SUMMARY)


# ---------------------------------------------------------------------------
# What is wrong with it
# ---------------------------------------------------------------------------

def _check_over(over: Any) -> None:
    if not isinstance(over, Mapping) or over.get("kind") not in LOOPS_OVER:
        raise LoopProblem(f"'over' says what each round goes over: its 'kind' is one of {', '.join(LOOPS_OVER)}")
    if over["kind"] == TABLES:
        names = over.get("names", {})
        if not isinstance(names, Mapping) or not all(isinstance(name, str) and name.strip() for name in names.values()):
            raise LoopProblem("'over.names' gives the name of each table, a text")
        return
    if over.get("type") not in PARAMETER_TYPES:
        raise LoopProblem(f"'over.type' is the type of the value of each round, one of {', '.join(PARAMETER_TYPES)}")
    if over["kind"] == GROUPS:
        if not isinstance(over.get("column"), str) or not over["column"].strip():
            raise LoopProblem("'over.column' is the column whose values make the groups")
        return
    values = over.get("values")
    if not isinstance(values, list) or not values:
        raise LoopProblem("'over.values' is the list of the values, at least one")
    wrong = next((value for value in values if not is_of_type(value, over["type"])), None)
    if wrong is not None or None in values:
        raise LoopProblem(f"'over.values': {wrong!r} is not a {over['type']}, and nothing is converted")
    twice = next((value for value in values if values.count(value) > 1), None)
    if twice is not None:
        raise LoopProblem(f"'over.values': {twice!r} is there twice")


def _check_output(inner: Mapping[str, Any]) -> None:
    config, what = inner["config"], f"the output '{inner['id']}'"
    shape = config.get("shape", ROWS)
    if shape not in SHAPES:
        raise LoopProblem(f"{what}: 'shape' is one of {', '.join(SHAPES)}", inner["id"])
    if config.get("align", ALIGNMENTS[0]) not in ALIGNMENTS:
        raise LoopProblem(f"{what}: 'align' is one of {', '.join(ALIGNMENTS)}", inner["id"])
    column = config.get("round_column")
    if column is not None and (not isinstance(column, str) or not column.strip()):
        raise LoopProblem(f"{what}: 'round_column' is the name of a column", inner["id"])
    if shape == COLUMNS:
        keys = config.get("keys", [])
        if not isinstance(keys, list) or not all(isinstance(key, str) and key for key in keys) or (
                len(set(keys)) < len(keys)):
            raise LoopProblem(f"{what}: 'keys' lists the columns that say which row is which, each one once",
                              inner["id"])
        if not isinstance(config.get("value"), str) or not config["value"].strip() or config["value"] in keys:
            raise LoopProblem(f"{what}: with a column for each round, 'value' is the column that it takes from each "
                              "one, and it is not one of its 'keys'", inner["id"])


def _check_body(node: Mapping[str, Any]) -> None:
    names: Dict[str, str] = {}
    known = [ROUND, *(TABLE + name for name in fixed_tables(node))]
    for inner in inner_nodes(node):
        config = inner["config"]
        if inner["kind"] == LOOP_INPUT and config.get("input", ROUND) not in known:
            raise LoopProblem(f"the input '{inner['id']}' is of {config['input']!r}, and the loop has "
                              f"{', '.join(sorted(known))}", inner["id"])
        if inner["kind"] not in ("output", COLLECTION):
            continue
        name = config.get("name")
        if not isinstance(name, str) or not name.strip():
            raise LoopProblem(f"'{inner['id']}': 'name' must be a non-empty string", inner["id"])
        if name in names:
            raise LoopProblem(f"'{names[name]}' and '{inner['id']}' give two things with the name '{name}'",
                              inner["id"])
        names[name] = inner["id"]
        if inner["kind"] == "output":
            _check_output(inner)
        else:
            problem = collection_problem(config)
            if problem is not None:
                raise LoopProblem(f"the collection '{inner['id']}': {problem}", inner["id"])


def check_loop(node: Mapping[str, Any]) -> None:
    """:class:`LoopProblem` with what is wrong with how a loop is configured. What is wrong with the graph inside is
    another matter (:func:`databroom.workflow.check_graph`)."""
    config = node["config"]
    _check_over(config.get("over"))
    if not registry.valid_alias(config.get("variable")) or free_names(config["variable"]) != {config["variable"]}:
        raise LoopProblem("'variable' is the name that the value of the round has inside (letters, digits and '_')")
    tables = config.get("tables", [])
    if not isinstance(tables, list) or not all(isinstance(name, str) and registry.valid_alias(name) for name in tables):
        raise LoopProblem("'tables' lists the names of other tables that every round gets (letters, digits and '_')")
    if len(set(tables)) < len(tables):
        raise LoopProblem("two of its 'tables' have the same name")
    most = config.get("max_rounds", DEFAULT_ROUNDS)
    if not isinstance(most, int) or isinstance(most, bool) or not 1 <= most <= MAX_ROUNDS:
        raise LoopProblem(f"'max_rounds' is a whole number from 1 to {MAX_ROUNDS}")
    if config.get("on_round_error", STOP) not in ROUND_ERRORS:
        raise LoopProblem(f"'on_round_error' is one of {', '.join(ROUND_ERRORS)}")
    _check_body(node)
    if not any(inner["kind"] in GIVING_KINDS for inner in inner_nodes(node)):
        raise LoopProblem("nothing comes out of it: put inside an output, a collection or a node that shows something")


def place_problem(node: Mapping[str, Any], inside: Optional[str]) -> Optional[WorkflowError]:
    """What is wrong with a node being where it is: in the workflow, or in the body of the loop ``inside``."""
    kind, what = node["kind"], f"Node '{node['id']}'"
    if inside is None:
        if kind not in INNER_KINDS:
            return None
        return WorkflowError("wrong_place", f"{what}: a '{kind}' is only for the inside of a loop", node["id"])
    if kind == FOR_EACH:
        return WorkflowError("nested_loop", f"{what}: a loop cannot have another one inside. Put one after the other, "
                                            "or go over the values of a column that joins both", node["id"])
    if kind == "source":
        return WorkflowError("wrong_place", f"{what}: a loop has no sources inside. Connect the table to the loop, as "
                                            f"one of its 'tables', and take it with a '{LOOP_INPUT}'", node["id"])
    if "snapshot" in node:
        return WorkflowError("wrong_place", f"{what}: a node inside a loop gives something else in each round, so it "
                                            "cannot be frozen; freeze the loop", node["id"])
    return None


# ---------------------------------------------------------------------------
# The body as a workflow
# ---------------------------------------------------------------------------

def loop_of(workflow: WorkflowDefinition, node_id: str) -> Dict[str, Any]:
    """The node of a loop, by its id."""
    node = next((item for item in workflow.nodes if item["id"] == node_id), None)
    if node is None:
        raise WorkflowError("unknown_node", f"There is no node '{node_id}'", node_id)
    if node["kind"] != FOR_EACH:
        raise WorkflowError("invalid_request", f"Node '{node_id}' is not a loop", node_id)
    return node


def body_of(workflow: WorkflowDefinition, node: Mapping[str, Any],
            value: Optional[Tuple[Any]] = None) -> WorkflowDefinition:
    """The body of a loop as a workflow of its own, with the parameters of the one it is in and the value of the round
    as one more, which only has a value when it is given: ``(value,)``."""
    config, document = node["config"], workflow.document
    body, name = config.get("body") or {}, config.get("variable")
    given = {} if value is None else {"nullable": True, "default": value[0]}
    parameters = [item for item in workflow.parameters if item["id"] != name]
    if registry.valid_alias(name):
        parameters.append({"id": name, "type": variable_type(node), **given})
    execution = dict(document.get("execution", {}))
    if node.get("cache"):
        execution["cache_policy"] = node["cache"]
    if config.get("engine") not in (None, "inherit"):
        execution["engine"] = config["engine"]
    drawn = document.get("presentation", {}).get("inside", {}).get(node["id"], {})
    return parse_workflow({
        "format": FORMAT_NAME, "version": FORMAT_VERSION, "id": f"{workflow.id}/{node['id']}", "name": node["id"],
        "definition": {"parameters": parameters, "nodes": body.get("nodes", []), "edges": body.get("edges", [])},
        "execution": execution, "presentation": drawn})


def loop_body(workflow: WorkflowDefinition, node_id: str) -> WorkflowDefinition:
    """
    What is inside a loop, as a workflow of its own: its nodes and connections, the parameters it can use (those of the
    workflow, and the value of the round) and how it is drawn. To look at it: it runs only as part of the loop
    (:func:`run_workflow`, :func:`run_round`).

    Raises:
        WorkflowError: ``unknown_node``, or ``invalid_request`` when the node is not a loop.
    """
    return body_of(workflow, loop_of(workflow, node_id))


def table_names(node: Mapping[str, Any], nodes: Mapping[str, Mapping[str, Any]],
                edges: Sequence[Mapping[str, Any]]) -> List[str]:
    """The name of each table that a loop goes over. ``edges``: the connections that bring them, in their order."""
    given = node["config"]["over"].get("names") or {}
    found = []
    for edge in edges:
        origin, port = edge["from"]["node"], edge["from"]["port"]
        config = nodes.get(origin, {"config": {}})["config"]
        own = config.get("source") if nodes.get(origin, {}).get("kind") == "source" else None
        found.append(given.get(f"{origin}:{port}") or (own if isinstance(own, str) and own.strip() else origin))
    twice = next((name for name in found if found.count(name) > 1), None)
    if twice is not None:
        raise LoopProblem(f"two of the tables it goes over are called '{twice}': give each one its name in "
                          "'over.names'")
    return found
