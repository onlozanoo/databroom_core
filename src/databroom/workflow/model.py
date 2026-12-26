"""The workflow file (format ``databroom-workflow`` v1) and its validation.

A workflow is a graph of data operations::

    {"format": "databroom-workflow", "version": 1, "id": "wf_…", "name": "…",
     "definition": {"parameters": [{"id", "type", "default"?, "nullable"?, "required"?, "min"?, "max"?, "choices"?,
                                    "locked"?, "description"?}],
                    "nodes": [{"id", "kind", "config", "bindings"?, "on_error"?, "cache"?,
                               "snapshot"?, "component"?}],  # config.body of a "for_each": its own nodes and edges
                    "edges": [{"id", "from": {"node", "port"}, "to": {"node", "port"}, "order"?}]},
     "execution": {"mode", "error_policy", "engine", "cache_policy", "limits"},
     "presentation": {"positions", "groups", "annotations", "viewport", "inside"?: {node id: the same of its body}},
     "export_preferences": {"order_mode", "preferred_order"},
     "metadata": {"description"}}

``definition`` is what runs; ``presentation`` only says how it is drawn. Every section but ``definition`` is optional
and no section is added on the way: a document that is read and written again is the same, unknown keys included. It
holds no data, credentials, permissions or run state. It is not the linear pipeline file
(:mod:`databroom.core.pipeline_io`), which stays as it is.
"""

import datetime
import json
import math
import os
import re
import tempfile
import uuid
from importlib import resources
from pathlib import Path
from typing import Any, Dict, List, Mapping, Optional, Tuple

FORMAT_NAME = "databroom-workflow"
FORMAT_VERSION = 1
PARAMETER_TYPES = ("float", "integer", "string", "bool", "date")
EXECUTION_MODES = ("manual", "hybrid", "reactive")
ERROR_POLICIES = ("fail_fast", "fail_branch")
FALLBACKS = ("input", "connection")
MAX_RETRIES = 10
MAX_WAIT_SECONDS = 300
ENGINES = ("inherit", "auto", "pandas", "polars")
CACHE_POLICIES = ("auto", "memory", "disk", "off")
LIMITS = ("memory_mb", "disk_mb", "parallel")
COMPONENT_MODES = ("pinned", "live")
BINDING_SOURCES = ("value", "parameter", "node", "expression", "measure")
FOR_EACH = "for_each"  # the kind of the nodes that have others inside
MAX_PARALLEL = 16
MAX_DEPTH = 100  # lists and objects of a document, one inside another
_EXECUTION = {"mode": EXECUTION_MODES, "error_policy": ERROR_POLICIES, "engine": ENGINES,
              "cache_policy": CACHE_POLICIES}
_SECTIONS = ("execution", "presentation", "export_preferences", "metadata")
_DATE = re.compile(r"\d{4}-\d{2}-\d{2}")
_SHA256 = re.compile(r"[0-9a-f]{64}")


class WorkflowError(ValueError):
    """A workflow cannot be read, checked or run. ``code`` says why (``invalid_format``, ``unsupported_version``,
    ``duplicate_id``, ``incompatible_type``, ``cycle``, …); ``node_id`` and ``edge_id`` which node and connection,
    when it is about one."""

    published: Dict[str, str] = {}  # the files a ``partial_publish`` did write
    values: Tuple[Any, ...] = ()  # the choices that a ``choices_without_case`` is about
    inside: Optional[str] = None  # the node inside the loop ``node_id`` that it is about
    inside_edge: Optional[str] = None  # and the connection in there

    def __init__(self, code: str, message: str, node_id: Optional[str] = None, edge_id: Optional[str] = None):
        super().__init__(message)
        self.code = code
        self.message = message
        self.node_id = node_id
        self.edge_id = edge_id


class WorkflowDefinition:
    """A valid workflow document. It keeps its own copy and gives copies, so it cannot be changed from outside."""

    __slots__ = ("_document",)

    def __init__(self, document: Mapping[str, Any]):
        self._document = _checked(document)

    @property
    def document(self) -> Dict[str, Any]:
        """The whole document, as :func:`save_workflow` writes it."""
        return _copy(self._document)

    @property
    def id(self) -> str:
        """The workflow's stable id."""
        return self._document["id"]

    @property
    def name(self) -> str:
        """The workflow's name."""
        return self._document["name"]

    @property
    def nodes(self) -> List[Dict[str, Any]]:
        """The nodes of the graph."""
        return _copy(self._document["definition"]["nodes"])

    @property
    def edges(self) -> List[Dict[str, Any]]:
        """The connections between the nodes."""
        return _copy(self._document["definition"]["edges"])

    @property
    def parameters(self) -> List[Dict[str, Any]]:
        """The declared parameters."""
        return _copy(self._document["definition"].get("parameters", []))

    def __eq__(self, other: object) -> bool:
        return isinstance(other, WorkflowDefinition) and self._document == other._document

    def __repr__(self) -> str:
        return f"WorkflowDefinition({self.id!r}, {self.name!r}, nodes={len(self._document['definition']['nodes'])})"


def parse_workflow(document: Mapping[str, Any]) -> WorkflowDefinition:
    """Check a workflow document (a dictionary) and give it as a :class:`WorkflowDefinition`."""
    return WorkflowDefinition(document)


def load_workflow(path) -> WorkflowDefinition:
    """Read a workflow file. A newer format version raises ``unsupported_version``; the file is never changed."""
    content = Path(path).read_bytes()
    if content.startswith(b"PK\x03\x04"):
        raise WorkflowError("invalid_format", f"'{path}' is not a workflow file but a bundle, or another ZIP: take out "
                                              "what it has first (databroom workflow extract)")
    try:
        document = json.loads(content.decode("utf-8-sig"))
    except (UnicodeDecodeError, json.JSONDecodeError, RecursionError) as exc:
        raise WorkflowError("invalid_format", f"Not a workflow file: {exc}") from exc
    return parse_workflow(document)


def save_workflow(workflow: WorkflowDefinition, path) -> None:
    """Write a workflow file. It is written apart and then moved into place, so a failure leaves the previous one."""
    target = Path(path)
    text = json.dumps(workflow.document, indent=2, ensure_ascii=False) + "\n"
    fd, temporary = tempfile.mkstemp(prefix=".workflow.", suffix=".tmp", dir=target.parent)
    try:
        with os.fdopen(fd, "w", encoding="utf-8", newline="\n") as handle:
            handle.write(text)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temporary, target)
    finally:
        if os.path.exists(temporary):
            os.unlink(temporary)


def new_workflow(name: str) -> WorkflowDefinition:
    """An empty workflow with a new id."""
    return parse_workflow({
        "format": FORMAT_NAME, "version": FORMAT_VERSION, "id": f"wf_{uuid.uuid4().hex[:12]}", "name": name,
        "definition": {"parameters": [], "nodes": [], "edges": []},
        "execution": {"mode": "hybrid", "error_policy": "fail_fast", "engine": "inherit", "cache_policy": "auto"},
        "presentation": {"positions": {}, "groups": [], "annotations": [], "viewport": {"x": 0, "y": 0, "zoom": 1}},
        "export_preferences": {"order_mode": "automatic", "preferred_order": []},
        "metadata": {"description": ""},
    })


def workflow_schema() -> Dict[str, Any]:
    """The JSON Schema of the workflow file, for other programs. :func:`parse_workflow` checks more than it can say."""
    text = resources.files("databroom.workflow").joinpath("workflow.schema.json").read_text(encoding="utf-8")
    return json.loads(text)


# ---------------------------------------------------------------------------
# Validation
# ---------------------------------------------------------------------------

def _copy(value: Any) -> Any:
    return json.loads(json.dumps(value))


def _is_deeper(value: Any, most: int) -> bool:
    """Whether there are more than ``most`` lists or objects one inside another."""
    level = [value]
    for _ in range(most + 1):
        level = [inner for item in level if isinstance(item, (dict, list))
                 for inner in (item.values() if isinstance(item, dict) else item)]
        if not level:
            return False
    return True


def _invalid(message: str, node_id: Optional[str] = None) -> WorkflowError:
    return WorkflowError("invalid_format", message, node_id)


def _text(value: Any) -> bool:
    return isinstance(value, str) and bool(value.strip())


def _number(value: Any) -> bool:
    return isinstance(value, (int, float)) and not isinstance(value, bool) and math.isfinite(value)


def _object(value: Any, what: str) -> Dict[str, Any]:
    if not isinstance(value, dict):
        raise _invalid(f"{what} must be an object")
    return value


def _list(value: Any, what: str) -> list:
    if not isinstance(value, list):
        raise _invalid(f"{what} must be a list")
    return value


def _items(values: list, what: str) -> Dict[str, Dict[str, Any]]:
    """The objects of ``values`` by their id, which each one must have and no other repeat."""
    found: Dict[str, Dict[str, Any]] = {}
    for index, item in enumerate(values):
        if not isinstance(item, dict) or not _text(item.get("id")) or "\0" in item["id"]:
            raise _invalid(f"{what} {index + 1} must be an object with an 'id'")
        if item["id"] in found:
            raise WorkflowError("duplicate_id", f"Two {what.lower()}s have the id '{item['id']}'")
        found[item["id"]] = item
    return found


def _checked(document: Any) -> Dict[str, Any]:
    if not isinstance(document, Mapping) or document.get("format") != FORMAT_NAME:
        raise _invalid(f"Not a Databroom workflow: missing \"format\": \"{FORMAT_NAME}\"")
    version = document.get("version")
    if not isinstance(version, int) or isinstance(version, bool) or version < 1:
        raise _invalid("'version' must be a positive integer")
    if version > FORMAT_VERSION:
        raise WorkflowError("unsupported_version", f"Workflow format version {version} is not supported by this "
                                                   f"databroom version (max {FORMAT_VERSION}). Upgrade databroom.")
    try:
        document = json.loads(json.dumps(dict(document), allow_nan=False))
    except (TypeError, ValueError, RecursionError) as exc:
        raise _invalid(f"A workflow holds JSON values only: {exc}") from exc
    if _is_deeper(document, MAX_DEPTH):  # nobody writes one by hand, and what reads it goes one inside another
        raise _invalid(f"A workflow cannot have more than {MAX_DEPTH} lists or objects one inside another")
    if not _text(document.get("id")):
        raise _invalid("'id' must be a non-empty string")
    if not _text(document.get("name")):
        raise _invalid("'name' must be a non-empty string")
    _check_definition(_object(document.get("definition"), "'definition'"))
    for key in _SECTIONS:
        if key in document:
            _object(document[key], f"'{key}'")
    for key, choices in _EXECUTION.items():
        value = document.get("execution", {}).get(key)
        if value is not None and value not in choices:
            raise _invalid(f"'execution.{key}' must be one of {', '.join(choices)}")
    problem = limits_problem(document.get("execution", {}).get("limits", {}), "'execution.limits'")
    if problem is not None:
        raise _invalid(problem)
    _check_presentation(document.get("presentation", {}))
    return document


def _check_definition(definition: Dict[str, Any]) -> None:
    parse_parameters(definition.get("parameters", []))
    _check_parts(definition)


def _check_body(node_id: str, body: Any) -> None:
    """The nodes and connections inside a loop, which are written as those of the workflow."""
    try:
        _check_parts(_object(body, "'body'"))
    except WorkflowError as exc:
        problem = WorkflowError(exc.code, f"Inside '{node_id}': {exc.message}", node_id)
        problem.inside, problem.inside_edge = exc.node_id, exc.edge_id
        raise problem from exc


def _check_parts(definition: Dict[str, Any]) -> None:
    for node_id, node in _items(_list(definition.get("nodes"), "'nodes'"), "Node").items():
        if not _text(node.get("kind")):
            raise _invalid(f"Node '{node_id}' needs a 'kind'", node_id)
        if not isinstance(node.get("config"), dict):
            raise _invalid(f"Node '{node_id}': 'config' must be an object", node_id)
        if node["kind"] == FOR_EACH and "body" in node["config"]:
            _check_body(node_id, node["config"]["body"])
        for target, source in _object(node.get("bindings", {}), f"Node '{node_id}': 'bindings'").items():
            _check_binding(node_id, target, source)
        _check_rule(node_id, node.get("on_error", {}))
        if "cache" in node and node["cache"] not in CACHE_POLICIES:
            raise _invalid(f"Node '{node_id}': 'cache' is one of {', '.join(CACHE_POLICIES)}", node_id)
        if "snapshot" in node:
            _check_snapshot(node_id, node["snapshot"])
        if "component" in node:
            _check_component(node_id, node["component"])
    for edge_id, edge in _items(_list(definition.get("edges"), "'edges'"), "Edge").items():
        for end in ("from", "to"):
            point = edge.get(end)
            if not isinstance(point, dict) or not _text(point.get("node")) or not _text(point.get("port")):
                raise _invalid(f"Edge '{edge_id}': '{end}' needs a 'node' and a 'port'")
        order = edge.get("order", 0)
        if not isinstance(order, int) or isinstance(order, bool) or order < 0:
            raise _invalid(f"Edge '{edge_id}': 'order' must be a whole number, 0 or more")


def _check_binding(node_id: str, target: str, source: Any) -> None:
    """Where one value of a node comes from: ``{"value", "type"?}``, ``{"parameter"}``, ``{"node", "port"?}``,
    ``{"expression"}`` or ``{"measure", "column"?, "type"}``, of the table the node gets."""
    what = f"Node '{node_id}': the value of '{target}'"
    said = [key for key in BINDING_SOURCES if key in source] if isinstance(source, dict) else []
    if len(said) != 1:
        raise _invalid(f"{what} comes from one of {', '.join(BINDING_SOURCES)}", node_id)
    if said[0] != "value":
        if not _text(source[said[0]]) or not _text(source.get("port", "value")):
            raise _invalid(f"{what}: '{said[0]}' must be a non-empty string", node_id)
        if said[0] == "measure" and source.get("type") not in PARAMETER_TYPES:
            raise _invalid(f"{what}: a measure says its 'type', one of {', '.join(PARAMETER_TYPES)}", node_id)
        return
    value, kind = source["value"], source.get("type")
    if value is not None and type_of(value) is None:
        raise _invalid(f"{what} must be a number, a text, true or false", node_id)
    if kind is not None and (kind not in PARAMETER_TYPES or value is not None and not is_of_type(value, kind)):
        raise WorkflowError("incompatible_type", f"{what}: {value!r} is not a {kind}", node_id)


def _check_rule(node_id: str, rule: Any) -> None:
    """``on_error`` of a node: how many times it is tried again and what is used in its place."""
    if not isinstance(rule, dict):
        raise _invalid(f"Node '{node_id}': 'on_error' must be an object", node_id)
    retries, wait = rule.get("retries", 0), rule.get("wait_seconds", 0)
    if not isinstance(retries, int) or isinstance(retries, bool) or not 0 <= retries <= MAX_RETRIES:
        raise _invalid(f"Node '{node_id}': 'on_error.retries' is a whole number from 0 to {MAX_RETRIES}", node_id)
    if not _number(wait) or not 0 <= wait <= MAX_WAIT_SECONDS:
        raise _invalid(f"Node '{node_id}': 'on_error.wait_seconds' is a number from 0 to {MAX_WAIT_SECONDS}", node_id)
    if not isinstance(rule.get("safe_to_repeat", False), bool):
        raise _invalid(f"Node '{node_id}': 'on_error.safe_to_repeat' must be true or false", node_id)
    if "fallback" in rule and rule["fallback"] not in FALLBACKS:
        raise _invalid(f"Node '{node_id}': 'on_error.fallback' is one of {', '.join(FALLBACKS)}", node_id)


def _check_snapshot(node_id: str, snapshot: Any) -> None:
    """``snapshot`` of a node: the file with the table it gives instead of computing it."""
    if not isinstance(snapshot, dict) or not _text(snapshot.get("path")):
        raise _invalid(f"Node '{node_id}': 'snapshot' needs the 'path' of its file", node_id)
    if not isinstance(snapshot.get("sha256"), str) or not _SHA256.fullmatch(snapshot["sha256"]):
        raise _invalid(f"Node '{node_id}': 'snapshot' needs the 'sha256' of its file (64 hexadecimal digits)", node_id)
    if not isinstance(snapshot.get("origin", {}), dict):
        raise _invalid(f"Node '{node_id}': 'snapshot.origin' must be an object", node_id)


def _check_component(node_id: str, component: Any) -> None:
    """``component`` of a node: what it was made from, and the version it is at."""
    if not isinstance(component, dict) or not _text(component.get("id")):
        raise _invalid(f"Node '{node_id}': 'component' needs the 'id' of what it is made from", node_id)
    if component.get("mode") not in COMPONENT_MODES:
        raise _invalid(f"Node '{node_id}': 'component.mode' is one of {', '.join(COMPONENT_MODES)}", node_id)
    version = component.get("digest")
    if (version is not None or component["mode"] == "pinned") and not (
            isinstance(version, str) and _SHA256.fullmatch(version)):
        raise _invalid(f"Node '{node_id}': 'component.digest' is the version it is at (64 hexadecimal digits)", node_id)
    if not isinstance(component.get("name", ""), str):
        raise _invalid(f"Node '{node_id}': 'component.name' must be a text", node_id)


def limits_problem(limits: Any, what: str) -> Optional[str]:
    """What is wrong with the values of ``limits`` (``memory_mb``, ``disk_mb``, ``parallel``), if anything is."""
    if not isinstance(limits, Mapping):
        return f"{what} must be an object"
    for key in ("memory_mb", "disk_mb"):
        if limits.get(key) is not None and (not _number(limits[key]) or limits[key] < 0):
            return f"{what}: '{key}' is a number of megabytes, 0 or more"
    parallel = limits.get("parallel")
    if parallel is not None and (not isinstance(parallel, int) or isinstance(parallel, bool)
                                 or not 1 <= parallel <= MAX_PARALLEL):
        return f"{what}: 'parallel' is a whole number from 1 to {MAX_PARALLEL}"
    return None


def _is_date(value: str) -> bool:
    if not _DATE.fullmatch(value):
        return False
    try:
        datetime.date.fromisoformat(value)
    except ValueError:
        return False
    return True


# A JSON number has no integer / decimal distinction for every writer (JavaScript writes 1000.0 as 1000), so a
# float parameter takes a whole number; nothing else is converted
_OF_TYPE = {
    "float": _number,
    "integer": lambda value: isinstance(value, int) and not isinstance(value, bool),
    "string": lambda value: isinstance(value, str),
    "bool": lambda value: isinstance(value, bool),
    "date": lambda value: isinstance(value, str) and _is_date(value),
}


_WITH_LIMITS = ("float", "integer", "date")  # dates are written so that their order is that of the text


def is_of_type(value: Any, kind: str) -> bool:
    """Whether a JSON value is of a type of parameter."""
    return bool(_OF_TYPE[kind](value))


def type_of(value: Any) -> Optional[str]:
    """The type of parameter a JSON value is of as it is written, or ``None``. A date is a text."""
    return next((kind for kind in ("bool", "integer", "float", "string") if _OF_TYPE[kind](value)), None)


def value_problem(parameter: Mapping[str, Any], value: Any, what: str) -> Optional[WorkflowError]:
    """What stops ``value`` from being the one of a declared parameter, if anything does."""
    name, kind = parameter["id"], parameter["type"]
    if value is None and parameter.get("nullable", False):
        return None
    if value is None or not is_of_type(value, kind):
        return WorkflowError("incompatible_type", f"Parameter '{name}': {what} {value!r} is not a {kind}"
                             + (" (YYYY-MM-DD)" if kind == "date" else ""))
    limits = [f"{word} {parameter[key]}" for key, word, wrong in (
        ("min", "at least", lambda limit: value < limit), ("max", "at most", lambda limit: value > limit))
        if parameter.get(key) is not None and wrong(parameter[key])]
    if parameter.get("choices") is not None and value not in parameter["choices"]:
        limits.append(f"one of {', '.join(map(str, parameter['choices']))}")
    if not limits:
        return None
    return WorkflowError("invalid_value", f"Parameter '{name}': {what} {value!r} must be {limits[0]}")


def _check_parameter(parameter: Dict[str, Any]) -> None:
    name, kind = parameter["id"], parameter.get("type")
    if kind not in PARAMETER_TYPES:
        raise WorkflowError("incompatible_type",
                            f"Parameter '{name}': 'type' must be one of {', '.join(PARAMETER_TYPES)}")
    for key in ("nullable", "required", "locked"):
        if not isinstance(parameter.get(key, False), bool):
            raise _invalid(f"Parameter '{name}': '{key}' must be true or false")
    if not isinstance(parameter.get("description", ""), str):
        raise _invalid(f"Parameter '{name}': 'description' must be a text")
    choices = parameter.get("choices")
    if choices is not None and (kind == "bool" or not isinstance(choices, list) or not choices):
        raise _invalid(f"Parameter '{name}': 'choices' must be a list of values" if kind != "bool" else
                       f"Parameter '{name}': true and false need no 'choices'")
    limits = [parameter[key] for key in ("min", "max") if parameter.get(key) is not None]
    if limits and kind not in _WITH_LIMITS:
        raise _invalid(f"Parameter '{name}': 'min' and 'max' are for {', '.join(_WITH_LIMITS)}")
    for value in (choices or []) + limits:
        if not is_of_type(value, kind):
            raise WorkflowError("incompatible_type", f"Parameter '{name}': {value!r} is not a {kind}")
    if len(limits) == 2 and limits[0] > limits[1]:
        raise WorkflowError("invalid_value", f"Parameter '{name}': 'min' is above 'max'")
    problem = value_problem(parameter, parameter["default"], "the default") if "default" in parameter else None
    if problem is not None:
        raise problem


def parse_parameters(parameters: Any) -> List[Dict[str, Any]]:
    """Check a list of declared parameters (those of a workflow, or the ones a project or a computer gives to all of
    them) and give a copy of it."""
    try:
        found = json.loads(json.dumps(_list(parameters, "'parameters'"), allow_nan=False))
    except (TypeError, ValueError, RecursionError) as exc:
        if isinstance(exc, WorkflowError):
            raise
        raise _invalid(f"Parameters hold JSON values only: {exc}") from exc
    for parameter in _items(found, "Parameter").values():
        _check_parameter(parameter)
    return found


def _check_drawn(item: Dict[str, Any], what: str, texts: tuple) -> None:
    """What a group or an annotation may say about itself; anything else it holds is kept as it is."""
    for key in texts:
        if key in item and not isinstance(item[key], str):
            raise _invalid(f"{what}: '{key}' must be a text")
    for key, fields, smallest in (("position", ("x", "y"), None), ("size", ("width", "height"), 0)):
        if key not in item:
            continue
        value = item[key]
        if not isinstance(value, dict) or not all(_number(value.get(field)) for field in fields):
            raise _invalid(f"{what}: '{key}' needs the numbers {' and '.join(repr(field) for field in fields)}")
        if smallest is not None and any(value[field] <= smallest for field in fields):
            raise _invalid(f"{what}: '{key}' must be above {smallest}")


def _check_presentation(presentation: Dict[str, Any]) -> None:
    positions = _object(presentation.get("positions", {}), "'positions'")
    for node_id, position in positions.items():
        if not isinstance(position, dict) or not all(_number(position.get(axis)) for axis in ("x", "y")):
            raise _invalid(f"The position of '{node_id}' needs the numbers 'x' and 'y'", node_id)
    for group_id, group in _items(_list(presentation.get("groups", []), "'groups'"), "Group").items():
        _check_drawn(group, f"Group '{group_id}'", ("label", "color"))
        if not isinstance(group.get("collapsed", False), bool):
            raise _invalid(f"Group '{group_id}': 'collapsed' must be true or false")
        for key in ("nodes", "annotations"):
            members = _list(group.get(key, []), f"Group '{group_id}': '{key}'")
            if not all(_text(member) for member in members):
                raise _invalid(f"Group '{group_id}': '{key}' must list ids")
    annotations = _list(presentation.get("annotations", []), "'annotations'")
    for note_id, note in _items(annotations, "Annotation").items():
        if not _text(note.get("type")):
            raise _invalid(f"Annotation '{note_id}' needs a 'type'")
        _check_drawn(note, f"Annotation '{note_id}'", ("text", "color", "node"))
    if "viewport" in presentation:
        viewport = _object(presentation["viewport"], "'viewport'")
        if not all(_number(viewport.get(key)) for key in ("x", "y", "zoom")) or viewport["zoom"] <= 0:
            raise _invalid("'viewport' needs the numbers 'x', 'y' and a 'zoom' above 0")
    for node_id, inside in _object(presentation.get("inside", {}), "'inside'").items():
        _check_presentation(_object(inside, f"What is drawn inside '{node_id}'"))
