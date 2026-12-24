"""The JSON documents of a validation: the session, the specification of a run and its result.

A document says its ``format`` and its version. A newer version than this one is refused, never guessed, and the
document given is not changed. Reading one opens no other file: it says which data to compare, it does not read it.
"""

import hashlib
from collections.abc import Mapping as MappingABC
from typing import Any, Dict, Mapping, Sequence

from databroom.validation import contracts as c

SESSION_FORMAT, SESSION_VERSION = "databroom-validation-session", 1
SPEC_FORMAT, SPEC_VERSION = "databroom-validation-spec", 1
RESULT_FORMAT, RESULT_VERSION = "databroom-validation-result", 1


def _body(document: Any, name: str, key: str, newest: int) -> Dict[str, Any]:
    """The document without its format and version, once they are known to be right."""
    if not isinstance(document, MappingABC) or document.get("format") != name:
        raise c.ValidationError("invalid_spec", f"Not this kind of document: missing \"format\": \"{name}\"")
    version = document.get(key)
    if not isinstance(version, int) or isinstance(version, bool) or version < 1:
        raise c.ValidationError("invalid_spec", f"'{key}' must be a positive integer")
    if version > newest:
        raise c.ValidationError("unsupported_version", f"Version {version} of {name} is not supported by this "
                                                       f"databroom version (max {newest}). Upgrade databroom.")
    return {item: value for item, value in document.items() if item not in ("format", key)}


def load_session(document: Mapping[str, Any]) -> c.ValidationSession:
    """The session of a JSON document (a dictionary)."""
    body = _body(document, SESSION_FORMAT, "version", SESSION_VERSION)
    session: c.ValidationSession = c.ValidationSession.from_dict(body)
    return session


def dump_session(session: c.ValidationSession) -> Dict[str, Any]:
    """The JSON document of a session, with every default written."""
    return {"format": SESSION_FORMAT, "version": SESSION_VERSION, **session.to_dict()}


def load_spec(document: Mapping[str, Any]) -> c.ValidationSpec:
    """The specification of a run, from its JSON document."""
    body = _body(document, SPEC_FORMAT, "version", SPEC_VERSION)
    spec: c.ValidationSpec = c.ValidationSpec.from_dict(body)
    return spec


def dump_spec(spec: c.ValidationSpec) -> Dict[str, Any]:
    """The JSON document of a specification. Its :func:`canonical_digest` is the ``spec_digest`` of a result."""
    return {"format": SPEC_FORMAT, "version": SPEC_VERSION, **spec.to_dict()}


def load_result(document: Mapping[str, Any]) -> c.ValidationResult:
    """The result of a JSON document."""
    body = _body(document, RESULT_FORMAT, "schema_version", RESULT_VERSION)
    result: c.ValidationResult = c.ValidationResult.from_dict(body)
    return result


def dump_result(result: c.ValidationResult) -> Dict[str, Any]:
    """The JSON document of a result: its summary, never the rows of its artifacts."""
    return {"format": RESULT_FORMAT, "schema_version": RESULT_VERSION,
            **{key: value for key, value in result.to_dict().items() if key != "schema_version"}}


def canonical_digest(document: Mapping[str, Any]) -> str:
    """SHA-256 of what a document means. The order of its keys does not matter. In a session and a specification,
    neither does whether a default is written; in a session, neither do its name and its ``presentation``. A key this
    version does not know does matter."""
    kind = document.get("format") if isinstance(document, MappingABC) else None
    if kind == SESSION_FORMAT:
        found = load_session(document).meaning()
        document = {"format": kind, "version": SESSION_VERSION,
                    **{key: value for key, value in found.items() if key not in ("name", "presentation")}}
    elif kind == SPEC_FORMAT:
        document = {"format": kind, "version": SPEC_VERSION, **load_spec(document).meaning()}
    return hashlib.sha256(c.canonical_json(document).encode("utf-8", "surrogatepass")).hexdigest()


# ---------------------------------------------------------------------------
# JSON Schema, for other programs. The readers check more: ids that repeat, profiles that do not exist...
# ---------------------------------------------------------------------------

_DRAFT = "https://json-schema.org/draft/2020-12/schema"
_TEXT = {"type": "string", "pattern": "\\S"}
_MAYBE_TEXT = {"anyOf": [_TEXT, {"type": "null"}]}
_OBJECT = {"type": "object"}
_BOOLEAN = {"type": "boolean"}


def _count(least: int = 0) -> Dict[str, Any]:
    return {"type": "integer", "minimum": least}


def _ref(name: str) -> Dict[str, Any]:
    return {"$ref": f"#/$defs/{name}"}


def _array(items: Mapping[str, Any]) -> Dict[str, Any]:
    return {"type": "array", "items": dict(items)}


def _enum(values: Sequence[str]) -> Dict[str, Any]:
    return {"enum": list(values)}


def _object(required: Sequence[str], **properties: Any) -> Dict[str, Any]:
    return {"type": "object", "required": list(required), "properties": properties}


def _pairs() -> Dict[str, Any]:
    return _array({"type": "array", "items": {"type": "string", "minLength": 1}, "minItems": 2, "maxItems": 2})


def _definitions() -> Dict[str, Any]:
    tolerance = _object([], **{name: {"type": ["number", "null"], "minimum": 0} for name in ("atol", "rtol")},
                        **{name: {"type": ["boolean", "null"]} for name in
                           ("allow_compatible_dtype", "null_equivalence", "case_sensitive", "order_required")})
    state = _object(["dataset_id"], dataset_id=_TEXT, step_id=_MAYBE_TEXT, revision=_MAYBE_TEXT,
                    mode=_enum(c.STATE_MODES))
    pinned = {"required": ["mode"], "properties": {"mode": {"const": "pinned"}}}
    state.update({"if": pinned, "then": {"required": ["revision"], "properties": {"revision": _TEXT}},
                  "else": {"properties": {"revision": {"type": "null"}}}})
    return {
        "state": state,
        "scope": _object([], level=_enum(c.SCOPE_LEVELS), layer=_MAYBE_TEXT, column={"type": ["string", "null"]}),
        "tolerance": tolerance,
        "acceptance_rule": _object(["metric_id", "operator", "threshold"], metric_id=_TEXT,
                                   operator=_enum(c.OPERATORS), threshold={"type": ["number", "string", "boolean"]},
                                   scope=_ref("scope"), critical=_BOOLEAN),
        "profile": _object(["id"], id=_TEXT, revision=_count(1), global_rule=_ref("tolerance"),
                           type_overrides={"type": "object", "additionalProperties": _ref("tolerance")},
                           column_overrides={"type": "object", "additionalProperties": _ref("tolerance")},
                           acceptance_rules=_array(_ref("acceptance_rule"))),
        "matching": _object([], strategy=_enum(c.STRATEGIES), keys=_pairs(), null_policy=_enum(c.NULL_POLICIES)),
        "mapping": _object([], pairs=_pairs()),
        "binding": _object(["id", "working", "reference"], id=_TEXT, working=_ref("state"), reference=_ref("state"),
                           profile_id=_TEXT, mapping={"anyOf": [_ref("mapping"), {"type": "null"}]},
                           matching=_ref("matching"), primary=_BOOLEAN),
        "metric": _object(["id", "value"], id=_TEXT, unit=_MAYBE_TEXT, scope=_ref("scope"),
                          denominator={"type": ["number", "null"], "minimum": 0}, exactness=_enum(c.EXACTNESS),
                          value={"anyOf": [{"type": ["number", "string", "boolean", "null"]},
                                           {**_object(["non_finite"], non_finite=_enum(("nan", "inf", "-inf"))),
                                            "additionalProperties": False}]}),
        "diagnostic": _object(["code", "message"], code=_TEXT, message=_TEXT, severity=_enum(c.SEVERITIES),
                              details=_OBJECT),
        "artifact": _object(["id", "kind", "format", "row_count", "detail_state"], id=_TEXT, kind=_TEXT,
                            format=_TEXT, row_count={"type": ["integer", "null"], "minimum": 0},
                            detail_state=_enum(c.DETAIL_STATES), locator=_MAYBE_TEXT),
        "layer": _object(["layer_id", "execution", "coverage"], layer_id=_TEXT, execution=_enum(c.EXECUTION),
                         coverage=_enum(c.COVERAGE), equivalence=_enum(c.EQUIVALENCE), excluded=_BOOLEAN,
                         covered=_array(_TEXT), metrics=_array(_ref("metric")),
                         diagnostics=_array(_ref("diagnostic")), artifacts=_array(_ref("artifact"))),
    }


def _schema(title: str, names: Sequence[str], body: Dict[str, Any]) -> Dict[str, Any]:
    definitions = _definitions()
    return {"$schema": _DRAFT, "title": title, "description": "Unknown keys are allowed and kept.", **body,
            "$defs": {name: definitions[name] for name in names}}


def session_schema() -> Dict[str, Any]:
    """The JSON Schema of a session. :func:`load_session` checks more than it can say."""
    settings = _object([], execution_mode=_enum(c.EXECUTION_MODES), engine=_enum(c.ENGINES))
    return _schema("Databroom validation session", ("state", "scope", "tolerance", "acceptance_rule", "profile",
                                                    "matching", "mapping", "binding"),
                   _object(["format", "version", "id"], format={"const": SESSION_FORMAT},
                           version={"const": SESSION_VERSION}, id=_TEXT, name=_MAYBE_TEXT,
                           bindings=_array(_ref("binding")), profiles=_array(_ref("profile")), settings=settings,
                           presentation=_OBJECT))


def result_schema() -> Dict[str, Any]:
    """The JSON Schema of a result. :func:`load_result` also checks that it claims no more than its layers."""
    return _schema("Databroom validation result", ("scope", "metric", "diagnostic", "artifact", "layer"),
                   _object(["format", "schema_version", "run_id", "binding_id", "revisions", "spec_digest", "execution",
                            "coverage"],
                           format={"const": RESULT_FORMAT}, schema_version={"const": RESULT_VERSION}, run_id=_TEXT,
                           binding_id=_TEXT, revisions=_object(["reference", "working"], reference=_MAYBE_TEXT,
                                                               working=_MAYBE_TEXT),
                           spec_digest=_TEXT, execution=_enum(c.EXECUTION), coverage=_enum(c.COVERAGE),
                           equivalence=_enum(c.EQUIVALENCE), acceptance=_enum(c.ACCEPTANCE),
                           layers=_array(_ref("layer")), provenance=_OBJECT,
                           diagnostics=_array(_ref("diagnostic")), artifacts=_array(_ref("artifact"))))
