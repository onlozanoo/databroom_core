"""What a validation is made of: sessions, profiles, bindings, specifications and results.

Every class checks what it is given when it is made, from Python or from JSON alike, and cannot be changed
afterwards. The ones that are kept in files have ``to_dict()`` and ``from_dict()``; keys they do not know are kept in
``extra`` and written back. Nothing here reads data or files, or compares anything.

Four things are never mixed in a result: whether the run ended (``execution``), how much it looked at (``coverage``),
whether the data is the same (``equivalence``) and whether it is good enough (``acceptance``). Whether a result is
still about the current data (:data:`FRESHNESS`) is not written in it: it is found out when it is shown.
"""

import json
import math
from collections.abc import Mapping as MappingABC
from dataclasses import MISSING, dataclass, field, fields, replace
from typing import (Any, Callable, ClassVar, Dict, FrozenSet, Iterator, List, Literal, Mapping, Optional, Protocol,
                    Sequence, Tuple, runtime_checkable)

STATE_MODES = ("current", "pinned")
LAYERS = ("structure", "types", "profile", "matching", "content")
#: They describe both datasets and do not say whether they are the same.
DESCRIPTIVE_LAYERS = ("profile",)
STRATEGIES = ("none", "positional", "key", "multiset", "group", "occurrence")
KEYED_STRATEGIES = ("key", "group", "occurrence")
NULL_POLICIES = ("reject",)
OPERATORS = ("<", "<=", ">", ">=", "==", "!=")
SCOPE_LEVELS = ("global", "layer", "column")
RUN_MODES = ("quick", "full")
EXECUTION_MODES = ("manual", "hybrid")
ENGINES = ("inherit", "auto", "pandas", "polars")
TAKE = ("first", "last", "random")
EXECUTION = ("pending", "running", "completed", "cancelled", "error")
COVERAGE = ("full", "sampled", "partial", "not_evaluated")
EQUIVALENCE = ("exact", "accepted", "rejected", "undetermined")
ACCEPTANCE = ("passed", "rejected", "undetermined")
FRESHNESS = ("fresh", "stale", "unavailable")
EXACTNESS = ("exact", "approximate", "not_evaluated")
SEVERITIES = ("info", "warning", "error")
DETAIL_STATES = ("materialized", "temporary", "persisted", "omitted", "evicted")
MAX_PAGE_ROWS = 1000
MAX_DEPTH = 100  # objects and lists inside one another
#: The profile every session has without defining it: no difference is tolerated.
STRICT_PROFILE_ID = "strict"

ERROR_CODES = ("invalid_spec", "unsupported_version", "invalid_mapping", "invalid_key", "missing_state",
               "resource_exhausted", "cancelled", "unsupported_capability", "untranslatable")

#: Rows of some columns as the engine of their handle gives them.
Batch = Any


class ValidationError(ValueError):
    """A validation cannot be read, prepared or run. ``code`` says why (one of :data:`ERROR_CODES`) and ``path``
    where in the document, when it is about one (``bindings[0].reference``)."""

    def __init__(self, code: str, message: str, path: str = ""):
        if code not in ERROR_CODES:
            raise ValueError(f"Unknown validation error code '{code}'")
        super().__init__(code, message, path)
        self.code = code
        self.message = message
        self.path = path

    def __str__(self) -> str:
        return f"{self.path}: {self.message}" if self.path else self.message


class DiskFull(ValidationError):
    """There is no room to write (``resource_exhausted``). Working with smaller parts does not help."""

    def __init__(self, message: str):
        super().__init__("resource_exhausted", message)


def out_of_memory(error: ValidationError) -> bool:
    """Whether the work could still be done with less data at a time."""
    return error.code == "resource_exhausted" and not isinstance(error, DiskFull)


# ---------------------------------------------------------------------------
# JSON values
# ---------------------------------------------------------------------------

class JsonObject(MappingABC):
    """An object (texts to values) that cannot be changed."""

    __slots__ = ("_items",)

    def __init__(self, items: Mapping[str, Any]):
        self._items = dict(items)

    def __getitem__(self, key: str) -> Any:
        return self._items[key]

    def __iter__(self) -> Iterator[str]:
        return iter(self._items)

    def __len__(self) -> int:
        return len(self._items)

    def __hash__(self) -> int:
        return hash(frozenset(self._items.items()))

    def __repr__(self) -> str:
        return repr(self._items)


_NON_FINITE = {"nan": math.nan, "inf": math.inf, "-inf": -math.inf}


def _freeze(value: Any, what: str, non_finite: bool = False, depth: int = 0) -> Any:
    """``value`` as JSON data that cannot be changed. Anything JSON cannot say is refused, never turned into text."""
    if value is None or isinstance(value, (bool, int, str)):
        return value
    if isinstance(value, float):
        if math.isfinite(value):
            return float(value)
        if non_finite:
            return math.nan if math.isnan(value) else float(value)  # the one NaN that is found equal to itself
        raise _wrong(f"{what} holds {value}, which is not a JSON number")
    if depth >= MAX_DEPTH:
        raise _wrong(f"{what} has more than {MAX_DEPTH} levels")
    if isinstance(value, MappingABC):
        for key in value:
            if not isinstance(key, str):
                raise _wrong(f"{what}: the keys of an object must be texts, not {key!r}")
        if non_finite and set(value) == {"non_finite"}:
            raise _wrong(f"{what} holds an object with only the key 'non_finite', which is how a number that is not "
                         "finite is written")
        return JsonObject({key: _freeze(item, what, non_finite, depth + 1) for key, item in value.items()})
    if isinstance(value, (list, tuple)):
        return tuple(_freeze(item, what, non_finite, depth + 1) for item in value)
    raise _wrong(f"{what} holds a {type(value).__name__}, which is not JSON data")


def _decode(value: Any, depth: int = 0) -> Any:
    """What was written, with its numbers that are not finite. Only for documents: in Python they are numbers."""
    if depth > MAX_DEPTH:
        return value  # refused later, with its message
    if isinstance(value, MappingABC):
        if set(value) == {"non_finite"} and isinstance(value["non_finite"], str):
            return _NON_FINITE.get(value["non_finite"], value)
        return {key: _decode(item, depth + 1) for key, item in value.items()}
    return [_decode(item, depth + 1) for item in value] if isinstance(value, (list, tuple)) else value


def _decode_rows(value: Any) -> Any:
    if not isinstance(value, (list, tuple)):
        return value
    return [{name: _decode(cell) for name, cell in row.items()} if isinstance(row, MappingABC) else row
            for row in value]


def _plain(value: Any) -> Any:
    """The JSON document of a value: contracts, frozen data and numbers that are not finite."""
    if isinstance(value, _Contract):
        return value.to_dict()
    if isinstance(value, MappingABC):
        return {key: _plain(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [_plain(item) for item in value]
    if isinstance(value, float) and not math.isfinite(value):
        return {"non_finite": "nan" if math.isnan(value) else "inf" if value > 0 else "-inf"}
    return value


def _meaning(value: Any) -> Any:
    if isinstance(value, _Contract):
        return value.meaning()
    if isinstance(value, MappingABC):
        return {key: _meaning(item) for key, item in value.items()}
    return [_meaning(item) for item in value] if isinstance(value, tuple) else _plain(value)


def canonical_json(value: Any) -> str:
    """The one text of a JSON value, whatever the order of its keys. ``1.0`` is written as ``1``, since JSON has a
    single kind of number and JavaScript does not tell them apart."""
    def whole(item: Any) -> Any:
        if isinstance(item, float) and item.is_integer():
            return int(item)
        if isinstance(item, MappingABC):
            return {key: whole(inner) for key, inner in item.items()}
        return [whole(inner) for inner in item] if isinstance(item, tuple) else item

    return json.dumps(whole(_freeze(value, "The document")), sort_keys=True, separators=(",", ":"),
                      ensure_ascii=False, allow_nan=False)


# ---------------------------------------------------------------------------
# Checks
# ---------------------------------------------------------------------------

def _wrong(message: str, code: str = "invalid_spec", path: str = "") -> ValidationError:
    return ValidationError(code, message, path)


def _text(value: Any, what: str) -> None:
    if not isinstance(value, str) or not value.strip():
        raise _wrong(f"'{what}' must be a non-empty text", path=what)


def _maybe_text(value: Any, what: str) -> None:
    if value is not None:
        _text(value, what)


def _choice(value: Any, choices: Sequence[str], what: str) -> None:
    if not isinstance(value, str) or value not in choices:
        raise _wrong(f"'{what}' must be one of {', '.join(choices)}", path=what)


def _flag(value: Any, what: str) -> None:
    if not isinstance(value, bool):
        raise _wrong(f"'{what}' must be true or false", path=what)


def _whole(value: Any, what: str, least: int = 0) -> None:
    if not isinstance(value, int) or isinstance(value, bool) or value < least:
        raise _wrong(f"'{what}' must be a whole number, {least} or more", path=what)


def _number(value: Any) -> bool:
    if not isinstance(value, (int, float)) or isinstance(value, bool):
        return False
    try:
        return math.isfinite(value)
    except OverflowError:  # a whole number that no float can hold
        return False


def _is(value: Any, kind: type, what: str) -> None:
    if not isinstance(value, kind):
        raise _wrong(f"'{what}' must be a {kind.__name__}", path=what)


def _many(value: Any, what: str, code: str = "invalid_spec") -> Tuple[Any, ...]:
    if not isinstance(value, (list, tuple)):
        raise _wrong(f"'{what}' must be a list", code, what)
    return tuple(value)


def _all(values: Any, kind: type, what: str) -> Tuple[Any, ...]:
    found = _many(values, what)
    for value in found:
        _is(value, kind, what)
    return found


def _unique(values: Sequence[Any], what: str) -> None:
    seen = set()
    for value in values:
        if value in seen:
            raise _wrong(f"{what} '{value}' is repeated")
        seen.add(value)


def _pairs(value: Any, what: str, code: str) -> Tuple[Tuple[str, str], ...]:
    """``(reference column, working column)`` pairs, each column in one pair only."""
    found: List[Tuple[str, str]] = []
    for pair in _many(value, what, code):
        if not isinstance(pair, (list, tuple)) or len(pair) != 2 \
                or not all(isinstance(column, str) and column for column in pair):
            raise _wrong(f"'{what}' must list pairs [reference column, working column]", code, what)
        found.append((pair[0], pair[1]))
    for side, name in enumerate(("reference", "working")):
        seen = set()
        for pair in found:
            if pair[side] in seen:
                raise _wrong(f"'{what}': the {name} column '{pair[side]}' is in more than one pair", code, what)
            seen.add(pair[side])
    return tuple(found)


def _json_object(value: Any, what: str) -> JsonObject:
    if not isinstance(value, MappingABC):
        raise _wrong(f"'{what}' must be an object", path=what)
    try:
        frozen: JsonObject = _freeze(value, f"'{what}'")
    except ValidationError as exc:
        raise _at(what, exc) from exc
    return frozen


# ---------------------------------------------------------------------------
# Reading and writing
# ---------------------------------------------------------------------------

def _set(instance: Any, name: str, value: Any) -> None:
    object.__setattr__(instance, name, value)  # the classes are frozen; only their own __post_init__ does this


def _at(path: str, error: ValidationError) -> ValidationError:
    joined = path if not error.path else path + ("" if error.path.startswith("[") else ".") + error.path
    return ValidationError(error.code, error.message, joined)


def _one(kind: Any) -> Callable[[Any], Any]:
    return lambda value: kind.from_dict(value)


def _optional(kind: Any) -> Callable[[Any], Any]:
    return lambda value: None if value is None else kind.from_dict(value)


def _list_of(kind: Any) -> Callable[[Any], Any]:
    def read(value: Any) -> Any:
        if not isinstance(value, (list, tuple)):
            raise _wrong("must be a list")
        found = []
        for index, item in enumerate(value):
            try:
                found.append(kind.from_dict(item))
            except ValidationError as exc:
                raise _at(f"[{index}]", exc) from exc
        return tuple(found)
    return read


def _dict_of(kind: Any) -> Callable[[Any], Any]:
    def read(value: Any) -> Any:
        if not isinstance(value, MappingABC):
            raise _wrong("must be an object")
        found = {}
        for key, item in value.items():
            try:
                found[key] = kind.from_dict(item)
            except ValidationError as exc:
                raise _at(f"[{json.dumps(key)}]" if isinstance(key, str) else "", exc) from exc
        return found
    return read


def _read(reader: Callable[[Any], Any], **options: Any) -> Any:
    """A field that holds other contracts: ``reader`` makes them from JSON."""
    return field(metadata={"read": reader}, **options)


@dataclass(frozen=True)
class _Contract:
    """Something kept in a file. ``extra`` holds the keys this version does not know."""

    HEADER: ClassVar[Tuple[str, ...]] = ()  # keys of its document that are not fields

    extra: Mapping[str, Any] = field(default_factory=dict, kw_only=True)

    def __post_init__(self) -> None:
        _is(self.extra, MappingABC, "extra")
        extra = {}
        for name, value in self.extra.items():
            if not isinstance(name, str):
                raise _wrong(f"The keys of an object must be texts, not {name!r}")
            if name in self.HEADER or (name != "extra" and any(name == item.name for item in fields(self))):
                raise _wrong(f"'{name}' is not an extra key of {type(self).__name__}", path=name)
            try:
                extra[name] = _freeze(value, f"'{name}'")
            except ValidationError as exc:
                raise _at(name, exc) from exc
        _set(self, "extra", JsonObject(extra))
        self._check()

    def _check(self) -> None:
        """Refuse what is not valid and leave the values in their final form."""

    def to_dict(self) -> Dict[str, Any]:
        """The JSON document, with every key."""
        found = {item.name: _plain(getattr(self, item.name)) for item in fields(self) if item.name != "extra"}
        found.update(_plain(self.extra))
        return found

    def meaning(self) -> Dict[str, Any]:
        """The JSON document without the fields that have their default: what a digest is made of. A key that a later
        version adds does not change it until it is used, so a default can never change within a version."""
        found: Dict[str, Any] = {}
        for item in fields(self):
            value = getattr(self, item.name)
            default = item.default if item.default_factory is MISSING else item.default_factory()
            if item.name != "extra" and (default is MISSING or value != default):
                found[item.name] = _meaning(value)
        found.update(_plain(self.extra))
        return found

    @classmethod
    def from_dict(cls, document: Mapping[str, Any]) -> Any:
        """The object of a JSON document. Missing keys take their default; unknown ones go to ``extra``."""
        if not isinstance(document, MappingABC):
            raise _wrong(f"{cls.__name__} must be an object")
        given: Dict[str, Any] = {}
        known = set()
        for item in fields(cls):
            if item.name == "extra":
                continue
            known.add(item.name)
            if item.name not in document:
                if item.default is MISSING and item.default_factory is MISSING:
                    raise _wrong(f"{cls.__name__} needs '{item.name}'", path=item.name)
                continue
            value = document[item.name]
            reader = item.metadata.get("read")
            if reader is not None:
                try:
                    value = reader(value)
                except ValidationError as exc:
                    raise _at(item.name, exc) from exc
            given[item.name] = value
        return cls(**given, extra={key: value for key, value in document.items() if key not in known})


# ---------------------------------------------------------------------------
# States and columns
# ---------------------------------------------------------------------------

@dataclass(frozen=True)
class StateRef(_Contract):
    """A state of a dataset: after ``step_id`` (a stable id, never a position) or, without it, after its whole
    history. ``current`` follows the dataset as it changes; ``pinned`` is one ``revision`` and never another."""

    dataset_id: str
    step_id: Optional[str] = None
    revision: Optional[str] = None
    mode: Literal["current", "pinned"] = "current"

    def _check(self) -> None:
        _text(self.dataset_id, "dataset_id")
        _maybe_text(self.step_id, "step_id")
        _maybe_text(self.revision, "revision")
        _choice(self.mode, STATE_MODES, "mode")
        if self.mode == "pinned" and self.revision is None:
            raise _wrong("A pinned state needs its exact 'revision'", path="revision")
        if self.mode == "current" and self.revision is not None:
            raise _wrong("A current state has no 'revision': pin it, or leave the revision out",
                         path="revision")


@dataclass(frozen=True)
class ColumnSpec(_Contract):
    """A column of a dataset. ``id`` tells it apart: it is its ``name``, unless another column has the same one.
    Mappings, keys, scopes and overrides refer to columns by their ``id``. ``physical_dtype`` is the engine's own name
    and ``logical_dtype`` the type both engines share."""

    id: str
    name: str
    physical_dtype: str
    logical_dtype: str
    nullable: Optional[bool] = None
    metadata: Mapping[str, Any] = field(default_factory=dict)

    def _check(self) -> None:
        _text(self.id, "id")
        if not isinstance(self.name, str):  # a column can have an empty name
            raise _wrong("'name' must be a text")
        _text(self.physical_dtype, "physical_dtype")
        _text(self.logical_dtype, "logical_dtype")
        if self.nullable is not None:
            _flag(self.nullable, "nullable")
        _set(self, "metadata", _json_object(self.metadata, "metadata"))


@dataclass(frozen=True)
class ColumnMap(_Contract):
    """Which working column each reference column is compared with, one to one: ``(reference, working)`` pairs. It
    renames nothing: a different name stays a difference of the structure."""

    pairs: Tuple[Tuple[str, str], ...] = ()

    def _check(self) -> None:
        _set(self, "pairs", _pairs(self.pairs, "pairs", "invalid_mapping"))


@dataclass(frozen=True)
class MatchingConfig(_Contract):
    """How the rows of both datasets are put together. ``keys`` are ``(reference, working)`` columns, for the
    strategies that use them. ``occurrence`` pairs the first row of a key with the first one, and so on: it depends on
    the order of the rows. With ``null_policy`` ``reject`` a key with a missing value matches nothing."""

    strategy: str = "none"
    keys: Tuple[Tuple[str, str], ...] = ()
    null_policy: str = "reject"

    def _check(self) -> None:
        _choice(self.strategy, STRATEGIES, "strategy")
        _choice(self.null_policy, NULL_POLICIES, "null_policy")
        _set(self, "keys", _pairs(self.keys, "keys", "invalid_key"))
        if self.strategy in KEYED_STRATEGIES and not self.keys:
            raise _wrong(f"Matching by '{self.strategy}' needs 'keys'", "invalid_key")
        if self.strategy not in KEYED_STRATEGIES and self.keys:
            raise _wrong(f"Matching by '{self.strategy}' takes no 'keys'", "invalid_key")


# ---------------------------------------------------------------------------
# Tolerances, acceptance and profiles
# ---------------------------------------------------------------------------

_TOLERANCES = ("atol", "rtol")
_TOLERANCE_FLAGS = ("allow_compatible_dtype", "null_equivalence", "case_sensitive", "order_required")


def _check_tolerance(rule: Any, optional: bool) -> None:
    for name in _TOLERANCES:
        value = getattr(rule, name)
        if value is None and optional:
            continue
        if not _number(value) or value < 0:
            raise _wrong(f"'{name}' must be a number, 0 or more", path=name)
        _set(rule, name, float(value))
    for name in _TOLERANCE_FLAGS:
        value = getattr(rule, name)
        if not (value is None and optional):
            _flag(value, name)


@dataclass(frozen=True)
class ToleranceOverride(_Contract):
    """The fields of a :class:`ToleranceRule` that a more specific level changes. ``None``: what the level above
    says; it is not written in the document."""

    atol: Optional[float] = None
    rtol: Optional[float] = None
    allow_compatible_dtype: Optional[bool] = None
    null_equivalence: Optional[bool] = None
    case_sensitive: Optional[bool] = None
    order_required: Optional[bool] = None

    def _check(self) -> None:
        _check_tolerance(self, optional=True)

    def to_dict(self) -> Dict[str, Any]:
        """The JSON document, only with what it changes."""
        known = _TOLERANCES + _TOLERANCE_FLAGS
        return {key: value for key, value in super().to_dict().items() if key not in known or value is not None}


@dataclass(frozen=True)
class ToleranceRule(_Contract):
    """What counts as the same value. A number is accepted when ``abs(working - reference) <= atol + rtol *
    abs(reference)``. The default tolerates nothing."""

    atol: float = 0.0
    rtol: float = 0.0
    allow_compatible_dtype: bool = False
    null_equivalence: bool = False
    case_sensitive: bool = True
    order_required: bool = True

    def _check(self) -> None:
        _check_tolerance(self, optional=False)

    def override(self, changes: ToleranceOverride) -> "ToleranceRule":
        """This rule with the fields that ``changes`` gives."""
        _is(changes, ToleranceOverride, "changes")
        given = {name: getattr(changes, name) for name in _TOLERANCES + _TOLERANCE_FLAGS}
        return replace(self, **{name: value for name, value in given.items() if value is not None})


@dataclass(frozen=True)
class Scope(_Contract):
    """What a metric or a rule is about: the whole comparison, a layer, or a column (of a layer, if it says one). A
    metric of only one of the datasets says which one in its id (``profile.nulls.working``)."""

    level: str = "global"
    layer: Optional[str] = None
    column: Optional[str] = None

    def _check(self) -> None:
        _choice(self.level, SCOPE_LEVELS, "level")
        _maybe_text(self.layer, "layer")
        if self.column is not None and not isinstance(self.column, str):
            raise _wrong("'column' must be a text")
        if (self.level == "column") != (self.column is not None):
            raise _wrong("'column' goes with the level 'column', and only with it")
        if self.level == "layer" and self.layer is None:
            raise _wrong("The level 'layer' needs its 'layer'")
        if self.level == "global" and self.layer is not None:
            raise _wrong("The level 'global' has no 'layer'")


@dataclass(frozen=True)
class AcceptanceRule(_Contract):
    """A condition on a metric, such as ``content.rejected <= 0``. It is about whether the result is good enough,
    not about whether the data is the same."""

    metric_id: str
    operator: str
    threshold: Any
    scope: Scope = _read(_one(Scope), default_factory=Scope)
    critical: bool = False

    def _check(self) -> None:
        _text(self.metric_id, "metric_id")
        _choice(self.operator, OPERATORS, "operator")
        _is(self.scope, Scope, "scope")
        _flag(self.critical, "critical")
        equality = self.operator in ("==", "!=") and isinstance(self.threshold, (bool, str))
        if not equality and not _number(self.threshold):
            raise _wrong(f"'threshold' must be a number for '{self.operator}' (a text or true / false only for == "
                         "and !=)", path="threshold")


@dataclass(frozen=True)
class ValidationProfile(_Contract):
    """Tolerances and acceptance rules under a name. The most specific tolerance wins, field by field: project,
    ``global_rule``, ``type_overrides`` (by logical type), ``column_overrides`` (by reference column)."""

    id: str
    revision: int = 1
    global_rule: ToleranceOverride = _read(_one(ToleranceOverride), default_factory=ToleranceOverride)
    type_overrides: Mapping[str, ToleranceOverride] = _read(_dict_of(ToleranceOverride), default_factory=dict)
    column_overrides: Mapping[str, ToleranceOverride] = _read(_dict_of(ToleranceOverride), default_factory=dict)
    acceptance_rules: Tuple[AcceptanceRule, ...] = _read(_list_of(AcceptanceRule), default=())

    def _check(self) -> None:
        _text(self.id, "id")
        _whole(self.revision, "revision", 1)
        _is(self.global_rule, ToleranceOverride, "global_rule")
        for name in ("type_overrides", "column_overrides"):
            overrides = getattr(self, name)
            _is(overrides, MappingABC, name)
            for key, value in overrides.items():
                if not isinstance(key, str):
                    raise _wrong(f"The keys of '{name}' must be texts")
                _is(value, ToleranceOverride, name)
            _set(self, name, JsonObject(overrides))
        _set(self, "acceptance_rules", _all(self.acceptance_rules, AcceptanceRule, "acceptance_rules"))


# ---------------------------------------------------------------------------
# Sessions and specifications
# ---------------------------------------------------------------------------

@dataclass(frozen=True)
class ValidationBinding(_Contract):
    """A working state compared with a reference. Several bindings can share either of them. Without ``mapping``,
    columns are compared by their exact name."""

    id: str
    working: StateRef = _read(_one(StateRef))
    reference: StateRef = _read(_one(StateRef))
    profile_id: str = STRICT_PROFILE_ID
    mapping: Optional[ColumnMap] = _read(_optional(ColumnMap), default=None)
    matching: MatchingConfig = _read(_one(MatchingConfig), default_factory=MatchingConfig)
    primary: bool = False

    def _check(self) -> None:
        _text(self.id, "id")
        _is(self.working, StateRef, "working")
        _is(self.reference, StateRef, "reference")
        _text(self.profile_id, "profile_id")
        if self.mapping is not None:
            _is(self.mapping, ColumnMap, "mapping")
        _is(self.matching, MatchingConfig, "matching")
        _flag(self.primary, "primary")
        pairs = () if self.mapping is None else self.mapping.pairs
        for key in self.matching.keys:
            other = next((pair for pair in pairs if pair != key and (pair[0] == key[0] or pair[1] == key[1])), None)
            if other is not None:
                raise _wrong(f"The key {key[0]} = {key[1]} contradicts the mapping {other[0]} = {other[1]}",
                             "invalid_key")


@dataclass(frozen=True)
class SessionSettings(_Contract):
    """How a session runs. ``hybrid``: the quick checks after each change and the full ones when asked;
    ``manual``: everything when asked."""

    execution_mode: str = "hybrid"
    engine: str = "inherit"

    def _check(self) -> None:
        _choice(self.execution_mode, EXECUTION_MODES, "execution_mode")
        _choice(self.engine, ENGINES, "engine")


@dataclass(frozen=True)
class ValidationSession(_Contract):
    """The bindings and profiles of a replication. ``presentation`` is what an interface remembers (the tab, the
    selection): it changes no result."""

    id: str
    name: Optional[str] = None
    bindings: Tuple[ValidationBinding, ...] = _read(_list_of(ValidationBinding), default=())
    profiles: Tuple[ValidationProfile, ...] = _read(_list_of(ValidationProfile), default=())
    settings: SessionSettings = _read(_one(SessionSettings), default_factory=SessionSettings)
    presentation: Mapping[str, Any] = field(default_factory=dict)
    HEADER: ClassVar[Tuple[str, ...]] = ("format", "version")

    def _check(self) -> None:
        _text(self.id, "id")
        _maybe_text(self.name, "name")
        _set(self, "bindings", _all(self.bindings, ValidationBinding, "bindings"))
        _set(self, "profiles", _all(self.profiles, ValidationProfile, "profiles"))
        _is(self.settings, SessionSettings, "settings")
        _set(self, "presentation", _json_object(self.presentation, "presentation"))
        _unique([binding.id for binding in self.bindings], "The binding")
        _unique([profile.id for profile in self.profiles], "The profile")
        known = {profile.id for profile in self.profiles}
        if STRICT_PROFILE_ID in known:
            raise _wrong(f"The profile '{STRICT_PROFILE_ID}' tolerates nothing and cannot be defined: use another id")
        for binding in self.bindings:
            if binding.profile_id not in known and binding.profile_id != STRICT_PROFILE_ID:
                raise _wrong(f"The binding '{binding.id}' uses the profile '{binding.profile_id}', which is not in "
                             "the session")
        if sum(binding.primary for binding in self.bindings) > 1:
            raise _wrong("Only one binding can be 'primary'")


@dataclass(frozen=True)
class SampleConfig(_Contract):
    """Validate only some rows. What comes out is ``sampled``: it can find differences, never certify equality.
    Random rows need a ``seed``, so the same ones can be taken again."""

    rows: int
    take: str = "random"
    seed: Optional[int] = None

    def _check(self) -> None:
        _whole(self.rows, "rows", 1)
        _choice(self.take, TAKE, "take")
        if self.take == "random":
            _whole(self.seed, "seed")
        elif self.seed is not None:
            raise _wrong("'seed' is only for random rows")


@dataclass(frozen=True)
class ValidationSpec(_Contract):
    """All that a run is asked for, already resolved: it does not change while the run lasts.
    ``effective_profile`` is the profile of the binding with the tolerances of the project in it. ``strict`` takes
    none, not even those of the project."""

    binding: ValidationBinding = _read(_one(ValidationBinding))
    effective_profile: ValidationProfile = _read(_one(ValidationProfile))
    layers: Tuple[str, ...] = LAYERS
    mode: str = "full"
    sample_config: Optional[SampleConfig] = _read(_optional(SampleConfig), default=None)
    engine: str = "inherit"
    HEADER: ClassVar[Tuple[str, ...]] = ("format", "version")

    def _check(self) -> None:
        _is(self.binding, ValidationBinding, "binding")
        profile = self.effective_profile
        _is(profile, ValidationProfile, "effective_profile")
        if profile.id != self.binding.profile_id:
            raise _wrong(f"The binding uses the profile '{self.binding.profile_id}', not '{profile.id}'",
                         path="effective_profile.id")
        if profile.id == STRICT_PROFILE_ID and any(
                ToleranceRule().override(changes) != ToleranceRule() for changes in
                (profile.global_rule, *profile.type_overrides.values(), *profile.column_overrides.values())):
            raise _wrong(f"The profile '{STRICT_PROFILE_ID}' tolerates nothing", path="effective_profile")
        layers = _many(self.layers, "layers")
        if not layers:
            raise _wrong("'layers' needs at least one layer")
        for layer in layers:
            _choice(layer, LAYERS, "layers")
        _unique(layers, "The layer")
        _set(self, "layers", layers)
        _choice(self.mode, RUN_MODES, "mode")
        if self.sample_config is not None:
            _is(self.sample_config, SampleConfig, "sample_config")
        _choice(self.engine, ENGINES, "engine")


# ---------------------------------------------------------------------------
# Results
# ---------------------------------------------------------------------------

@dataclass(frozen=True)
class Metric(_Contract):
    """A measure: a number, a text (a date is ISO text) or true / false, as Python's own types. ``denominator`` is how
    many things it was measured on. ``None`` means there is no such value, never zero. NaN and infinite numbers are
    written ``{"non_finite": "nan"}``."""

    id: str
    value: Any = _read(_decode)
    unit: Optional[str] = None
    denominator: Any = None
    scope: Scope = _read(_one(Scope), default_factory=Scope)
    exactness: str = "exact"

    def _check(self) -> None:
        _text(self.id, "id")
        value = _freeze(self.value, f"The metric '{self.id}'", non_finite=True)
        if isinstance(value, (JsonObject, tuple)):
            raise _wrong(f"The value of the metric '{self.id}' must be a single value")
        _set(self, "value", value)
        _maybe_text(self.unit, "unit")
        if self.denominator is not None and (not _number(self.denominator) or self.denominator < 0):
            raise _wrong("'denominator' must be a number, 0 or more")
        _is(self.scope, Scope, "scope")
        _choice(self.exactness, EXACTNESS, "exactness")
        if self.exactness == "not_evaluated" and value is not None:
            raise _wrong(f"The metric '{self.id}' was not evaluated: it has no value")


@dataclass(frozen=True)
class Diagnostic(_Contract):
    """Something to tell about a run: ``code`` for programs, ``message`` (English) for people."""

    code: str
    message: str
    severity: str = "info"
    details: Mapping[str, Any] = field(default_factory=dict)

    def _check(self) -> None:
        _text(self.code, "code")
        _text(self.message, "message")
        _choice(self.severity, SEVERITIES, "severity")
        _set(self, "details", _json_object(self.details, "details"))


@dataclass(frozen=True)
class ArtifactRef(_Contract):
    """Where the detail of a result is (rows missing, differences...): it is read in pages, never kept inside the
    result. ``omitted`` and ``evicted`` details have no ``locator``: they were not written, or no longer exist."""

    id: str
    kind: str
    format: str
    row_count: Optional[int]
    detail_state: str
    locator: Optional[str] = None

    def _check(self) -> None:
        for name in ("id", "kind", "format"):
            _text(getattr(self, name), name)
        if self.row_count is not None:
            _whole(self.row_count, "row_count")
        _choice(self.detail_state, DETAIL_STATES, "detail_state")
        _maybe_text(self.locator, "locator")
        if (self.locator is None) != (self.detail_state in ("omitted", "evicted")):
            raise _wrong(f"The artifact '{self.id}' is {self.detail_state}: a 'locator' is for details that exist, "
                         "and they need one")


@dataclass(frozen=True)
class QueryPage(_Contract):
    """Some rows of an artifact, and how many there are in all. Cells are JSON data: who reads the artifact turns
    dates, decimals and the engine's own numbers into it."""

    rows: Tuple[Mapping[str, Any], ...] = field(metadata={"read": _decode_rows})
    total: int
    offset: int
    limit: int

    def _check(self) -> None:
        rows = _all(self.rows, MappingABC, "rows")
        for name in {name for row in rows for name in row}:
            if not isinstance(name, str):
                raise _wrong(f"The columns of a row must be texts, not {name!r}", path="rows")
        _set(self, "rows", tuple(JsonObject({name: _freeze(cell, f"The column '{name}'", non_finite=True)
                                             for name, cell in row.items()}) for row in rows))
        _whole(self.total, "total")
        _whole(self.offset, "offset")
        _whole(self.limit, "limit", 1)
        if self.limit > MAX_PAGE_ROWS:
            raise _wrong(f"'limit' must be {MAX_PAGE_ROWS} or less", path="limit")
        if len(rows) > self.limit or (rows and self.offset + len(rows) > self.total):
            raise _wrong("A page has more rows than it can")


def _check_claims(what: str, execution: str, coverage: str, equivalence: str) -> None:
    """What nothing may say about itself: that all was looked at when the run did not end, that data nobody saw
    whole is the same, or anything about data nobody saw."""
    _choice(execution, EXECUTION, "execution")
    _choice(coverage, COVERAGE, "coverage")
    _choice(equivalence, EQUIVALENCE, "equivalence")
    if coverage == "full" and execution != "completed":
        raise _wrong(f"{what} did not complete ({execution}): its coverage cannot be full")
    if execution == "pending" and coverage != "not_evaluated":
        raise _wrong(f"{what} did not start: it was not evaluated")
    if equivalence in ("exact", "accepted") and coverage != "full":
        raise _wrong(f"{what} has {coverage} coverage: it cannot be {equivalence}")
    if equivalence != "undetermined" and coverage == "not_evaluated":
        raise _wrong(f"{what} was not evaluated: it cannot be {equivalence}")


@dataclass(frozen=True)
class LayerResult(_Contract):
    """What one layer found. An ``excluded`` layer was left out on purpose (not asked for, or impossible: no key, no
    content to compare); its ``diagnostics`` say why, and the coverage of the run is about the others. With ``partial``
    coverage, ``covered`` are the columns that were looked at whole: what is missing is of others."""

    layer_id: str
    execution: str
    coverage: str
    metrics: Tuple[Metric, ...] = _read(_list_of(Metric), default=())
    diagnostics: Tuple[Diagnostic, ...] = _read(_list_of(Diagnostic), default=())
    artifacts: Tuple[ArtifactRef, ...] = _read(_list_of(ArtifactRef), default=())
    equivalence: str = "undetermined"
    excluded: bool = False
    covered: Tuple[str, ...] = ()

    def _check(self) -> None:
        _text(self.layer_id, "layer_id")
        _set(self, "covered", _all(self.covered, str, "covered"))
        _unique(self.covered, "The column")
        if self.covered and self.coverage != "partial":
            raise _wrong(f"The layer '{self.layer_id}' has {self.coverage} coverage: 'covered' is for a partial one")
        _flag(self.excluded, "excluded")
        if self.excluded and self.coverage != "not_evaluated":
            raise _wrong(f"The layer '{self.layer_id}' was excluded: it was not evaluated")
        _check_claims(f"The layer '{self.layer_id}'", self.execution, self.coverage, self.equivalence)
        _set(self, "metrics", _all(self.metrics, Metric, "metrics"))
        _set(self, "diagnostics", _all(self.diagnostics, Diagnostic, "diagnostics"))
        _set(self, "artifacts", _all(self.artifacts, ArtifactRef, "artifacts"))
        _unique([(metric.id, metric.scope.level, metric.scope.layer, metric.scope.column)
                 for metric in self.metrics], "The metric")
        _unique([artifact.id for artifact in self.artifacts], "The artifact")

    def to_dict(self) -> Dict[str, Any]:
        """``covered`` is only written when it says something."""
        found = super().to_dict()
        if not self.covered:
            found.pop("covered")
        return found


@dataclass(frozen=True)
class Revisions(_Contract):
    """The exact states that were compared. ``None``: the data has no identity (a table in memory), so the result
    cannot be used again for it."""

    reference: Optional[str]
    working: Optional[str]

    def _check(self) -> None:
        _maybe_text(self.reference, "reference")
        _maybe_text(self.working, "working")


@dataclass(frozen=True)
class ValidationResult(_Contract):
    """What a run found, for good: a later change of the data makes it old, it does not change it. A ``full`` run
    tells about every one of :data:`LAYERS`, also the excluded ones, so what was not looked at can be seen."""

    run_id: str
    binding_id: str
    spec_digest: str
    execution: str
    coverage: str
    revisions: Revisions = _read(_one(Revisions))
    equivalence: str = "undetermined"
    acceptance: str = "undetermined"
    layers: Tuple[LayerResult, ...] = _read(_list_of(LayerResult), default=())
    provenance: Mapping[str, Any] = field(default_factory=dict)
    diagnostics: Tuple[Diagnostic, ...] = _read(_list_of(Diagnostic), default=())
    artifacts: Tuple[ArtifactRef, ...] = _read(_list_of(ArtifactRef), default=())
    schema_version: int = 1
    HEADER: ClassVar[Tuple[str, ...]] = ("format",)

    def _check(self) -> None:
        for name in ("run_id", "binding_id", "spec_digest"):
            _text(getattr(self, name), name)
        _is(self.revisions, Revisions, "revisions")
        if self.schema_version != 1 or isinstance(self.schema_version, bool):
            raise ValidationError("unsupported_version", f"Result version {self.schema_version!r} is not supported "
                                                         "by this databroom version (max 1)")
        for name, kind in (("layers", LayerResult), ("diagnostics", Diagnostic), ("artifacts", ArtifactRef)):
            _set(self, name, _all(getattr(self, name), kind, name))
        _set(self, "provenance", _json_object(self.provenance, "provenance"))
        _unique([layer.layer_id for layer in self.layers], "The layer")
        _unique([artifact.id for artifacts in (self.artifacts, *(layer.artifacts for layer in self.layers))
                 for artifact in artifacts], "The artifact")
        _choice(self.acceptance, ACCEPTANCE, "acceptance")
        _check_claims("The run", self.execution, self.coverage, self.equivalence)
        if self.acceptance == "passed" and self.coverage != "full":
            raise _wrong(f"The run has {self.coverage} coverage: it cannot pass")
        if self.acceptance == "rejected" and self.coverage == "not_evaluated":
            raise _wrong("The run was not evaluated: it cannot be rejected")
        self._check_layers()

    def _check_layers(self) -> None:
        if self.execution == "completed" and any(layer.execution in ("pending", "running") for layer in self.layers):
            raise _wrong("A completed run has no layers pending or running")
        evaluated = [layer for layer in self.layers if layer.coverage != "not_evaluated"]
        if (self.coverage == "not_evaluated") != (not evaluated):
            raise _wrong(f"The run has {self.coverage} coverage and {len(evaluated)} layers evaluated")
        if self.coverage == "full":
            missing = [name for name in LAYERS if all(layer.layer_id != name for layer in self.layers)]
            if missing:
                raise _wrong(f"A run with full coverage tells about every layer: {', '.join(missing)} must be there, "
                             "evaluated or excluded")
            if any(layer.coverage != "full" for layer in self.layers if not layer.excluded):
                raise _wrong("The coverage of a run is full only when that of every layer not excluded is")
        different = any(layer.equivalence == "rejected" for layer in self.layers)
        if self.equivalence == "rejected" and not different:
            raise _wrong("The run cannot be rejected: none of its layers is")
        if self.execution == "completed" and different and self.equivalence != "rejected":
            raise _wrong("One of the layers is rejected: so is the run")
        allowed = {"exact": ("exact",), "accepted": ("exact", "accepted")}.get(self.equivalence)
        if allowed is not None and any(layer.equivalence not in allowed for layer in self.layers
                                       if layer.layer_id not in DESCRIPTIVE_LAYERS):
            raise _wrong(f"The run cannot be {self.equivalence}: one of its layers is not, or was left out")


# ---------------------------------------------------------------------------
# While running: never written to a file
# ---------------------------------------------------------------------------

@runtime_checkable
class DatasetHandle(Protocol):
    """A dataset to read, and only to read. It says what it knows without loading it whole. Checking that something is
    one reads its two properties in Python 3.10 and 3.11, so they must cost nothing."""

    @property
    def engine(self) -> str:
        """``pandas`` or ``polars``."""

    @property
    def capabilities(self) -> FrozenSet[str]:
        """What it can do besides being read in order."""

    def schema(self) -> Tuple[ColumnSpec, ...]:
        """Its columns, in order."""

    def row_count(self) -> Optional[int]:
        """Its rows, or ``None`` when only reading it whole would tell."""

    def iter_batches(self, columns: Optional[Sequence[str]], batch_rows: int) -> Iterator[Batch]:
        """Its rows in order, at most ``batch_rows`` at a time; ``columns`` are ids, ``None`` all of them."""

    def identity(self) -> Optional[str]:
        """What changes when its data does, or ``None`` when nothing tells."""


@dataclass(frozen=True)
class ResolvedState:
    """The data behind a :class:`StateRef`. ``coverage`` is ``sampled`` when the dataset works on some rows of its
    source: then no result about it is full."""

    ref: StateRef
    revision: Optional[str]
    source_identity: Optional[str]
    dataset: DatasetHandle
    coverage: str = "full"

    def __post_init__(self) -> None:
        _is(self.ref, StateRef, "ref")
        _maybe_text(self.revision, "revision")
        _maybe_text(self.source_identity, "source_identity")
        _is(self.dataset, DatasetHandle, "dataset")
        _choice(self.coverage, COVERAGE, "coverage")
        if self.ref.mode == "pinned" and self.revision != self.ref.revision:
            raise _wrong(f"The state of '{self.ref.dataset_id}' is pinned to the revision '{self.ref.revision}' and "
                         f"'{self.revision}' was found", "missing_state")


@dataclass(frozen=True)
class MatchingResult:
    """How the rows of both datasets were put together: counts, and ``handles`` to read the rows themselves
    (``pairs``, ``missing``, ``extra``, ``ambiguous``, ``groups``, ``group_sums``). ``keys`` are the columns it was
    done by, and ``compared`` the other ones that ``multiset`` and ``group`` looked at. ``artifacts`` are the same rows
    on the disk, when the run has where to write them."""

    strategy: str
    coverage: str
    matched: int
    missing: int
    extra: int
    ambiguous: int = 0
    groups: Optional[int] = None
    order_dependent: bool = False
    metrics: Tuple[Metric, ...] = ()
    diagnostics: Tuple[Diagnostic, ...] = ()
    handles: Mapping[str, DatasetHandle] = field(default_factory=dict)
    keys: Tuple[Tuple[str, str], ...] = ()
    compared: Tuple[Tuple[str, str], ...] = ()
    artifacts: Tuple[ArtifactRef, ...] = ()

    def __post_init__(self) -> None:
        _choice(self.strategy, STRATEGIES, "strategy")
        _choice(self.coverage, COVERAGE, "coverage")
        for name in ("matched", "missing", "extra", "ambiguous"):
            _whole(getattr(self, name), name)
        if self.groups is not None:
            _whole(self.groups, "groups")
        _flag(self.order_dependent, "order_dependent")
        if self.strategy in ("positional", "occurrence") and not self.order_dependent:
            raise _wrong(f"Matching by '{self.strategy}' depends on the order of the rows: say so in "
                         "'order_dependent'")
        _set(self, "metrics", _all(self.metrics, Metric, "metrics"))
        _set(self, "diagnostics", _all(self.diagnostics, Diagnostic, "diagnostics"))
        _is(self.handles, MappingABC, "handles")
        for name, handle in self.handles.items():
            _is(handle, DatasetHandle, f"handles.{name}")
        _set(self, "handles", JsonObject(self.handles))
        _set(self, "keys", _pairs(self.keys, "keys", "invalid_key"))
        _set(self, "compared", _pairs(self.compared, "compared", "invalid_mapping"))
        _set(self, "artifacts", _all(self.artifacts, ArtifactRef, "artifacts"))


class CancelToken:
    """Asks whether the run was given up. ``cancelled`` is the same function that workflows take (``cancel=``)."""

    def __init__(self, cancelled: Optional[Callable[[], bool]] = None):
        self._cancelled = cancelled

    def check(self) -> None:
        """Raise ``cancelled`` when it was. Long work calls it between blocks."""
        if self._cancelled is not None and self._cancelled():
            raise ValidationError("cancelled", "The validation was cancelled")


@dataclass(frozen=True)
class ResourceBudget:
    """What a run may use. ``None``: no limit of its own. They are limits to plan with, not hard ones."""

    memory_bytes: Optional[int] = None
    disk_bytes: Optional[int] = None

    def __post_init__(self) -> None:
        for name in ("memory_bytes", "disk_bytes"):
            if getattr(self, name) is not None:
                _whole(getattr(self, name), name, 1)


@dataclass(frozen=True)
class ExecutionContext:
    """What surrounds a run: its limits, how to give it up, where details go and who is told about its progress.

    With an ``artifact_store`` (:class:`~databroom.validation.artifacts.ArtifactStore`) the rows and the differences
    that are found are written there as details of ``run_id``, and what does not fit in the memory of the run is
    compared by parts on the disk. Without one, nothing is written."""

    budget: ResourceBudget = field(default_factory=ResourceBudget)
    cancel_token: CancelToken = field(default_factory=CancelToken)
    artifact_store: Any = None
    progress: Optional[Callable[[Mapping[str, Any]], None]] = None
    engine_preference: str = "inherit"
    run_id: Optional[str] = None

    def __post_init__(self) -> None:
        _is(self.budget, ResourceBudget, "budget")
        _maybe_text(self.run_id, "run_id")
        if self.artifact_store is not None and self.run_id is None:
            raise _wrong("An 'artifact_store' needs the 'run_id' whose details it keeps")
        _is(self.cancel_token, CancelToken, "cancel_token")
        _choice(self.engine_preference, ENGINES, "engine_preference")
