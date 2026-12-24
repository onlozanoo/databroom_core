"""Sessions with several comparisons: running each one on the states of now, using a result again when it is about the
same, and what changed from one result to the next.

A :class:`SessionManager` keeps results and never data. Who has the datasets gives them through a
:class:`~databroom.validation.revisions.StateResolver`, and saves the results wherever it wants.
"""

import math
import threading
import uuid
from dataclasses import dataclass, field, replace
from datetime import datetime, timezone
from fractions import Fraction
from typing import Any, Dict, List, Mapping, Optional, Sequence, Set, Tuple

import polars as pl

from databroom.core.debug_logger import debug_log
from databroom.validation import contracts as c
from databroom.validation import execution
from databroom.validation.artifacts import ArtifactStore
from databroom.validation.profiling import _delta
from databroom.validation.revisions import (Dependencies, Freshness, StateResolver, cache_key, dependency_closure,
                                            is_affected, same_state)
from databroom.validation.schema import canonical_digest, dump_spec, load_spec
from databroom.validation.tolerances import effective_profile

_SIDES = ("reference", "working")


def _binding(session: c.ValidationSession, binding_id: str) -> c.ValidationBinding:
    c._is(session, c.ValidationSession, "session")
    found = next((binding for binding in session.bindings if binding.id == binding_id), None)
    if found is None:
        raise c.ValidationError("invalid_spec", f"The session has no binding '{binding_id}'", "binding_id")
    return found


def binding_spec(session: c.ValidationSession, binding_id: str, *, project: Optional[c.ToleranceOverride] = None,
                 mode: str = "full", layers: Sequence[str] = c.LAYERS, sample: Optional[c.SampleConfig] = None
                 ) -> c.ValidationSpec:
    """What a run of a binding is asked for, as the session is now. ``project`` has the tolerances of the project. Being
    the primary one changes no result, so it is left out."""
    binding = _binding(session, binding_id)
    profile = next((one for one in session.profiles if one.id == binding.profile_id),
                   c.ValidationProfile(c.STRICT_PROFILE_ID))
    return c.ValidationSpec(replace(binding, primary=False), effective_profile(project, profile), tuple(layers), mode,
                            sample, session.settings.engine)


def _spec_of(result: c.ValidationResult) -> Optional[c.ValidationSpec]:
    """The specification that a result says it had, if it is the one it was made with."""
    try:
        spec = load_spec(result.provenance.get("specification"))  # type: ignore[arg-type]
        return spec if canonical_digest(dump_spec(spec)) == result.spec_digest else None
    except c.ValidationError:
        return None


def _now() -> str:
    return execution._iso(datetime.now(timezone.utc))


class SessionManager:
    """The results of some sessions, and how to get more. Several threads can use it at once.

    It keeps no session: each call takes the one of that moment. Nor does it write anything: :meth:`add` takes the
    results that were saved."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._results: Dict[str, List[Tuple[str, int, c.ValidationResult]]] = {}  # by session: when, turn, result
        self._turns = 0
        self._working: Set[str] = set()  # the ids of the runs that have not ended

    # -- running -----------------------------------------------------------------------------------
    def run_binding(self, session: c.ValidationSession, binding_id: str, resolver: StateResolver,
                    context: Optional[c.ExecutionContext] = None, *, mode: str = "full",
                    layers: Sequence[str] = c.LAYERS, sample: Optional[c.SampleConfig] = None,
                    project: Optional[c.ToleranceOverride] = None, reuse: bool = True) -> c.ValidationResult:
        """Compare the states of a binding as they are now, and keep the result in the :meth:`history`.

        With ``reuse``, a result that is about the same (revisions, configuration, engine and versions) is given again
        without loading the data, if it looked at all it was asked for and its details are still there. One that was
        cancelled is given and not kept. Data that is only some rows of its source certifies nothing, and rejects
        nothing either. Raises what :func:`validate` does, and what the ``resolver`` does.
        """
        context = context or c.ExecutionContext()
        spec = binding_spec(session, binding_id, project=project, mode=mode, layers=layers, sample=sample)
        refs = (spec.binding.reference, spec.binding.working)
        options = {"engine": context.engine_preference, "versions": execution.package_versions()}
        if reuse:
            known = c.Revisions(*(resolver.revision(ref) for ref in refs))
            found = self._again(session.id, binding_id, cache_key(spec, known, options), known, context.artifact_store)
            if found is not None:
                return found
        run_id = context.run_id or uuid.uuid4().hex
        context = replace(context, run_id=run_id)
        with self._lock:
            if run_id in self._working or self._find(run_id) is not None:
                raise c.ValidationError("invalid_spec", f"There is a run '{run_id}' already", "run_id")
            self._working.add(run_id)
            self._turns += 1
            turn = self._turns
        try:
            return self._run(session.id, spec, refs, resolver, context, options, turn)
        finally:
            with self._lock:
                self._working.discard(run_id)

    def _run(self, session_id: str, spec: c.ValidationSpec, refs: Sequence[c.StateRef], resolver: StateResolver,
             context: c.ExecutionContext, options: Mapping[str, Any], turn: int) -> c.ValidationResult:
        started = _now()  # before looking at the data: a run with older data is an older one, even if it ends later
        dependencies = _revisions_of(resolver, refs)
        states = [_resolved(resolver, ref) for ref in refs]
        revisions = c.Revisions(*(state.revision for state in states))
        result = execution.validate(states[0].dataset, states[1].dataset, spec, context=context, revisions=revisions,
                                    data_coverage="full" if all(state.coverage == "full" for state in states)
                                    else "sampled")
        result = replace(result, provenance={
            **result.provenance, "session_id": session_id, "started_at": started, "dependencies": dependencies,
            "details": context.artifact_store is not None, "cache_key": cache_key(spec, revisions, options)})
        if result.execution != "cancelled":
            self._keep(session_id, result, started, turn)
        return result

    def _again(self, session_id: str, binding_id: str, key: Optional[str], known: c.Revisions,
               store: Optional[ArtifactStore]) -> Optional[c.ValidationResult]:
        """A result with that key. It may come from a file, so the key has to be that of what the result says."""
        if key is None:
            return None
        return next((result for result in reversed(self.history(session_id, binding_id))
                     if result.provenance.get("cache_key") == key and result.revisions == known
                     and _spec_of(result) is not None and _is_whole(result, store)), None)

    # -- results -----------------------------------------------------------------------------------
    def _find(self, run_id: str) -> Optional[c.ValidationResult]:
        return next((result for kept in self._results.values() for _, _, result in kept if result.run_id == run_id),
                    None)

    def _keep(self, session_id: str, result: c.ValidationResult, started: str, turn: int) -> None:
        with self._lock:
            known = self._find(result.run_id)
            if known is not None and known != result:
                raise c.ValidationError("invalid_spec", f"There is another result of the run '{result.run_id}'",
                                        "run_id")
            kept = self._results.setdefault(session_id, [])
            if all(one.run_id != result.run_id for _, _, one in kept):
                kept.append((started, turn, result))
                kept.sort(key=lambda item: item[:2])

    def add(self, session_id: str, result: c.ValidationResult) -> None:
        """Put a result that was saved in the history of a session, where it goes by its date. The same one twice is
        there once."""
        c._text(session_id, "session_id")
        c._is(result, c.ValidationResult, "result")
        started = result.provenance.get("started_at")
        with self._lock:
            self._turns += 1
            turn = self._turns
        self._keep(session_id, result, started if isinstance(started, str) else "", turn)

    def history(self, session_id: str, binding_id: Optional[str] = None) -> Tuple[c.ValidationResult, ...]:
        """The results of a session, or of one of its bindings, in the order in which their runs began."""
        with self._lock:
            return tuple(result for _, _, result in self._results.get(session_id, ())
                         if binding_id in (None, result.binding_id))

    def forget(self, session_id: str, run_id: Optional[str] = None) -> None:
        """Take the results of a session out, or only that of a run. Their details are of the store."""
        with self._lock:
            kept = [item for item in self._results.pop(session_id, []) if run_id not in (None, item[2].run_id)]
            if kept:
                self._results[session_id] = kept

    # -- what is old -------------------------------------------------------------------------------
    def invalidate(self, session: c.ValidationSession, changed: c.StateRef, dependencies: Dependencies) -> Set[str]:
        """The ids of the bindings that a change of a state may make old: those that compare it, and those whose states
        are made from it. ``dependencies`` is the ``state_dependencies`` of a resolver, or a dictionary. A pinned state
        does not follow its dataset. It looks at no data and deletes nothing: :meth:`freshness` tells for certain."""
        c._is(session, c.ValidationSession, "session")
        c._is(changed, c.StateRef, "changed")
        return {binding.id for binding in session.bindings
                if any(is_affected(ref, changed, dependencies) for ref in (binding.reference, binding.working))}

    def freshness(self, session: c.ValidationSession, result: c.ValidationResult, resolver: StateResolver, *,
                  project: Optional[c.ToleranceOverride] = None) -> Freshness:
        """Whether a result is about the states and the configuration of now. It loads no data and changes nothing."""
        c._is(result, c.ValidationResult, "result")
        c._is(session, c.ValidationSession, "session")
        if all(binding.id != result.binding_id for binding in session.bindings):
            return Freshness("unavailable", (c.Diagnostic(
                "binding_removed", f"The session has no binding '{result.binding_id}' any more"),))
        old = _spec_of(result)
        if old is None:
            return Freshness("unavailable", (c.Diagnostic(
                "unverifiable", "The result does not say how it was made"),))
        new = binding_spec(session, result.binding_id, project=project, mode=old.mode, layers=old.layers,
                           sample=old.sample_config)
        reasons = []
        if canonical_digest(dump_spec(new)) != result.spec_digest:
            reasons.append(c.Diagnostic("configuration_changed", "The binding, its profile or the settings of the "
                                                                 "session are not those of the result"))
        for side in _SIDES:
            reasons += _changes(side, getattr(new.binding, side), getattr(result.revisions, side), result, resolver)
        unknown = any(reason.code in ("missing_state", "unverifiable") for reason in reasons)
        return Freshness("unavailable" if unknown else "stale" if reasons else "fresh", tuple(reasons))


def _resolved(resolver: StateResolver, ref: c.StateRef) -> c.ResolvedState:
    state = resolver.resolve(ref)
    c._is(state, c.ResolvedState, "resolve")
    if not same_state(state.ref, ref):  # another one would pass for it
        raise c.ValidationError("missing_state", f"The state of '{ref.dataset_id}' that was asked for is not the one "
                                                 "that was given")
    return state


def _revision(resolver: StateResolver, ref: c.StateRef) -> Optional[str]:
    try:
        found = resolver.revision(ref)
    except c.ValidationError:
        return None
    c._maybe_text(found, "revision")
    return found


def _revisions_of(resolver: StateResolver, refs: Sequence[c.StateRef]) -> List[Dict[str, Any]]:
    """The states that these ones are made from, with their revisions: they tell later where a change came from."""
    found: Dict[c.StateRef, None] = {}
    for ref in refs:
        try:
            found.update(dict.fromkeys(dependency_closure(ref, resolver.state_dependencies)))
        except Exception as exc:  # it only helps to explain
            debug_log(f"The dependencies of '{ref.dataset_id}' are not known: {type(exc).__name__}: {exc}",
                      "VALIDATION")
    return [{"state": ref.to_dict(), "revision": _revision(resolver, ref)} for ref in found]


def _changes(side: str, ref: c.StateRef, before: Optional[str], result: c.ValidationResult, resolver: StateResolver
             ) -> List[c.Diagnostic]:
    """Why the state of a side is not the one of a result, or nobody can tell."""
    told = {"side": side, "dataset_id": ref.dataset_id}
    try:
        now = resolver.revision(ref)
    except c.ValidationError as exc:
        if exc.code != "missing_state":
            raise
        return [c.Diagnostic("missing_state", f"The {side} state is not there: {exc.message}", "warning", told)]
    c._maybe_text(now, "revision")
    if before is None or now is None:
        return [c.Diagnostic("unverifiable", f"Nobody can tell whether the {side} data changed", "info", told)]
    if ref.mode == "pinned" and now != ref.revision:
        return [c.Diagnostic("missing_state", f"The {side} state is pinned to a revision that is not there", "warning",
                             told)]
    if before == now:
        return []
    return [c.Diagnostic("state_changed", f"The {side} data is not the one that was compared", "info", {
        **told, "dependencies": _changed_dependencies(ref, result, resolver)})]


def _changed_dependencies(ref: c.StateRef, result: c.ValidationResult, resolver: StateResolver) -> List[str]:
    """The datasets that a state is made from and that changed since a result."""
    before = {}
    items = result.provenance.get("dependencies")
    for item in items if isinstance(items, tuple) else ():
        try:
            before[c.StateRef.from_dict(item["state"])] = item["revision"]
        except (c.ValidationError, KeyError, TypeError):  # a result can come from anywhere
            continue
    try:
        used = dependency_closure(ref, resolver.state_dependencies)
    except Exception:  # it only helps to explain
        return []
    now = {state: _revision(resolver, state) for state in used if before.get(state) is not None}
    return sorted({state.dataset_id for state, revision in now.items() if revision not in (None, before[state])})


def _is_whole(result: c.ValidationResult, store: Optional[ArtifactStore]) -> bool:
    """Whether a result has all it was asked for. With a ``store``, also its details."""
    if result.execution != "completed" or result.coverage not in ("full", "sampled"):
        return False
    if store is None:
        return True
    try:
        return result.provenance.get("details") is True and all(
            store.refresh(ref).locator is not None for layer in result.layers for ref in layer.artifacts)
    except c.ValidationError:  # they are not of a store
        return False


# ---------------------------------------------------------------------------
# From one result to the next
# ---------------------------------------------------------------------------

#: What happened to a metric, and to a column. A column is ``clean`` when it had no rejected value in either result.
CHANGES = ("same", "changed", "not_comparable")
COLUMN_CHANGES = ("clean", "resolved", "introduced", "persistent", "not_comparable")
#: The details that can be compared row by row, and why one cannot.
DETAIL_KINDS = ("matching.missing", "matching.extra", "content.differences")
_NO_DETAIL = ("not_evaluated", "sampled", "no_stable_identity", "details_unavailable", "different_types",
              "resource_exhausted")
_LAYER_CHANGES = ("full", "partial", "not_comparable")
#: The strategies that put whole rows together: no value has a pair, and nobody can tell which one is wrong.
_BY_CONTENT = ("multiset", "group")
#: What a table takes when it is put together with another one, for each byte of it.
_JOIN_FACTOR = 4
_BATCH_ROWS = 131_072


@dataclass(frozen=True)
class MetricChange(c._Contract):
    """A metric in both results. ``delta`` is the new one less the old one, for numbers. The denominators tell whether
    both were measured on as many things."""

    id: str
    scope: c.Scope = c._read(c._one(c.Scope))
    status: str = "same"
    old: Any = c._read(c._decode, default=None)
    new: Any = c._read(c._decode, default=None)
    delta: Any = c._read(c._decode, default=None)
    unit: Optional[str] = None
    old_denominator: Any = None
    new_denominator: Any = None

    def _check(self) -> None:
        c._text(self.id, "id")
        c._is(self.scope, c.Scope, "scope")
        c._choice(self.status, CHANGES, "status")
        for name in ("old", "new", "delta"):
            c._set(self, name, c._freeze(getattr(self, name), f"'{name}'", non_finite=True))
        c._maybe_text(self.unit, "unit")


@dataclass(frozen=True)
class DetailChange(c._Contract):
    """The rows of a detail that are no longer there (``resolved``), that are new (``introduced``) and that stay
    (``persistent``; ``changed`` are those of them whose value is another one). ``not_comparable`` are those that one of
    the runs did not compare, because their row had no pair or their column could not be compared: nobody mended them.
    They are ``None`` when they cannot be told, and ``reason`` says why."""

    kind: str
    resolved: Optional[int] = None
    introduced: Optional[int] = None
    persistent: Optional[int] = None
    changed: Optional[int] = None
    not_comparable: Optional[int] = None
    reason: Optional[str] = None

    def _check(self) -> None:
        c._choice(self.kind, DETAIL_KINDS, "kind")
        for name in ("resolved", "introduced", "persistent", "changed", "not_comparable"):
            if getattr(self, name) is not None:
                c._whole(getattr(self, name), name)
        if self.reason is not None:
            c._choice(self.reason, _NO_DETAIL, "reason")
        if (self.reason is None) != (self.resolved is not None):
            raise c.ValidationError("invalid_spec", "'reason' says why there are no counts, and only that", "reason")


@dataclass(frozen=True)
class HistoryComparison(c._Contract):
    """What changed from a result to another one. When it is not ``comparable`` the ``reasons`` say why, and there is
    nothing else. ``layers`` says how much of each can be compared: ``full``, ``partial`` (only the columns that
    both looked at whole) or ``not_comparable``. ``columns`` has the state of each one (:data:`COLUMN_CHANGES`)."""

    old_run: str
    new_run: str
    comparable: bool
    reasons: Tuple[c.Diagnostic, ...] = c._read(c._list_of(c.Diagnostic), default=())
    layers: Mapping[str, str] = field(default_factory=dict)
    metrics: Tuple[MetricChange, ...] = c._read(c._list_of(MetricChange), default=())
    columns: Mapping[str, str] = field(default_factory=dict)
    details: Tuple[DetailChange, ...] = c._read(c._list_of(DetailChange), default=())
    diagnostics: Tuple[c.Diagnostic, ...] = c._read(c._list_of(c.Diagnostic), default=())

    def _check(self) -> None:
        c._text(self.old_run, "old_run")
        c._text(self.new_run, "new_run")
        c._flag(self.comparable, "comparable")
        for name, kind in (("reasons", c.Diagnostic), ("metrics", MetricChange), ("details", DetailChange),
                           ("diagnostics", c.Diagnostic)):
            c._set(self, name, c._all(getattr(self, name), kind, name))
        for name, choices in (("layers", _LAYER_CHANGES), ("columns", COLUMN_CHANGES)):
            c._set(self, name, c._json_object(getattr(self, name), name))
            for value in getattr(self, name).values():
                c._choice(value, choices, name)
        if self.comparable == bool(self.reasons) or not self.comparable and (self.metrics or self.columns
                                                                             or self.details or self.layers):
            raise c.ValidationError("invalid_spec", "'reasons' says why nothing can be compared, and only that",
                                    "reasons")


def _question(spec: c.ValidationSpec) -> Dict[str, Any]:
    """What makes the answers of two specifications comparable: how the data is compared, not which data is."""
    binding, profile = spec.binding, spec.effective_profile
    return {"mapping": None if binding.mapping is None else binding.mapping.meaning(),
            "matching": binding.matching.meaning(),
            "profile": {key: value for key, value in profile.meaning().items() if key not in ("id", "name")},
            "sample": None if spec.sample_config is None else spec.sample_config.meaning()}


def _why_not(old: c.ValidationResult, new: c.ValidationResult) -> List[c.Diagnostic]:
    specs = [_spec_of(result) for result in (old, new)]
    reasons = []
    if specs[0] is None or specs[1] is None:
        reasons.append(c.Diagnostic("configuration_unknown", "One of the results does not say how it was made"))
    elif c.canonical_json(_question(specs[0])) != c.canonical_json(_question(specs[1])):
        reasons.append(c.Diagnostic("configuration_changed", "The rows, the columns or the values were not compared in "
                                                             "the same way"))
    references = [result.revisions.reference for result in (old, new)]
    if None in references:
        reasons.append(c.Diagnostic("reference_unknown", "Nobody can tell whether the reference is the same"))
    elif references[0] != references[1]:
        reasons.append(c.Diagnostic("reference_changed", "The reference is not the same"))
    return reasons


def compare_history(old: c.ValidationResult, new: c.ValidationResult, *, store: Optional[ArtifactStore] = None,
                    budget: Optional[c.ResourceBudget] = None, cancel: Optional[c.CancelToken] = None
                    ) -> HistoryComparison:
    """What changed between two results with the same reference and the same way of comparing: before and after a
    correction, or after two steps of a dataset.

    It reads the metrics of the results and nothing else. With the ``store`` that has their details it also counts which
    rows were mended, which ones are new and which ones stay; it holds them in memory, up to the ``budget`` (without
    one, half of what is free), and writes nothing. Rows are told apart by their number in the reference, that
    is the same in both, and the ones that it does not have by their key. Samples are not compared: each one is of other
    rows.
    """
    for name, result in (("old", old), ("new", new)):
        c._is(result, c.ValidationResult, name)
    reasons = _why_not(old, new)
    if reasons:
        return HistoryComparison(old.run_id, new.run_id, False, tuple(reasons))
    both = [{layer.layer_id: layer for layer in result.layers} for result in (old, new)]
    layers: Dict[str, str] = {}
    metrics: List[MetricChange] = []
    if any(result.provenance.get("data_coverage", "full") != "full" for result in (old, new)):
        # what a sample does not have is not mended, also in a layer that was partial for another reason
        both = [{name: replace(layer, coverage="sampled", covered=(), equivalence="undetermined")
                 if layer.coverage != "not_evaluated" and layer.execution == "completed" else layer
                 for name, layer in found.items()} for found in both]
    for name in c.LAYERS:
        pair = [found.get(name) for found in both]
        layers[name], changes = _layer_changes(pair[0], pair[1])
        metrics += changes
    strategy = _spec_of(new).binding.matching.strategy  # type: ignore[union-attr]
    details = None if store is None else _Details(both[0], both[1], strategy, store, budget, cancel)
    counted = () if details is None else tuple(details.compare(kind) for kind in DETAIL_KINDS)
    columns = {}
    if layers["content"] != "not_comparable":
        clean = [_every_row_has_its_own(found) for found in both]
        lost = None if details is None else details.lost
        columns = {item.scope.column: _column_change(item, clean, lost) for item in metrics
                   if item.id == "content.rejected" and item.scope.column is not None}
        if strategy in _BY_CONTENT and not all(_no_row_is_alone(found) for found in both):
            columns = dict.fromkeys(columns, "not_comparable")  # a wrong value is a row that is alone
    told = []
    resized = sorted({item.id.split(".")[0] for item in metrics if item.old_denominator != item.new_denominator})
    if resized:
        told.append(c.Diagnostic("denominators_changed", "Some metrics were not measured on as many rows or values in "
                                 "both runs: compare their rates", "info", {"layers": resized}))
    versions = [result.provenance.get("versions") for result in (old, new)]
    if versions[0] != versions[1]:
        told.append(c.Diagnostic("versions_changed", "The runs were not made with the same versions", "info"))
    return HistoryComparison(old.run_id, new.run_id, True, (), layers, tuple(metrics), columns, counted, tuple(told))


def _layer_changes(old: Optional[c.LayerResult], new: Optional[c.LayerResult]) -> Tuple[str, List[MetricChange]]:
    if old is None or new is None or any(layer.coverage not in ("full", "partial") for layer in (old, new)):
        return "not_comparable", []
    whole = old.coverage == new.coverage == "full"
    values = [{(metric.id, metric.scope): metric for metric in layer.metrics
               if whole or layer.coverage == "full" or metric.scope.column in layer.covered} for layer in (old, new)]
    if not whole:  # what is of the whole layer is of more columns in one of them
        values = [{key: metric for key, metric in found.items() if key[1].column is not None
                   and key in values[1 - at]} for at, found in enumerate(values)]
    changes = [_metric_change(key[0], key[1], values[0].get(key), values[1].get(key))
               for key in dict.fromkeys((*values[0], *values[1]))]
    return "full" if whole else "partial", changes


def _metric_change(name: str, scope: c.Scope, old: Optional[c.Metric], new: Optional[c.Metric]) -> MetricChange:
    if old is None or new is None:
        sides = [(None, None, None) if one is None else (one.value, one.denominator, one.unit) for one in (old, new)]
        return MetricChange(name, scope, "not_comparable", sides[0][0], sides[1][0], None, sides[0][2] or sides[1][2],
                            sides[0][1], sides[1][1])
    told = (old.value, new.value)
    if None not in told and _kind(old) != _kind(new):  # a column that was of numbers and is of texts
        status, delta, unit = "not_comparable", None, None
    else:
        try:
            kind, delta, unit, exactness = _delta(old, new)
        except (ValueError, ArithmeticError):  # a decimal that is not a number: the result comes from a file
            kind, delta, unit, exactness = "delta", None, None, "not_evaluated"
        if exactness != "exact":
            status = "not_comparable"
        elif c._plain(told[0]) == c._plain(told[1]) or (delta if kind == "equal" else _is_zero(delta)):
            status = "same"
        else:
            status = "changed"
        delta, unit = (None, old.unit) if kind == "equal" else (delta, unit)
    return MetricChange(name, scope, status, *told, delta, unit, old.denominator, new.denominator)


def _is_zero(delta: Any) -> bool:
    if delta is None or isinstance(delta, float) and not math.isfinite(delta):
        return False
    return Fraction(delta) == 0


def _kind(metric: c.Metric) -> str:
    """What the value of a metric is. A decimal is written as a text and is a number."""
    if isinstance(metric.value, bool):
        return "boolean"
    return "text" if isinstance(metric.value, str) and metric.unit != "decimal" else "number"


def _every_row_has_its_own(layers: Mapping[str, c.LayerResult]) -> bool:
    """Whether every row of the reference was compared."""
    found = {metric.id: metric.value for metric in layers["matching"].metrics} if "matching" in layers else {}
    return found.get("matching.missing") == 0 and found.get("matching.ambiguous.reference") == 0


def _no_row_is_alone(layers: Mapping[str, c.LayerResult]) -> bool:
    found = {metric.id: metric.value for metric in layers["matching"].metrics} if "matching" in layers else {}
    return all(found.get(f"matching.{name}") == 0 for name in ("missing", "extra", "ambiguous.reference",
                                                               "ambiguous.working"))


def _column_change(item: MetricChange, every_row: Sequence[bool], lost: Optional[Sequence[Set[str]]]) -> str:
    """The state of a column by its rejected values. One that has none now is not ``resolved`` when they may be in rows
    that have no pair any more."""
    old, new = item.old, item.new
    if old is None or new is None:
        return "not_comparable"
    if bool(old) == bool(new):
        return "persistent" if old else "clean"
    at = 0 if old else 1  # the run with the values that the other one does not have
    if every_row[1 - at] or lost is not None and item.scope.column not in lost[at]:
        return "resolved" if old else "introduced"
    return "not_comparable"


class _Unavailable(Exception):
    """A detail cannot be compared. The text is one of ``_NO_DETAIL``."""


class _Details:
    """The rows of the details of two results. Each one is read when it is needed."""

    def __init__(self, old: Mapping[str, c.LayerResult], new: Mapping[str, c.LayerResult], strategy: str,
                 store: ArtifactStore, budget: Optional[c.ResourceBudget], cancel: Optional[c.CancelToken]):
        c._is(store, ArtifactStore, "store")
        self._layers, self._store = (old, new), store
        self._by_content = strategy in _BY_CONTENT
        self._cancel = cancel or c.CancelToken()
        self._limit = execution._budget(budget or c.ResourceBudget())[0].memory_bytes
        #: The columns with differences, of each run, in rows that the other one did not compare. ``None``: not known
        self.lost: Optional[Tuple[Set[str], Set[str]]] = None

    def compare(self, kind: str) -> DetailChange:
        try:
            return {"matching.missing": self._missing, "matching.extra": self._extra,
                    "content.differences": self._differences}[kind]()
        except _Unavailable as exc:
            return DetailChange(kind, reason=str(exc))
        except pl.exceptions.PolarsError:  # the detail is not what the result says
            return DetailChange(kind, reason="details_unavailable")

    # -- reading -----------------------------------------------------------------------------------
    def _layer(self, at: int, name: str) -> c.LayerResult:
        layer = self._layers[at].get(name)
        if layer is None or layer.coverage == "not_evaluated":
            raise _Unavailable("not_evaluated")
        if layer.coverage == "sampled":
            raise _Unavailable("sampled")
        return layer

    def _count(self, at: int, layer: str, names: Sequence[str]) -> int:
        """How many rows a detail should have, by the metrics of its layer."""
        found = {metric.id: metric.value for metric in self._layer(at, layer).metrics if metric.scope.column is None}
        values = [found.get(name) for name in names]
        if any(isinstance(value, bool) or not isinstance(value, int) for value in values):
            raise _Unavailable("not_evaluated")
        return sum(values)  # type: ignore[arg-type]

    def _batches(self, at: int, layer: str, kind: str, rows: int) -> Any:
        """The batches of a detail, or nothing when there were no rows to write."""
        if not rows:
            return
        ref = next((ref for ref in self._layer(at, layer).artifacts if ref.kind == kind), None)
        if ref is None:
            raise _Unavailable("details_unavailable")
        try:
            found = 0
            for batch in self._store.dataset(ref).iter_batches(None, _BATCH_ROWS):
                self._cancel.check()
                found += batch.num_rows
                yield pl.from_arrow(batch)
        except c.ValidationError as exc:
            if exc.code == "cancelled":
                raise
            raise _Unavailable("details_unavailable") from exc
        except OSError as exc:
            raise _Unavailable("details_unavailable") from exc
        if found != rows:
            raise _Unavailable("details_unavailable")

    def _held(self, frames: Any, empty: pl.DataFrame) -> pl.DataFrame:
        """All the batches together, when they fit."""
        kept, size = [], 0
        for frame in frames:
            kept.append(frame)
            size += int(frame.estimated_size())
            if self._limit is not None and size * _JOIN_FACTOR > self._limit:
                raise _Unavailable("resource_exhausted")
        return pl.concat(kept) if kept else empty

    # -- rows of the reference ---------------------------------------------------------------------
    def _rows(self, at: int, kind: str) -> pl.Series:
        """The numbers of the rows of the reference that have no pair (``missing``), or whose pair nobody can tell
        (``ambiguous``)."""
        name = "matching.missing" if kind == "missing" else "matching.ambiguous.reference"
        frames = self._batches(at, "matching", f"matching.{kind}", self._count(at, "matching", [name])
                               if kind == "missing" else self._count(at, "matching", [
                                   "matching.ambiguous.reference", "matching.ambiguous.working"]))
        chosen = (frame.select("reference_row") if kind == "missing" else frame.filter(
            pl.col("side") == "reference").select(reference_row="row") for frame in frames)
        empty = pl.DataFrame({"reference_row": []}, schema={"reference_row": pl.Int64})
        return self._held((frame.cast(pl.Int64) for frame in chosen), empty).to_series()

    def _missing(self) -> DetailChange:
        rows = [self._rows(at, "missing") for at in (0, 1)]
        gone = [one.filter(~one.is_in(other.implode())) for one, other in (rows, rows[::-1])]
        lost = [int(gone[at].is_in(self._rows(1 - at, "ambiguous").implode()).sum()) if len(gone[at]) else 0
                for at in (0, 1)]
        return DetailChange("matching.missing", len(gone[0]) - lost[0], len(gone[1]) - lost[1],
                            len(rows[0]) - len(gone[0]), None, sum(lost))

    def _extra(self) -> DetailChange:
        """The rows that the reference does not have are told apart by their key: with the same one they are the
        same. One that is gone may be there without its key, so as many as rows without it are not told as mended."""
        counts = [self._count(at, "matching", ["matching.extra"]) for at in (0, 1)]
        same = self._shared_extra(counts) if all(counts) else 0
        gone = [count - same for count in counts]
        lost = [min(gone[at], self._without_key(1 - at)) for at in (0, 1)]
        return DetailChange("matching.extra", gone[0] - lost[0], gone[1] - lost[1], same, None, sum(lost))

    def _without_key(self, at: int) -> int:
        value = next((metric.value for metric in self._layer(at, "matching").metrics
                      if metric.id == "matching.null_keys.working"), 0)
        return value if isinstance(value, int) else 0

    def _shared_extra(self, counts: Sequence[int]) -> int:
        """How many extra rows of both have the same key."""
        found = []
        for at in (0, 1):
            frames = (self._keys(frame) for frame in self._batches(at, "matching", "matching.extra", counts[at]))
            found.append(self._held(frames, pl.DataFrame()))
        if found[0].schema != found[1].schema:
            raise _Unavailable("different_types")
        keys = found[0].columns
        groups = [frame.group_by(keys).len(name) for frame, name in zip(found, ("old", "new"))]
        shared = groups[0].join(groups[1], on=keys, how="inner", nulls_equal=True)
        return int(shared.select(pl.min_horizontal("old", "new").sum()).item() or 0)

    @staticmethod
    def _keys(frame: pl.DataFrame) -> pl.DataFrame:
        names = [name for name in frame.columns if name.startswith("key.")]
        if not names:
            raise _Unavailable("no_stable_identity")
        return frame.select(names)

    # -- values ------------------------------------------------------------------------------------
    def _differences(self) -> DetailChange:
        """The values that are not the same, by their column and their row of the reference."""
        if self._by_content:
            raise _Unavailable("no_stable_identity")
        compared = [self._compared(at) for at in (0, 1)]
        counts = [self._count(at, "content", ["content.accepted", "content.rejected"]) for at in (0, 1)]
        codes: Dict[str, int] = {}
        schema = {"column": pl.Int32, "row": pl.Int64, "mark": pl.UInt64, "status": pl.String}
        found = [self._held((_marked(frame, codes) for frame in self._batches(
            at, "content", "content.differences", counts[at])), pl.DataFrame(schema=schema)) for at in (0, 1)]
        places = ["column", "row"]
        shared = found[0].join(found[1], on=places, how="inner")
        changed = int(((shared["mark"] != shared["mark_right"]) | (shared["status"] != shared["status_right"])).sum())
        names = {code: name for name, code in codes.items()}
        gone, lost = [], []
        for at in (0, 1):
            alone = found[at].join(found[1 - at], on=places, how="anti")
            gone.append(len(alone))
            if len(alone):
                known = [code for name, code in codes.items() if name in compared[1 - at]]
                unseen = [self._rows(1 - at, kind) for kind in ("missing", "ambiguous")]
                alone = alone.filter(~pl.col("column").is_in(known) | pl.col("row").is_in(
                    pl.concat(unseen).implode()))
            lost.append(alone)
        self.lost = tuple({names[code] for code in alone["column"].unique()} for alone in lost)  # type: ignore
        return DetailChange("content.differences", gone[0] - len(lost[0]), gone[1] - len(lost[1]), len(shared),
                            changed, len(lost[0]) + len(lost[1]))

    def _compared(self, at: int) -> Set[str]:
        """The columns whose values were compared one by one."""
        layer = self._layer(at, "content")
        return {metric.scope.column for metric in layer.metrics
                if metric.id == "content.rejected" and metric.scope.column is not None}


def _marked(frame: pl.DataFrame, codes: Dict[str, int]) -> pl.DataFrame:
    """A difference in a few bytes. The working value is only needed to know whether it is another one: a number is the
    same as 9, as 9.0 and as 9.00. Only numbers have a ``delta``."""
    for name in frame["column"].unique():
        codes.setdefault(name, len(codes))
    text = pl.col("working")
    number = text.str.replace(r"^(-?\d+)\.0*$", "${1}").str.replace(r"^(-?\d+\.\d*[1-9])0+$", "${1}")
    value = pl.when(pl.col("delta").is_null()).then(text).otherwise(pl.when(number == "-0").then(
        pl.lit("0")).otherwise(number))
    return frame.select(pl.col("column").replace_strict(codes, return_dtype=pl.Int32),
                        pl.col("reference_row").cast(pl.Int64).alias("row"),
                        value.hash(0).alias("mark"), pl.col("status").cast(pl.String))
