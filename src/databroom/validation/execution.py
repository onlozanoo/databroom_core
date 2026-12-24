"""Running the layers of a validation together: what will be done, with which resources, and the result.

:func:`plan_validation` says what a run would do and reads almost nothing; :func:`validate` does it. Each layer runs on
its own: one that fails, or that has nothing to compare, does not stop the others, and a technical failure is never told
as a difference. The plan is made with fixed rules (what was asked for, the types of the columns, the memory that is
free), so it can always be said why something was done that way.

Only one full run works at a time in each program: two of them would plan with the same memory. The others wait, and can
be cancelled meanwhile. Quick runs read no data and never wait.
"""

import platform
import threading
import time
import uuid
from contextlib import nullcontext
from dataclasses import dataclass, field, replace
from datetime import datetime, timezone
from importlib import metadata
from typing import Any, Callable, Dict, Iterator, List, Mapping, Optional, Sequence, Tuple

import polars as pl

from databroom.core.debug_logger import debug_log
from databroom.core.memory import available_memory
from databroom.validation import contracts as c
from databroom.validation.acceptance import AcceptanceResult, RuleOutcome, evaluate_acceptance
from databroom.validation.adapters import RowsDataset, check_file, sample_rows
from databroom.validation.content import compare_content
from databroom.validation.mapping import resolve_mapping
from databroom.validation.matching import Pair, _count, _key_pairs, match_records, matching_layer
from databroom.validation.partitioning import memory_needed, parts_for
from databroom.validation.profiling import compare_profiles, profile_dataset
from databroom.validation.schema import canonical_digest, dump_spec
from databroom.validation.structure import compare_structure, compare_types

#: The layers that a quick run works out: they need the schema and the number of rows, and no value.
QUICK_LAYERS = ("structure", "types")
#: What a run does with a layer: work it out; leave it out, because nobody asked for it or it is impossible; or leave it
#: for a full run.
ACTIONS = ("run", "exclude", "postpone")
BUDGET_ORIGINS = ("given", "available", "default")
#: The memory that a run plans with when hardly any is free, and when nobody can tell how much is.
LEAST_MEMORY = 64 * 1024 ** 2
UNKNOWN_MEMORY = 1024 ** 3
_COMPARED = tuple(name for name in c.LAYERS if name not in c.DESCRIPTIVE_LAYERS)
_PACKAGES = ("databroom", "pandas", "polars", "pyarrow", "numpy")
_SIDES = ("reference", "working")
#: Held by the full run that is working. The same thread can take it again: who is told of a run can start another.
_working = threading.RLock()


# ---------------------------------------------------------------------------
# The plan
# ---------------------------------------------------------------------------

@dataclass(frozen=True)
class LayerPlan(c._Contract):
    """What a run does with a layer (one of ``run``, ``exclude`` and ``postpone``), how (``strategy``) and why:
    ``reason`` is for programs and ``message`` for people."""

    layer_id: str
    action: str
    strategy: Optional[str] = None
    reason: str = "requested"
    message: str = "It was asked for"

    def _check(self) -> None:
        c._choice(self.layer_id, c.LAYERS, "layer_id")
        c._choice(self.action, ACTIONS, "action")
        c._maybe_text(self.strategy, "strategy")
        c._text(self.reason, "reason")
        c._text(self.message, "message")


@dataclass(frozen=True)
class ExecutionPlan(c._Contract):
    """What a run would do. ``engine`` says which one was asked for, at which level, and which ones are used;
    ``budget`` the memory and the disk that the run plans with, and where the first comes from; ``estimate`` how much
    there is to do. It is about the data and the memory of when it was made: a run makes its own."""

    mode: str
    steps: Tuple[LayerPlan, ...] = c._read(c._list_of(LayerPlan))
    engine: Mapping[str, Any] = field(default_factory=dict)
    budget: Mapping[str, Any] = field(default_factory=dict)
    estimate: Mapping[str, Any] = field(default_factory=dict)
    diagnostics: Tuple[c.Diagnostic, ...] = c._read(c._list_of(c.Diagnostic), default=())

    def _check(self) -> None:
        c._choice(self.mode, c.RUN_MODES, "mode")
        c._set(self, "steps", c._all(self.steps, LayerPlan, "steps"))
        c._unique([step.layer_id for step in self.steps], "The layer")
        for name in ("engine", "budget", "estimate"):
            c._set(self, name, c._json_object(getattr(self, name), name))
        c._set(self, "diagnostics", c._all(self.diagnostics, c.Diagnostic, "diagnostics"))


def budget_from_limits(limits: Any) -> c.ResourceBudget:
    """The budget of a run from the limits of the workflows (:class:`databroom.workflow.RunLimits`, or a dictionary with
    ``memory_mb`` and ``disk_mb``), so that both share them. There ``0`` is to keep nothing: a run takes then the least
    memory it can work with, and writes nothing."""
    if not isinstance(limits, Mapping) and not (hasattr(limits, "memory_mb") and hasattr(limits, "disk_mb")):
        raise c.ValidationError("invalid_spec", f"A {type(limits).__name__} is not the limits of a workflow")
    get = limits.get if isinstance(limits, Mapping) else lambda name: getattr(limits, name, None)
    found: Dict[str, Optional[int]] = {}
    for name, least in (("memory", LEAST_MEMORY), ("disk", 1)):
        megabytes = get(f"{name}_mb")
        if megabytes is not None and (isinstance(megabytes, bool) or not c._number(megabytes) or megabytes < 0):
            raise c.ValidationError("invalid_spec", f"'{name}_mb' must be a number, 0 or more", f"{name}_mb")
        found[f"{name}_bytes"] = None if megabytes is None else max(int(megabytes * 1024 ** 2), least)
    return c.ResourceBudget(**found)


def _budget(given: c.ResourceBudget) -> Tuple[c.ResourceBudget, str]:
    """What a run plans with: what it was given, when there is that much; without it, half of what is free."""
    free, asked = available_memory(), given.memory_bytes
    if free is None:
        return (given, "given") if asked is not None else (replace(given, memory_bytes=UNKNOWN_MEMORY), "default")
    if asked is not None and asked <= max(free, LEAST_MEMORY):
        return given, "given"
    return replace(given, memory_bytes=max(free if asked is not None else free // 2, LEAST_MEMORY)), "available"


def _engine(spec: c.ValidationSpec, handles: Sequence[c.DatasetHandle], context: c.ExecutionContext
            ) -> Tuple[Dict[str, Any], List[c.Diagnostic]]:
    """The closest setting wins: that of the specification, that of who runs it, and ``auto``. A dataset that is
    already open keeps its engine, because converting it could change what is validated; the values of both are compared
    in one form, whatever it is."""
    level, asked = next((found for found in (("specification", spec.engine), ("context", context.engine_preference))
                         if found[1] != "inherit"), ("default", "auto"))
    used = dict(zip(_SIDES, (handle.engine for handle in handles)))
    told = []
    if len(set(used.values())) > 1:
        told.append(c.Diagnostic("mixed_engines", "Each dataset has its engine. A column of floats of pandas has no "
                                 "other way to say that a value is missing than NaN; polars tells them apart", "info",
                                 used))
    told += [c.Diagnostic("engine_not_used", f"The dataset was opened with {engine}, and is validated as it is: open "
                          f"it with {asked} to use that engine", "info",
                          {"side": side, "engine": engine, "asked": asked})
             for side, engine in used.items() if asked not in ("auto", engine)]
    return {"requested": asked, "level": level, **used, "comparison": "polars"}, told


_NOT_REQUESTED = ("not_requested", "Nobody asked for this layer")
_POSTPONED = ("quick_run", "A quick run only looks at the schema and at the number of rows: a full one tells about "
                           "this")
_NO_COLUMNS = ("no_common_columns", "No column of the reference goes with one of the working data")


def _steps(spec: c.ValidationSpec, pairs: Sequence[Pair]) -> Iterator[LayerPlan]:
    strategy = spec.binding.matching.strategy
    sampled = spec.sample_config is not None
    how = {"structure": "schema", "types": "schema", "profile": "sample" if sampled else "whole",
           "matching": "in_memory", "content": "sample" if sampled else "whole"}
    if strategy in ("multiset", "group"):
        how["content"] = "counts"
    if strategy == "positional":
        how["matching"] = "row_numbers"
    for name in c.LAYERS:
        needed = name == "matching" and "content" in spec.layers
        if name not in spec.layers and not needed:
            yield LayerPlan(name, "exclude", None, *_NOT_REQUESTED)
        elif spec.mode == "quick" and name not in QUICK_LAYERS:
            if name in spec.layers:
                yield LayerPlan(name, "postpone", None, *_POSTPONED)
            else:
                yield LayerPlan(name, "exclude", None, *_NOT_REQUESTED)
        elif name in ("matching", "content") and strategy == "none":
            yield LayerPlan(name, "exclude", None, "no_matching", "The rows were not put together: nobody said how")
        elif not pairs and (name == "types" or name in ("matching", "content") and strategy == "multiset"):
            yield LayerPlan(name, "exclude", None, *_NO_COLUMNS)
        elif name not in spec.layers:
            yield LayerPlan(name, "run", how[name], "needed_by_content", "The values are compared row by row: this "
                                                                         "layer says which ones go together")
        else:
            yield LayerPlan(name, "run", how[name])


def plan_validation(reference: c.DatasetHandle, working: c.DatasetHandle, spec: c.ValidationSpec, *,
                    context: Optional[c.ExecutionContext] = None) -> ExecutionPlan:
    """What :func:`validate` would do with these datasets now. It looks at the schema, at the number of rows and, for a
    full run, at the first rows, to tell how much memory putting them together takes. A mapping with columns that are
    not there is refused (``invalid_mapping``), because every layer depends on it; a problem with the key is only
    told."""
    context = context or c.ExecutionContext()
    handles = (reference, working)
    pairs = resolve_mapping(reference, working, spec.binding.mapping)
    engine, diagnostics = _engine(spec, handles, context)
    budget, origin = _budget(context.budget)
    context = replace(context, budget=budget)
    steps = list(_steps(spec, pairs))
    known = [handle.row_count() for handle in handles]
    estimate: Dict[str, Any] = {"rows": {side: None if rows is None else int(rows) for side, rows in
                                         zip(_SIDES, known)}}
    at = next((at for at, step in enumerate(steps) if step.layer_id == "matching" and step.action == "run"), None)
    if at is not None:
        try:
            rows = [_count(handle, context) for handle in handles]
            columns = max(len(pairs) - len(spec.binding.matching.keys), 0)
            estimate = {"rows": dict(zip(_SIDES, rows)), "cells": min(rows) * columns}
            size = _matching_size(spec.binding.matching, handles, pairs, context)
            parts = parts_for(size, context)
            estimate.update(matching_bytes=int(size), partitions=parts if context.artifact_store is not None else 1)
        except c.ValidationError as exc:
            if exc.code == "cancelled":
                raise
            diagnostics.append(c.Diagnostic(exc.code, f"The rows cannot be put together: {exc.message}", "warning",
                                            {"layer": "matching"}))
        except Exception as exc:  # the run finds out, in its layer
            diagnostics.append(c.Diagnostic("not_estimated", "Nobody can tell how much memory putting the rows "
                                            f"together takes: {type(exc).__name__}: {exc}", "info",
                                            {"layer": "matching"}))
        else:
            if parts > 1 and context.artifact_store is not None:
                steps[at] = replace(steps[at], strategy="by_parts")
            elif parts > 1:
                diagnostics.append(c.Diagnostic(
                    "may_not_fit", "Putting the rows together is expected to need more memory than the run may use, "
                    "and it has no place on the disk to work by parts", "warning",
                    {"layer": "matching", "needed": int(size), "memory_bytes": budget.memory_bytes}))
    return ExecutionPlan(spec.mode, tuple(steps), engine, {
        "memory_bytes": budget.memory_bytes, "from": origin, "disk_bytes": budget.disk_bytes}, estimate,
        tuple(diagnostics))


def _matching_size(config: c.MatchingConfig, handles: Sequence[c.DatasetHandle], pairs: Sequence[Pair],
                   context: c.ExecutionContext) -> float:
    """The memory that putting the rows together is expected to take."""
    if config.strategy == "positional":
        return 0.0
    keys = _key_pairs(handles[0], handles[1], config.keys) if config.keys else []
    used: List[Pair] = list(keys)
    if config.strategy in ("multiset", "group"):
        used += [pair for pair in pairs if not any(pair[side].id == key[side].id for key in keys for side in (0, 1))]
    return memory_needed(handles[0], handles[1], used, context)


# ---------------------------------------------------------------------------
# The run
# ---------------------------------------------------------------------------

class _Run:
    """One run: what it was asked for, and what is known so far."""

    def __init__(self, reference: c.DatasetHandle, working: c.DatasetHandle, spec: c.ValidationSpec,
                 context: c.ExecutionContext, data_coverage: str = "full"):
        self.data_coverage = data_coverage
        self.handles, self.spec = (reference, working), spec
        self.run_id = context.run_id or uuid.uuid4().hex
        self._told = context.progress
        self._failure: Optional[BaseException] = None  # of who is told, or of who says whether to go on
        self.layer: Optional[str] = None
        self.context = replace(context, run_id=self.run_id, progress=self._reading,
                               cancel_token=c.CancelToken(self._given_up(context.cancel_token)))
        self.plan: Optional[ExecutionPlan] = None
        self.layers: Dict[str, c.LayerResult] = {}
        self.seconds: Dict[str, float] = {}
        self.cancelled = False
        self.revisions = c.Revisions(None, None)
        self.pairs: List[Pair] = []
        self._matching: Optional[c.MatchingResult] = None
        self.written: List[Any] = []  # the details of this run

    # -- who started it ----------------------------------------------------------------------------
    def _call(self, function: Callable[[], Any]) -> Any:
        """Call a function of who started the run. What it raises ends the run as it is, and is never taken for a
        failure of a layer. The details that it writes are not of this run."""
        self._raise_failure()
        store = self.context.artifact_store
        with nullcontext() if store is None else store._recording():
            try:
                return function()
            except BaseException as exc:
                self._failure = exc
                raise

    def _raise_failure(self) -> None:
        if self._failure is not None:
            raise self._failure

    def _given_up(self, token: c.CancelToken) -> Callable[[], bool]:
        def asked() -> bool:
            try:
                token.check()
            except c.ValidationError as exc:
                if exc.code == "cancelled":
                    return True
                raise
            return False
        return lambda: bool(self._call(asked))

    def tell(self, phase: str, **more: Any) -> None:
        told = self._told
        if told is not None:
            event = {"run_id": self.run_id, "binding_id": self.spec.binding.id, "mode": self.spec.mode, "phase": phase,
                     **more}
            self._call(lambda: told(event))

    def _reading(self, event: Mapping[str, Any]) -> None:
        """What a layer tells while it works. The matching reads for itself and the profile in the middle of a layer."""
        self.tell("reading", **{**event, "layer": self.layer})

    # -- the work ----------------------------------------------------------------------------------
    def start(self, revisions: Optional[c.Revisions]) -> None:
        """Know which states are compared, and what to do with them."""
        self.tell("planning")
        self.context.cancel_token.check()
        self.revisions = self._identified(revisions)
        self.plan = plan_validation(*self.handles, self.spec, context=self.context)
        self._raise_failure()
        self.pairs = resolve_mapping(*self.handles, self.spec.binding.mapping)
        self.context = replace(self.context, budget=c.ResourceBudget(
            self.plan.budget["memory_bytes"], self.plan.budget["disk_bytes"]))

    def _identified(self, given: Optional[c.Revisions]) -> c.Revisions:
        """The revisions of the data. Knowing that of a file is reading it whole: a quick run does it only when the
        state is pinned, and has to be that one."""
        for handle in self.handles:
            check_file(handle)
        found = []
        for side, handle in zip(_SIDES, self.handles):
            state = getattr(self.spec.binding, side)
            pinned = state.mode == "pinned"
            if given is not None:
                revision = getattr(given, side)
            else:
                try:
                    revision = handle.identity() if pinned or self.spec.mode == "full" else None
                except OSError as exc:
                    raise c.ValidationError("missing_state", f"The {side} data cannot be read: {exc}",
                                            f"binding.{side}") from exc
            if pinned and revision != state.revision:
                raise c.ValidationError("missing_state", f"The {side} state is pinned to the revision "
                                        f"'{state.revision}', and the data is "
                                        f"{'of another one' if revision else 'not known to be of it'}",
                                        f"binding.{side}")
            found.append(revision)
            self.context.cancel_token.check()
        return c.Revisions(*found)

    def work(self) -> None:
        """Every layer, in order. The first cancellation ends the run."""
        assert self.plan is not None
        steps = [step for step in self.plan.steps if step.action == "run"]
        for step in self.plan.steps:
            if step.action != "run":
                self.layers[step.layer_id] = c.LayerResult(
                    step.layer_id, "completed", "not_evaluated", excluded=step.action == "exclude",
                    diagnostics=(c.Diagnostic(step.reason, step.message),))
        for done, step in enumerate(steps):
            self.layer = step.layer_id
            self.tell("layer", layer=step.layer_id, done=done, total=len(steps))
            begun = time.perf_counter()
            self.layers[step.layer_id] = found = self._layer(step)
            self.seconds[step.layer_id] = round(time.perf_counter() - begun, 4)
            if found.execution == "cancelled":
                self.cancelled = True
                return

    def _layer(self, step: LayerPlan) -> c.LayerResult:
        """A layer, or why there is none. What it wrote before it stopped is deleted."""
        before = len(self.written)
        done = False
        try:
            found = self._tried(step)
            self._raise_failure()  # somebody took it for something else
            done = found.execution not in ("cancelled", "error")
            return found
        finally:
            if not done:
                self.forget(before)

    def forget(self, before: int = 0) -> None:
        """Delete the details that the run wrote after the first ones."""
        if self.written[before:]:
            self.context.artifact_store._drop(self.written[before:])
            del self.written[before:]

    def _tried(self, step: LayerPlan) -> c.LayerResult:
        work = {"structure": self._structure, "types": self._types, "profile": self._profile, "matching": self._match,
                "content": self._content}
        try:
            self.context.cancel_token.check()
            found: c.LayerResult = work[step.layer_id]()
            if step.reason != "requested":
                found = replace(found, diagnostics=(*found.diagnostics, c.Diagnostic(step.reason, step.message)))
            return found
        except c.ValidationError as exc:
            execution, code, message = "cancelled" if exc.code == "cancelled" else "error", exc.code, exc.message
        except MemoryError:
            execution, code, message = "error", "resource_exhausted", "The computer has no more memory to give"
        except (Exception, pl.exceptions.PanicException) as exc:
            debug_log(f"Layer '{step.layer_id}' failed: {type(exc).__name__}: {exc}", "VALIDATION")
            execution, code, message = "error", "unexpected_error", f"{type(exc).__name__}: {exc}"
        return c.LayerResult(step.layer_id, execution, "not_evaluated", diagnostics=(
            c.Diagnostic(code, message, "info" if execution == "cancelled" else "error"),))

    def _structure(self) -> c.LayerResult:
        return compare_structure(*self.handles, self.spec.binding.mapping, profile=self.spec.effective_profile)

    def _types(self) -> c.LayerResult:
        return compare_types(*self.handles, self.spec.binding.mapping, self.spec.effective_profile)

    def _profile(self) -> c.LayerResult:
        sample = self.spec.sample_config
        found, told = [], []
        for side, handle in zip(_SIDES, self.handles):
            if sample is not None:
                rows = _count(handle, self.context)
                handle = RowsDataset(handle, sample_rows(rows, sample))
                told.append(_sampled(sample, handle.row_count(), rows, "Only some rows were described", side=side))
            found.append(profile_dataset(handle, context=self.context))
        mapping = c.ColumnMap(tuple((one.id, other.id) for one, other in self.pairs))
        layer = compare_profiles(found[0], found[1], mapping)
        if sample is None:
            return layer
        return replace(layer, coverage="sampled", covered=(), diagnostics=(*layer.diagnostics, *told))

    def _match(self) -> c.LayerResult:
        self._matching = match_records(*self.handles, self.spec.binding.matching, self.spec.binding.mapping,
                                       context=self.context)
        return matching_layer(self._matching)

    def _content(self) -> c.LayerResult:
        if self._matching is None:
            return c.LayerResult("content", "pending", "not_evaluated", diagnostics=(c.Diagnostic(
                "matching_failed", "The rows could not be put together: there is nothing to compare one by one"),))
        return compare_content(*self.handles, self._matching, self.spec.binding.mapping, self.spec.effective_profile,
                               context=self.context, sample=self.spec.sample_config)

    # -- the result --------------------------------------------------------------------------------
    def result(self, started: datetime, begun: float) -> c.ValidationResult:
        layers = tuple(self.layers.get(name) or c.LayerResult(name, "pending", "not_evaluated") for name in c.LAYERS)
        if self.data_coverage != "full":
            layers = tuple(_of_some_rows(layer) for layer in layers)
        failed = any(layer.execution == "error" for layer in layers)
        execution = "cancelled" if self.cancelled else "error" if failed else "completed"
        coverage = _coverage(execution, layers)
        equivalence = _equivalence(coverage, layers)
        accepted = evaluate_acceptance(layers, self.spec.effective_profile)
        diagnostics = [] if self.plan is None else list(self.plan.diagnostics)
        if self.data_coverage != "full":
            accepted = _undecided(accepted)
            diagnostics.append(c.Diagnostic("sampled_data", "The data has only some rows of its source, and that may "
                                            "be why something is missing or different: compare all the rows to know",
                                            "warning"))
        diagnostics += accepted.diagnostics
        acceptance = accepted.status
        if acceptance == "passed" and coverage != "full":
            acceptance = "undetermined"
            diagnostics.append(c.Diagnostic("not_certified", "Every rule passes, but not all that was asked for was "
                                            "looked at", "warning"))
        described = [layer for layer in layers if layer.layer_id in c.DESCRIPTIVE_LAYERS]
        if execution == "completed" and coverage == "partial" and all(
                layer.coverage == "full" or layer.excluded for layer in layers if layer not in described):
            diagnostics.append(c.Diagnostic(
                "only_profile_partial", "All that compares the data was looked at whole, and the profile has metrics "
                "that could not be worked out: with more memory, or without that layer, the result can be certified"))
        specification = dump_spec(self.spec)
        sample = self.spec.sample_config
        provenance = {
            "mode": self.spec.mode, "specification": specification, "data_coverage": self.data_coverage,
            "versions": package_versions(),
            "platform": platform.platform(),
            "engine": {} if self.plan is None else self.plan.engine,
            "budget": {} if self.plan is None else self.plan.budget,
            "estimate": {} if self.plan is None else self.plan.estimate,
            "steps": [] if self.plan is None else [step.to_dict() for step in self.plan.steps],
            "sample": None if sample is None else {
                "rows": sample.rows, "take": sample.take, "seed": sample.seed,
                "layers": [layer.layer_id for layer in layers if layer.coverage == "sampled"]},
            "acceptance": accepted.to_dict(),
            "started_at": _iso(started), "finished_at": _iso(datetime.now(timezone.utc)),
            "seconds": {**self.seconds, "total": round(time.perf_counter() - begun, 4)}}
        return c.ValidationResult(self.run_id, self.spec.binding.id, canonical_digest(specification), execution,
                                  coverage, self.revisions, equivalence, acceptance, layers, provenance,
                                  tuple(diagnostics))


def _version(package: str) -> Optional[str]:
    try:
        return metadata.version(package)
    except metadata.PackageNotFoundError:  # it runs from its source, without being installed
        return None


def package_versions() -> Dict[str, Optional[str]]:
    """The versions that a result was made with."""
    return {**{name: _version(name) for name in _PACKAGES}, "python": platform.python_version()}


def _of_some_rows(layer: c.LayerResult) -> c.LayerResult:
    """What a layer says when the data was only some rows. A step can make rows, columns and types out of them, so
    neither what is the same nor what is different is for certain."""
    return replace(layer, coverage="sampled" if layer.coverage == "full" else layer.coverage, covered=(),
                   equivalence="undetermined")


def _undecided(accepted: AcceptanceResult) -> AcceptanceResult:
    """No rule is decided by some rows."""
    outcomes = tuple(one if one.status == "undetermined" else RuleOutcome(one.rule, "undetermined", one.value,
                                                                          "coverage") for one in accepted.outcomes)
    return AcceptanceResult("undetermined", outcomes, accepted.diagnostics)


def _iso(moment: datetime) -> str:
    return moment.isoformat(timespec="milliseconds").replace("+00:00", "Z")


def _sampled(sample: c.SampleConfig, rows: Optional[int], total: int, message: str, **more: Any) -> c.Diagnostic:
    return c.Diagnostic("sampled", message, "info", {"rows": rows, "of": total, "take": sample.take,
                                                     "seed": sample.seed, **more})


def _coverage(execution: str, layers: Sequence[c.LayerResult]) -> str:
    asked = {layer.coverage for layer in layers if not layer.excluded}
    if asked <= {"not_evaluated"}:
        return "not_evaluated"
    if execution == "completed" and asked == {"full"}:
        return "full"
    return "sampled" if execution == "completed" and asked <= {"full", "sampled"} else "partial"


def _equivalence(coverage: str, layers: Sequence[c.LayerResult]) -> str:
    """A difference is real whatever else happened. Nothing else is said unless all of it was compared."""
    found = [layer.equivalence for layer in layers if layer.layer_id in _COMPARED]
    if "rejected" in found:
        return "rejected"
    if coverage != "full" or "undetermined" in found:
        return "undetermined"
    return "accepted" if "accepted" in found else "exact"


def _wait_for_turn(run: _Run) -> None:
    """Take the turn of the full runs, however long the one that has it takes."""
    if _working.acquire(blocking=False):
        return
    run.tell("waiting")
    while not _working.acquire(timeout=0.1):
        run.context.cancel_token.check()


def _take_turn_and_work(run: _Run, revisions: Optional[c.Revisions]) -> None:
    held = False
    try:
        if run.spec.mode == "full":
            _wait_for_turn(run)
            held = True
        run.start(revisions)
        run.work()
    except c.ValidationError as exc:
        if exc.code != "cancelled":
            raise
        run.cancelled = True
    finally:
        if held:
            _working.release()


def validate(reference: c.DatasetHandle, working: c.DatasetHandle, spec: c.ValidationSpec, *,
             context: Optional[c.ExecutionContext] = None, revisions: Optional[c.Revisions] = None,
             data_coverage: str = "full") -> c.ValidationResult:
    """Compare ``working`` with ``reference`` as ``spec`` says, and tell what was found, layer by layer.

    A ``quick`` run looks at the structure and the types, without reading data; the layers it leaves for later make it
    ``partial``. A ``full`` run looks at every row for each layer of the specification, or at some of them with a
    ``sample_config``, that never certifies anything. The rows of a sample are chosen among those that go together, so
    it does not take a row for missing because it is not in the sample.

    What cannot be done is told in its layer (``execution`` ``error``, with a diagnostic) and the others go on: the run
    is then an ``error``, and what they found is there. Cancelling gives a result too, with the layers that ended. It
    raises :class:`ValidationError` only when there is nothing to run: a mapping with columns that do not exist, a
    file that is not the one that was opened, or a pinned state that is not the one of the data.

    The ``context`` has the budget (without one, half of the memory that is free), the store for the details and for
    what does not fit in memory, how to cancel, and ``progress``: a function that takes ``{"run_id", "binding_id",
    "mode", "phase", ...}``. The phases are ``waiting`` (another full run is working), ``planning``, ``layer`` (with
    ``layer``, ``done``, ``total``), ``reading`` and ``finished``. ``revisions`` are those of the data when who asks
    knows them; otherwise, for a full run, the identity of each dataset. ``data_coverage`` is ``sampled`` when one
    of the datasets has only some rows of its source: then nothing is certified, nor rejected.
    """
    c._is(spec, c.ValidationSpec, "spec")
    for side, handle in zip(_SIDES, (reference, working)):
        if not isinstance(handle, c.DatasetHandle):
            raise c.ValidationError("invalid_spec", f"The {side} must be a dataset: open it with 'open_dataset'", side)
    if revisions is not None:
        c._is(revisions, c.Revisions, "revisions")
    c._choice(data_coverage, ("full", "sampled"), "data_coverage")
    run = _Run(reference, working, spec, context or c.ExecutionContext(), data_coverage)
    store = run.context.artifact_store
    started, begun = datetime.now(timezone.utc), time.perf_counter()
    with nullcontext(run.written) if store is None else store._recording() as run.written:
        try:
            with nullcontext() if store is None else store.running(run.run_id):
                _take_turn_and_work(run, revisions)
                result = run.result(started, begun)
            run.tell("finished", execution=result.execution)
        except BaseException:
            run.forget()  # no result has them
            raise
    return result
