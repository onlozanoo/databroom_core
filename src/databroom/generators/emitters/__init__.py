# databroom/generators/emitters/__init__.py
"""
Code emitters: one module per target language.

The generator turns history records into :class:`Step` objects (parameters
with defaults filled in, schema before/after the step) and hands them to the
emitter of the target language. Presets and the original composite
operations are *lowered* first into base operations (:func:`lower`), so each
emitter only implements base operations and every language stays consistent
with the engine.

An emitter returns code for a step or raises :class:`Unsupported` with the
reason. Untranslatable steps never produce silently different code: by
default generation fails with :class:`UntranslatableStepError`; with
``strict=False`` the script contains an explicit stop at that step.
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from typing import Any, Callable, Dict, List, Mapping, Optional, Tuple

from databroom.core import custom, macros, registry
from databroom.core.pipeline_io import step_comment


class Unsupported(Exception):
    """A step (or one of its parameters) cannot be translated faithfully."""

    def __init__(self, reason: str):
        super().__init__(reason)
        self.reason = reason


class UntranslatableStepError(ValueError):
    """Raised by strict generation when some steps cannot be translated."""

    def __init__(self, language: str, problems: List[Tuple[int, str, str]]):
        self.language = language
        self.problems = problems
        details = "; ".join(f"step {i} {name}: {reason}" if i else f"{name}: {reason}" for i, name, reason in problems)
        super().__init__(f"Cannot generate faithful {language} code - {details}")


@dataclass
class Step:
    """One operation to emit."""

    index: int                      # 1-based position in the pipeline
    function: str
    params: Dict[str, Any]          # all parameters, defaults filled in
    given: Dict[str, Any]           # parameters as recorded (non-default subset)
    columns_before: Optional[List[str]] = None
    dtypes_before: Optional[List[str]] = None
    columns_after: Optional[List[str]] = None
    dtypes_after: Optional[List[str]] = None
    output: Optional[str] = None    # store result as dataset instead of replacing df
    origin: Optional[str] = None    # preset / composite this step was lowered from
    resolved: Optional[Dict[str, Any]] = None  # data-dependent details recorded at execution
    label: Optional[str] = None     # how the step is called in comments and messages (own functions, macros)
    summary: Optional[str] = None   # its description, when it is not the operation's
    comment: Optional[str] = None   # what the user wrote about it (Markdown); see comment_lines

    @property
    def shown(self) -> str:
        """Name of the step in comments and messages."""
        return self.label or self.origin or self.function

    @property
    def heading(self) -> str:
        """The name, plus the operation when the name does not say it."""
        return self.shown if self.shown == self.function else f"{self.shown} ({self.function})"

    def schema_before(self) -> List[str]:
        if self.columns_before is None:
            raise Unsupported("the column schema is unknown (re-run the pipeline to record it)")
        return list(self.columns_before)

    def schema_after(self) -> List[str]:
        if self.columns_after is None:
            raise Unsupported("the column schema is unknown (re-run the pipeline to record it)")
        return list(self.columns_after)

    def dtype_before(self, column: str) -> Optional[str]:
        if self.columns_before is None or self.dtypes_before is None:
            return None
        try:
            return self.dtypes_before[self.columns_before.index(column)]
        except ValueError:
            return None


#: Characters that may not be in a script: control characters (a null byte is a syntax error in Python) and halves
#: of surrogate pairs, which cannot be written as UTF-8. Tabs and line breaks are not among them.
_NOT_TEXT = re.compile("[\x00-\x08\x0e-\x1b\x1f\x7f\ud800-\udfff]")


def comment_text(record: Mapping[str, Any]) -> Optional[str]:
    """The comment of a history record as it can be written in a script or a notebook (``None``: it has none)."""
    comment = step_comment(record)
    lines = _NOT_TEXT.sub("", comment).splitlines() if comment else []
    while lines and not lines[0].strip():
        lines.pop(0)
    while lines and not lines[-1].strip():
        lines.pop()
    return "\n".join(lines) or None


def comment_lines(step: Step, mark: str = "#") -> List[str]:
    """The step's comment as comment lines of a script: every line starts with ``mark``, so none of it can run."""
    if not step.comment:
        return []
    return [f"{mark} {line}".rstrip() for line in step.comment.split("\n")]


# ---------------------------------------------------------------------------
# History -> steps
# ---------------------------------------------------------------------------

def steps_from_history(history: List[Dict[str, Any]]) -> List[Step]:
    steps = []
    index = 0
    for record in history:
        name = record.get("function")
        if not name:
            continue
        index += 1
        if name == macros.OPERATION:
            parts = _macro_steps(record, index)
            parts[0].comment = comment_text(record)
            steps.extend(parts)
            continue
        step = _step(record, index)
        step.comment = comment_text(record)
        if name == custom.OPERATION:
            step.label = step.params["name"]
            step.summary = _function_title(step)
        steps.append(step)
    return steps


def _step(record: Dict[str, Any], index: int) -> Step:
    spec = registry.get(record["function"])
    given = spec.bind(list(record.get("args") or []), dict(record.get("kwargs") or {}))
    params = {**spec.defaults(), **given}
    output = params.pop("output", None) if spec.supports_output else None
    given.pop("output", None)
    return Step(
        index=index,
        function=spec.name,
        params=params,
        given=given,
        columns_before=_maybe_list(record.get("columns_before")),
        dtypes_before=_maybe_list(record.get("dtypes_before")),
        columns_after=_maybe_list(record.get("columns_after")),
        dtypes_after=_maybe_list(record.get("dtypes_after")),
        output=output,
        resolved=record.get("resolved"),
    )


def _macro_steps(record: Dict[str, Any], index: int) -> List[Step]:
    """The steps of a macro, as if each one had been applied (all of them keep the macro's position)."""
    params = registry.get(macros.OPERATION).bind(list(record.get("args") or []), dict(record.get("kwargs") or {}))
    macro = macros.read_macro(params["definition"])
    records = (record.get("resolved") or {}).get("records")
    if not records:  # a pipeline that has not run: without the columns of each step
        records = [{"function": function, "kwargs": kwargs} for function, kwargs in macro.expand(params.get("params"))]
        records[0].update({key: record[key] for key in ("columns_before", "dtypes_before") if key in record})
        records[-1].update({key: record[key] for key in ("columns_after", "dtypes_after") if key in record})
    steps = [_step(item, index) for item in records]
    for step in steps:
        step.label, step.summary = f"macro {macro.name}", macro.title
    return steps


def _function_title(step: Step) -> Optional[str]:
    try:
        return custom.read_definition(step.params["source"], step.params["name"]).title
    except custom.DefinitionError:
        return None


def _maybe_list(value):
    return list(value) if value is not None else None


# ---------------------------------------------------------------------------
# Lowering: presets and original composite operations -> base operations
# ---------------------------------------------------------------------------

def _legacy_lowering(name: str, p: Dict[str, Any]) -> Optional[List[Tuple[str, Dict[str, Any]]]]:
    """Expansion of the original composite operations (mirrors cleaning_ops)."""
    if name == "clean_all":
        threshold = p.get("empty_threshold", 0.9)
        return [("clean_columns", {"remove_empty": True, "empty_threshold": threshold,
                                   "snake_case": True, "remove_accents": True}),
                ("clean_rows", {"remove_empty": True, "clean_text": True,
                                "remove_accents": True, "snakecase": True, "empty_threshold": threshold})]
    if name == "standardize_column_names":
        return [("clean_columns", {"remove_empty": False, "empty_threshold": 0.9,
                                   "snake_case": True, "remove_accents": False})]
    if name == "normalize_column_names":
        return [("clean_columns", {"remove_empty": False, "empty_threshold": 0.9,
                                   "snake_case": False, "remove_accents": True})]
    if name == "normalize_values":
        return [("clean_rows", {"remove_empty": False, "clean_text": True,
                                "remove_accents": True, "snakecase": False})]
    if name == "standardize_values":
        if p.get("columns"):
            cols = p["columns"]
            if isinstance(cols, str):
                cols = [c.strip() for c in cols.split(",") if c.strip()]
            return [("remove_empty_rows", {"threshold": 0.9}),
                    ("_clean_text_values", {"remove_accents": True, "snakecase": True,
                                            "columns": list(cols)})]
        return [("clean_rows", {"remove_empty": True, "clean_text": True,
                                "remove_accents": True, "snakecase": True})]
    if name == "clean_columns":
        steps = []
        if p.get("remove_empty", True):
            steps.append(("remove_empty_cols", {"threshold": p.get("empty_threshold", 0.9)}))
        if p.get("remove_accents", True) or p.get("snake_case", True):
            steps.append(("_transform_column_names", {"remove_accents": p.get("remove_accents", True),
                                                      "snake_case": p.get("snake_case", True)}))
        return steps
    if name == "clean_rows":
        steps = []
        if p.get("remove_empty", True):
            steps.append(("remove_empty_rows", {"threshold": p.get("empty_threshold", 0.9)}))
        if p.get("clean_text", True) and (p.get("remove_accents", True) or p.get("snakecase", True)):
            steps.append(("_clean_text_values", {"remove_accents": p.get("remove_accents", True),
                                                 "snakecase": p.get("snakecase", True),
                                                 "columns": None}))
        return steps
    return None


def lower(steps: List[Step]) -> List[Step]:
    """Expand presets and composite operations into base operations."""
    result: List[Step] = []
    for step in steps:
        result.extend(_lower_step(step, step.function))
    return result


def _lower_step(step: Step, origin: str) -> List[Step]:
    expansion = _legacy_lowering(step.function, step.params)
    if expansion is None and not step.function.startswith("_"):
        spec = registry.get(step.function)
        if spec.is_preset:
            expansion = spec.expand(dict(step.params))
    if expansion is None:
        return [step]

    lowered: List[Step] = []
    columns = step.columns_before
    dtypes = step.dtypes_before
    for i, (name, params) in enumerate(expansion):
        if not name.startswith("_"):
            spec = registry.get(name)
            params = {**spec.defaults(), **params}
        last = i == len(expansion) - 1
        sub = Step(
            index=step.index,
            function=name,
            params=dict(params),
            given=dict(params),
            # Intermediate schemas are unknown; emitters that need them say so
            columns_before=columns,
            dtypes_before=dtypes,
            columns_after=step.columns_after if last else None,
            dtypes_after=step.dtypes_after if last else None,
            output=step.output if last else None,
            origin=step.origin or origin,
            label=step.label,
            summary=step.summary,
            comment=step.comment if i == 0 else None,
        )
        lowered.extend(_lower_step(sub, origin))
        columns = None
        dtypes = None
    return lowered


# ---------------------------------------------------------------------------
# Emitter base
# ---------------------------------------------------------------------------

Handler = Callable[[Step, "EmitState"], Any]


@dataclass
class EmitState:
    """Mutable state shared while emitting one script."""

    language: str
    datasets: Dict[str, Dict[str, Any]] = field(default_factory=dict)
    helpers: List[str] = field(default_factory=list)   # names of prelude helpers needed
    libraries: List[str] = field(default_factory=list)
    data: Dict[str, Any] = field(default_factory=dict)  # emitter-specific scratch space
    tables: Dict[str, str] = field(default_factory=dict)  # named dataset -> what the script calls it, if not the usual

    def dataset(self, alias: str, usual: str) -> str:
        """How the script refers to a named dataset: ``usual``, unless it is somewhere else (the code of a workflow,
        where each table has a variable of its own)."""
        return self.tables.get(alias, usual)

    def need(self, helper: str) -> None:
        if helper not in self.helpers:
            self.helpers.append(helper)

    def library(self, name: str) -> None:
        if name not in self.libraries:
            self.libraries.append(name)


class Emitter:
    """Registry of per-operation handlers for one language."""

    def __init__(self, language: str, lowers: bool = True):
        self.language = language
        self.lowers = lowers
        self.handlers: Dict[str, Handler] = {}
        self.refused: set = set()  # operations whose handler only explains why the language has no translation
        self.after: Optional[Callable[[Step, "EmitState", List[str]], List[str]]] = None  # lines after each step

    def handles(self, *names: str):
        def decorator(func: Handler) -> Handler:
            for name in names:
                self.handlers[name] = func
            return func
        return decorator

    def supports(self, name: str) -> bool:
        return name in self.handlers

    def emit(self, step: Step, state: EmitState):
        handler = self.handlers.get(step.function)
        if handler is None:
            raise Unsupported(f"no {self.language} translation for '{step.function}'")
        lines = handler(step, state)
        return self.after(step, state, lines) if self.after is not None else lines


def get_emitter(language: str):
    """Return the module implementing ``language`` ('broom', 'pandas', 'polars', 'r', 'tsql')."""
    from importlib import import_module
    return import_module(f"databroom.generators.emitters.{language}")
