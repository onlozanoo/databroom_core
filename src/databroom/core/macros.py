# databroom/core/macros.py
"""
Macros: several steps saved as one operation, without any code.

A macro is a JSON document with the steps and the fields it asks for::

    {
      "format": "databroom-macro", "version": 1,
      "name": "clean_names", "title": "Clean names", "description": "",
      "steps": [{"function": "remove_empty_rows", "kwargs": {"threshold": 0.9}},
                {"function": "filter_rows", "kwargs": {"where": "amount > 0"}}],
      "fields": [{"name": "condition", "label": "Condition", "default": "amount > 0",
                  "targets": [{"step": 1, "param": "where"}]}]
    }

A field gives its value to one or several parameters of the steps (the same
column used by three steps is asked once). A field without ``default`` is
required; everything that is not a field keeps the value written in the steps.

In a pipeline, a macro is one step of the ``macro`` operation, which carries
the document (``{"definition", "params"}``). It only uses operations of the
registry, so running it needs no permission and it can be translated to every
language: the generated code is the one of its steps.

Not every step can be part of a macro, see :func:`step_problem`.
"""

from __future__ import annotations

import copy
from dataclasses import dataclass, field, replace
from typing import Any, Dict, Iterable, List, Mapping, Optional, Tuple

from databroom.core import registry
from databroom.core.registry import REQUIRED, OperationError, Param

#: The operation that runs a macro.
OPERATION = "macro"
FORMAT_NAME = "databroom-macro"
FORMAT_VERSION = 1

_COLUMN_KINDS = ("column", "columns", "new_column")
#: The original operations describe every text parameter as "str"; these are column names.
_LEGACY_KINDS = {("rename_column", "old"): "column", ("rename_column", "new"): "new_column"}


class MacroError(OperationError):
    """The document is not a usable macro."""


#: Why a step cannot be part of a macro (see :func:`step_problem`).
PROBLEMS = {
    "unknown": "the operation is not available",
    "own": "it is a user's own operation",
    "cells": "it changes cells or rows by their position, which only makes sense in the data where they were chosen",
    "datasets": "it uses another dataset",
    "output": "it stores its result as another dataset",
}


def step_problem(step: Mapping[str, Any]) -> Optional[str]:
    """Why ``step`` cannot be part of a macro: a key of :data:`PROBLEMS`, or ``None`` when it can."""
    function = step.get("function")
    if not isinstance(function, str) or not registry.exists(function):
        return "unknown"
    spec = registry.get(function)
    if spec.internal:
        return "own"
    if spec.name in ("edit_cells", "remove_rows"):
        return "cells"
    try:
        params = spec.bind(list(step.get("args") or []), dict(step.get("kwargs") or {}))
        refs = spec.dataset_refs(params) if spec.dataset_refs is not None else []
    except Exception:  # its parameters are not valid: running it will say why
        params, refs = dict(step.get("kwargs") or {}), []
    if spec.dataset_params() or refs:
        return "datasets"
    if spec.supports_output and params.get("output"):
        return "output"
    return None


@dataclass
class MacroDefinition:
    """A macro document, checked."""

    name: str
    title: str
    description: str
    steps: List[Tuple[str, Dict[str, Any]]]
    params: List[Param]                                  # one per field, in order
    targets: Dict[str, List[Tuple[int, str]]]            # field -> [(step, parameter)]
    document: Dict[str, Any] = field(default_factory=dict)  # only the known keys, as it is kept

    @property
    def row_local(self) -> bool:
        """Whether every step of the macro works row by row (see ``OperationSpec.row_local``)."""
        return all(registry.get(function).row_local for function, _ in self.steps)

    def spec(self) -> registry.OperationSpec:
        """The macro as an operation (not registered), to check its parameters like any other's."""
        def impl(df, **values):
            return registry.run_expansion(df, self.expand(values))

        return registry.OperationSpec(name=self.name, func=impl, impl=impl, category="transformation",
                                      params=self.params, summary=self.title, row_local=self.row_local,
                                      expand=self.expand)

    def describe(self) -> Dict[str, Any]:
        """Serializable description, like the one of the other operations, plus its texts and steps."""
        return {**self.spec().describe(), "title": self.title, "description": self.description,
                "steps": [{"function": function, "kwargs": copy.deepcopy(kwargs)} for function, kwargs in self.steps]}

    def expand(self, values: Optional[Mapping[str, Any]] = None) -> List[Tuple[str, Dict[str, Any]]]:
        """The macro's steps with the values of its fields in place."""
        values = dict(values or {})
        steps = [(function, copy.deepcopy(kwargs)) for function, kwargs in self.steps]
        for param in self.params:
            if param.name in values:
                value = values[param.name]
            elif not param.required:
                value = param.default
            else:
                raise MacroError(f"Missing required parameter '{param.name}' for {self.name}")
            for index, target in self.targets[param.name]:
                function, kwargs = steps[index]
                single = param.kind != "columns" and _param(function, target).kind == "columns"
                kwargs[target] = [value] if single and value is not None else copy.deepcopy(value)
        return steps


def _param(function: str, name: str) -> Param:
    """A parameter of an operation, as the fields of a macro see it."""
    param = registry.get(function).param(name)
    kind = _LEGACY_KINDS.get((function, name))
    return param if kind is None else replace(param, kind=kind)


def _text(document: Mapping[str, Any], key: str, default: str = "") -> str:
    value = document.get(key)
    if value is None:
        return default
    if not isinstance(value, str):
        raise MacroError(f"'{key}' must be text")
    return value.strip() or default


def _merged_kind(name: str, targets: List[Param]) -> str:
    kinds = [param.kind for param in targets]
    if len(set(kinds)) == 1:
        if kinds[0] == "choice" and len({tuple(param.choices) for param in targets}) > 1:
            raise MacroError(f"the field '{name}' is used by parameters with different options")
        return kinds[0]
    if all(kind in _COLUMN_KINDS for kind in kinds):
        return next(kind for kind in kinds if kind != "columns")  # one column, also where a list is expected
    raise MacroError(f"the field '{name}' is used by parameters of different types: {sorted(set(kinds))}")


def read_macro(document: Any) -> MacroDefinition:
    """
    Check a macro document and read it. Nothing runs.

    Raises:
        MacroError: it is not a macro, was written by a newer version or has a
            step or a field that cannot be used.
    """
    if not isinstance(document, Mapping) or document.get("format", FORMAT_NAME) != FORMAT_NAME:
        raise MacroError("this is not a Databroom macro")
    version = document.get("version", FORMAT_VERSION)
    if isinstance(version, bool) or not isinstance(version, int) or version > FORMAT_VERSION:
        raise MacroError(f"the macro was made by a newer version of Databroom (format {version!r})")
    name = _text(document, "name")
    if not registry.valid_alias(name):
        raise MacroError("the macro needs a 'name' with letters, digits and '_'")

    steps: List[Tuple[str, Dict[str, Any]]] = []
    given = document.get("steps")
    if not isinstance(given, list) or not given:
        raise MacroError("the macro has no steps")
    for index, step in enumerate(given):
        if not isinstance(step, Mapping):
            raise MacroError(f"step {index + 1} of the macro is not valid")
        problem = step_problem(step)
        if problem is not None:
            raise MacroError(f"step {index + 1} ({step.get('function')}) cannot be part of a macro: "
                             f"{PROBLEMS[problem]}")
        spec = registry.get(step["function"])
        kwargs = spec.bind(list(step.get("args") or []), dict(step.get("kwargs") or {}))
        steps.append((spec.name, copy.deepcopy(kwargs)))

    params: List[Param] = []
    targets: Dict[str, List[Tuple[int, str]]] = {}
    used = set()
    fields = document.get("fields") or []
    if not isinstance(fields, list):
        raise MacroError("'fields' must be a list")
    kept = []
    for entry in fields:
        entry_name = entry.get("name") if isinstance(entry, Mapping) else None
        if not isinstance(entry_name, str) or not entry_name or entry_name in targets:
            raise MacroError("every field of the macro needs a different 'name'")
        places = []
        for target in entry.get("targets") or []:
            target = target if isinstance(target, Mapping) else {}
            number, parameter = target.get("step"), target.get("param")
            if not isinstance(number, int) or isinstance(number, bool) or not 0 <= number < len(steps) \
                    or parameter not in registry.get(steps[number][0]).param_names or parameter == "output":
                raise MacroError(f"the field '{entry_name}' points to a parameter that does not exist")
            if (number, parameter) in used:
                raise MacroError(f"two fields give a value to the same parameter ('{parameter}' of step {number + 1})")
            used.add((number, parameter))
            places.append((number, parameter))
        if not places:
            raise MacroError(f"the field '{entry_name}' is not used by any step")
        sources = [_param(steps[index][0], target) for index, target in places]
        label = _text(entry, "label", entry_name)
        lows = [p.min for p in sources if p.min is not None]
        highs = [p.max for p in sources if p.max is not None]
        param = Param(
            entry_name, _merged_kind(entry_name, sources), default=entry.get("default", REQUIRED),
            help=sources[0].help, choices=tuple(sources[0].choices), nullable=all(p.nullable for p in sources),
            min=max(lows) if lows else None, max=min(highs) if highs else None,
            # a later step may use a column that the macro itself creates
            must_exist=places[0][0] == 0 and sources[0].must_exist,
            ui={**sources[0].ui, "label": label},
        )
        if not param.required and param.default is not None:
            try:
                param.default = registry._normalize_kind(param, registry._to_plain(param.default), None, None)
            except (ValueError, TypeError) as exc:
                raise MacroError(f"the default value of the field '{entry_name}' is not valid: {exc}") from None
        elif not param.required and not all(p.nullable for p in sources):
            raise MacroError(f"the field '{entry_name}' cannot be empty by default")
        params.append(param)
        targets[entry_name] = places
        kept.append({"name": entry_name, "label": label,
                     **({} if param.required else {"default": param.default}),
                     "targets": [{"step": index, "param": target} for index, target in places]})

    title = _text(document, "title", name.replace("_", " ").capitalize())
    description = _text(document, "description")
    clean = {"format": FORMAT_NAME, "version": FORMAT_VERSION, "name": name, "title": title,
             "description": description,
             "steps": [{"function": function, "kwargs": copy.deepcopy(kwargs)} for function, kwargs in steps],
             "fields": kept}
    registry._ensure_serializable(name, clean)
    return MacroDefinition(name=name, title=title, description=description, steps=steps, params=params,
                           targets=targets, document=clean)


def propose_fields(steps: Iterable[Mapping[str, Any]]) -> List[Dict[str, Any]]:
    """
    The fields a macro made of ``steps`` could ask for, in order:
    ``[{"name", "kind", "value", "ask", "targets": [{"step", "param"}]}]``.

    Parameters that hold the same column are one field. ``value`` is what the
    steps have now (the default of a parameter that was not given) and ``ask``
    is the advice: columns usually change from one table to another, the rest
    usually does not.
    """
    proposals: List[Dict[str, Any]] = []
    columns: Dict[str, Dict[str, Any]] = {}
    taken = set()
    for index, step in enumerate(steps):
        spec = registry.get(step["function"])
        given = spec.bind(list(step.get("args") or []), dict(step.get("kwargs") or {}))
        for param in (_param(spec.name, name) for name in spec.param_names):
            if param.name == "output" or param.kind in ("dataset", "datasets"):
                continue
            value = given.get(param.name, None if param.required else param.default)
            target = {"step": index, "param": param.name}
            is_column = param.kind in _COLUMN_KINDS and bool(value)
            key = repr([value] if isinstance(value, str) else list(value)) if is_column else ""
            same = columns.get(key) if is_column else None
            if same is not None:
                same["targets"].append(target)
                if same["kind"] == "columns" and param.kind != "columns":
                    same.update(kind=param.kind, value=value)
                continue
            name, number = param.name, 2
            while name in taken:
                name, number = f"{param.name}_{number}", number + 1
            taken.add(name)
            proposal = {"name": name, "kind": param.kind, "value": copy.deepcopy(value), "ask": is_column,
                        "targets": [target]}
            proposals.append(proposal)
            if is_column:
                columns[key] = proposal
    return proposals


def prepare_step(df, params: Dict[str, Any]) -> Dict[str, Any]:
    """Check a ``macro`` step before running anything."""
    definition = read_macro(params["definition"])
    values = definition.spec().normalize(df, (), dict(params.get("params") or {}))
    return {"definition": definition.document, "params": values}


def run_recorded(df, definition: Mapping[str, Any], params: Optional[Mapping[str, Any]] = None):
    """(result, history details): runs a macro and keeps the record of each of its steps, so the generated code
    knows their columns."""
    from databroom.core.pipeline import CleaningPipeline

    records = []
    macro = read_macro(definition)
    for index, (function, kwargs) in enumerate(macro.expand(params)):
        pipeline = CleaningPipeline(df)
        try:
            df = pipeline.execute_operation(function, **kwargs)
        except Exception as exc:
            raise MacroError(f"step {index + 1} of the macro ({function}): {exc}") from exc
        records.append(pipeline.history_list[-1])
    return df, {"records": records}


__all__ = ["OPERATION", "FORMAT_NAME", "FORMAT_VERSION", "PROBLEMS", "MacroError", "MacroDefinition", "read_macro",
           "step_problem", "propose_fields", "prepare_step"]
