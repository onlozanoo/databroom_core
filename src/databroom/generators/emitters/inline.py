# databroom/generators/emitters/inline.py
"""
Copy databroom functions (and what they depend on) into generated scripts.

Generated pandas / polars scripts must not depend on databroom, yet they must
behave exactly like the engine. For non-trivial operations the script
therefore contains the source of the backend function the engine runs, plus
the helpers and constants it references.
"""

import inspect
import re
import types
from typing import Callable, Dict, Iterable, List

from databroom.core.engine import copy_df

_STDLIB_MODULES = {"re", "warnings", "unicodedata", "math", "datetime"}


def _code_names(code: types.CodeType) -> List[str]:
    names = list(code.co_names)
    for const in code.co_consts:
        if isinstance(const, types.CodeType):
            names.extend(_code_names(const))
    return names


def _is_databroom(obj) -> bool:
    return (getattr(obj, "__module__", "") or "").startswith("databroom.")


def _source(func: Callable) -> str:
    """Source of ``func``. The engine copies tables with ``copy_df`` so the states of a history share memory;
    a script has no history: it uses the plain pandas copy."""
    return re.sub(r"\bcopy_df\((\w+)\)", r"\1.copy()", inspect.getsource(func).rstrip())


def literal(value: object) -> str:
    """Python literal of a constant, the same in every run: ``repr`` of a set of strings follows the hash seed of
    the process, so the items of sets are written in sorted order."""
    if isinstance(value, (set, frozenset)):
        items = sorted(literal(item) for item in value)
        if not items:
            return "set()" if isinstance(value, set) else "frozenset()"
        text = "{" + ", ".join(items) + "}"
        return text if isinstance(value, set) else f"frozenset({text})"
    if isinstance(value, dict):
        return "{" + ", ".join(f"{literal(key)}: {literal(item)}" for key, item in value.items()) + "}"
    if isinstance(value, list):
        return "[" + ", ".join(literal(item) for item in value) + "]"
    if isinstance(value, tuple):
        items = [literal(item) for item in value]
        return f"({items[0]},)" if len(items) == 1 else "(" + ", ".join(items) + ")"
    return repr(value)


def collect(functions: Iterable[Callable]) -> str:
    """Source of ``functions`` and their databroom dependencies, in dependency order."""
    ordered: List[Callable] = []
    constants: Dict[str, object] = {}
    seen = {(copy_df.__module__, copy_df.__name__)}  # written as df.copy(), see _source

    def visit(func):
        key = (func.__module__, func.__name__)
        if key in seen:
            return
        seen.add(key)
        for name in _code_names(func.__code__):
            if name not in func.__globals__:
                continue
            value = func.__globals__[name]
            if inspect.isfunction(value) and _is_databroom(value):
                visit(value)
            elif isinstance(value, (str, int, float, bool, tuple, frozenset, set, dict, list, re.Pattern)) \
                    and not name.startswith("__"):
                constants[name] = value
        ordered.append(func)

    for func in functions:
        visit(func)

    parts = []
    for name, value in constants.items():
        if isinstance(value, re.Pattern):
            parts.append(f"{name} = re.compile({value.pattern!r}, {int(value.flags)})")
            continue
        parts.append(f"{name} = {literal(value)}")
    for func in ordered:
        parts.append(_source(func))
    return "\n\n\n".join(parts)
