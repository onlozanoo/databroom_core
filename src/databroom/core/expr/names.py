# databroom/core/expr/names.py
"""
Names of an expression that stand for a value instead of a column (the
parameters of a workflow).

The value is written in the text, in the place of the name and between
parentheses, as the literal it is: a text goes between quotes and escaped, so
it can never be read as anything else. The parser then checks the whole
expression as any other.

Only a bare name can stand for a value: ```name``` and ``col("name")`` are
always the column.
"""

from __future__ import annotations

import ast
import re
from typing import Any, List, Mapping, Set, Tuple

from databroom.core.expr.parser import _BACKTICK
from databroom.core.expr.unparse import literal_text

_LINE = re.compile(rb"[^\r\n]*(?:\r\n|\r|\n|$)")  # as ast counts them


def _bare_names(text: str) -> List[Tuple[str, int, int]]:
    """``(name, start, end)`` of each bare name, in bytes of ``text``, which has no spaces around. What is between
    backticks gives its place to as many underscores, so that nothing moves."""
    source = _BACKTICK.sub(lambda match: "_" * len(match.group(0).encode("utf-8")), text)
    columns = {len(text[:match.start()].encode("utf-8")) for match in _BACKTICK.finditer(text)}
    try:
        tree = ast.parse(source, mode="eval")
    except (SyntaxError, ValueError, RecursionError, MemoryError):  # the parser says what is wrong with it
        return []
    starts = [match.start() for match in _LINE.finditer(source.encode("utf-8"))]
    called = {id(node.func) for node in ast.walk(tree) if isinstance(node, ast.Call)}
    found = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Name) and id(node) not in called and node.end_lineno and node.end_col_offset:
            start = starts[node.lineno - 1] + node.col_offset
            if start not in columns:
                found.append((node.id, start, starts[node.end_lineno - 1] + node.end_col_offset))
    return sorted(found, key=lambda item: item[1])


def free_names(text: Any) -> Set[str]:
    """The bare names of an expression: columns, or values it is given. None when it cannot be read."""
    return {name for name, _, _ in _bare_names(text.strip())} if isinstance(text, str) else set()


def _written(value: Any) -> str:
    return f"[{', '.join(map(literal_text, value))}]" if isinstance(value, list) else literal_text(value)


def bind_names(text: str, values: Mapping[str, Any]) -> str:
    """The expression with ``values`` (numbers, texts, booleans, dates, ``None``, or a list of them to use with ``in``)
    in the place of the names they are given for. The rest of the text stays as it is; one that uses none of them, or
    cannot be read, does not change."""
    names = [item for item in _bare_names(text.strip()) if item[0] in values]
    if not names:
        return text
    source, parts, end = text.strip().encode("utf-8"), [], 0
    for name, start, after in names:
        parts += [source[end:start], f"({_written(values[name])})".encode("utf-8")]
        end = after
    return b"".join([*parts, source[end:]]).decode("utf-8")
