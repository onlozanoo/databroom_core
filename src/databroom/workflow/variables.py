"""The values that a node is given, as variables in the code of its operations.

The translators of the operations write the values they are given: ``_t['amount'] > 100.0``. In the code of a workflow
that value may come from the data, and then it has to be computed there and used by its name. The code is written with
values that nobody would write (:func:`stand_in`), which are found in it and become the name (:func:`with_names`).

It is only right when the text of the code does not depend on the value in any other way. That is checked: with other
values, among them the real ones and zero, the code has to be the same one with that value in the same places.
"""

import ast
import datetime
import json
import re
from dataclasses import dataclass
from typing import Any, Callable, List, Mapping, Optional, Sequence, Tuple, Union

from databroom.core.expr.printers import sql_string
from databroom.workflow.collected import DICT, DICT_TYPES, LIST, LIST_TYPES, TUPLE, item_type

Given = Mapping[str, Tuple[Optional[str], Any]]  # what a value goes into -> its type and the value, as JSON has it
Emit = Callable[[Given], str]
PYTHON, R, TSQL = "python", "r", "tsql"


class Fixed(Exception):
    """The code depends on a value in a way that a name cannot say."""


@dataclass(frozen=True)
class Variable:
    """A value that the script has by its name. ``kind``: its type; ``form``: of a collection, whether it is a list, a
    tuple or a dictionary; ``may_lack``: it may have no value; ``from_data``: it is computed from the data, so that
    writing the one it has now would be wrong."""

    name: str
    kind: str
    form: Optional[str] = None
    may_lack: bool = False
    from_data: bool = False


@dataclass(frozen=True)
class _Hole:
    """The place of a value in the code. ``how``: ``whole``, or ``text`` when a text with the value goes there;
    ``part``: ``key`` or ``value`` of a dictionary."""

    target: str
    how: str = "whole"
    part: str = ""


@dataclass(frozen=True)
class _Joined:
    """A text of the code with values inside."""

    parts: Tuple[Union[str, _Hole], ...]


_Part = Union[str, _Hole, _Joined]


# ---------------------------------------------------------------------------
# Values to be found
# ---------------------------------------------------------------------------

def _one(kind: str, number: int, turn: int) -> Any:
    if kind == "float":
        return [8675309.25, 5551212.75][turn] + number * 8
    if kind == "integer":
        return [8675309, 5551212][turn] + number * 8
    if kind == "date":
        return (datetime.date(1904, 2, 3) + datetime.timedelta(days=number * 40 + turn * 7300)).isoformat()
    # with what a pattern or a name would have to escape: where it is written in another way, it is not found
    return [f"Dbv{number}.x (y", f"Dbw{number}%z_[q'"][turn]


def stand_in(kind: str, number: int, turn: int = 0) -> Any:
    """A value of a type that can be told from any other in the code. ``number``: which one of the node; ``turn``: 0,
    or 1 for the other one that it is compared with."""
    if kind in LIST_TYPES:
        return {"as": LIST, "type": item_type(kind), "items": [_one(item_type(kind), number, turn)]}
    if kind in DICT_TYPES:
        key = kind.partition("<")[2].partition(",")[0]
        return {"as": DICT, "key_type": key, "type": item_type(kind),
                "items": [[_one(key, number, turn), _one(item_type(kind), number + 50, turn)]]}
    return _one(kind, number, turn)


def _atoms(target: str, kind: str, value: Any) -> List[Tuple[_Hole, str, Any]]:
    """What has to be found of a value: ``(its place, its type, it)``."""
    if kind in LIST_TYPES:
        return [(_Hole(target), item_type(kind), value["items"][0])]
    if kind in DICT_TYPES:
        key, own = value["items"][0]
        return [(_Hole(target, part="key"), value["key_type"], key), (_Hole(target, part="value"), value["type"], own)]
    return [(_Hole(target), kind, value)]


# ---------------------------------------------------------------------------
# Finding them in the code
# ---------------------------------------------------------------------------

_TEXTS = {PYTHON: re.compile(r"'(?:[^'\\\n]|\\.)*'|\"(?:[^\"\\\n]|\\.)*\""), R: re.compile(r'"(?:[^"\\]|\\.)*"'),
          TSQL: re.compile(r"N?'(?:[^']|'')*'")}
# with the comments and the names, where a quote is not the beginning of a text
_PIECES = {PYTHON: re.compile(rf"(?:{_TEXTS[PYTHON].pattern})|#[^\n]*"),
           R: re.compile(rf"(?:{_TEXTS[R].pattern})|#[^\n]*|`(?:[^`\\]|\\.)*`"),
           TSQL: re.compile(rf"(?:{_TEXTS[TSQL].pattern})|--[^\n]*|\[(?:[^\]]|\]\])*\]")}
_FLAG = "\x01{}\x01"  # a place where the code changes with a value that is true or false


def _read(language: str, text: str) -> str:
    if language == PYTHON:
        return str(ast.literal_eval(text))
    if language == R:
        return str(json.loads(text))
    return text[text.index("'") + 1:-1].replace("''", "'")


def _cut(parts: Sequence[_Part], what: str, hole: _Hole, number: bool) -> List[_Part]:
    """The pieces with ``hole`` wherever ``what`` is."""
    pattern = re.compile((r"(?<![\w.]){}(?![\w.])" if number else "{}").format(re.escape(what)))
    found: List[_Part] = []
    for part in parts:
        if not isinstance(part, str):
            found.append(part)
            continue
        pieces = pattern.split(part)
        for place, piece in enumerate(pieces):
            found += ([hole] if place else []) + ([piece] if piece else [])
    return found


def _spelled(language: str, kind: str, value: Any, inside: bool) -> List[Tuple[str, str]]:
    """How a value may be written, ``(the text, how)``: in the code, or inside one of its texts."""
    if kind == "string":
        return [(repr(value), "whole"), (value, "text")] if inside else []
    if kind == "date":
        return [(value, "text")] if inside else []
    whole = [(repr(value), "whole")]
    if kind == "integer" and language == R:
        whole.insert(0, (f"{value}L", "whole"))
    if kind == "integer":
        whole.insert(0, (f"{value}.0", "decimal"))
    return whole


def _parsed(language: str, text: str, atoms: Sequence[Tuple[_Hole, str, Any]], flags: Sequence[str]) -> List[_Part]:
    """The code in pieces, with the places of the values apart."""
    def found_in(piece: str, inside: bool) -> List[_Part]:
        parts: List[_Part] = [piece] if piece else []
        for hole, kind, value in atoms:
            for what, how in _spelled(language, kind, value, inside):
                parts = _cut(parts, what, _Hole(hole.target, how, hole.part), kind in ("integer", "float"))
        for target in flags:
            parts = _cut(parts, _FLAG.format(target), _Hole(target), False)
        return parts

    result: List[_Part] = []
    end = 0
    for match in _PIECES[language].finditer(text):
        result += found_in(text[end:match.start()], False)
        end = match.end()
        if not _TEXTS[language].fullmatch(match.group()):
            result.append(match.group())
            continue
        parts = found_in(_read(language, match.group()), True)
        if any(isinstance(part, _Hole) for part in parts):
            result.append(_Joined(tuple(parts)))  # type: ignore[arg-type]
        else:
            result.append(match.group())
    result += found_in(text[end:], False)
    left = "".join(part if isinstance(part, str) else "".join(item for item in part.parts if isinstance(item, str))
                   if isinstance(part, _Joined) else "" for part in result).lower()
    if any(str(value).lower() in left for _, _, value in atoms):
        raise Fixed("it is written in a way that a variable cannot be")
    return _merged(result)


def _merged(parts: Sequence[_Part]) -> List[_Part]:
    found: List[_Part] = []
    for part in parts:
        if isinstance(part, str) and found and isinstance(found[-1], str):
            found[-1] += part
        else:
            found.append(part)
    return found


# ---------------------------------------------------------------------------
# Writing the code again
# ---------------------------------------------------------------------------

def _hole_of(part: _Part) -> Optional[_Hole]:
    """The hole that a piece is, when it is nothing else: the value where it is written alone."""
    if isinstance(part, _Joined) and len(part.parts) == 1 and isinstance(part.parts[0], _Hole):
        only = part.parts[0]
        return _Hole(only.target, "alone", only.part) if only.how == "text" else None
    return part if isinstance(part, _Hole) else None


_WHOLE = ("list", "mapping", "pairs", "items")  # how a collection is written, all of it
_AROUND = {(PYTHON, "list"): ("[", "]"), (R, "list"): ("c(", ")")}


def _gathered(language: str, parts: Sequence[_Part], kinds: Mapping[str, str]) -> List[_Part]:
    """The pieces with each collection as one place: what is around its values goes with it."""
    found = list(parts)
    for target, kind in kinds.items():
        if kind not in (*LIST_TYPES, *DICT_TYPES):
            continue
        place = 0
        while place < len(found):
            hole = _hole_of(found[place])
            if hole is None or hole.target != target or hole.how in _WHOLE:
                place += 1
                continue
            before, after = found[place - 1] if place else "", None
            if kind in LIST_TYPES:
                after = found[place + 1] if place + 1 < len(found) else ""
                opening, closing, last, how = *_AROUND.get((language, "list"), ("\x02", "\x02")), place + 1, "list"
            else:
                middle, value = (found[place + 1:place + 3] + [None, None])[:2]
                after = found[place + 3] if place + 3 < len(found) else ""
                other = _hole_of(value) if value is not None else None
                if hole.part != "key" or other is None or other.target != target or middle not in (": ", ", "):
                    raise Fixed("its pairs are written one by one")
                last = place + 3
                opening, closing, how = ("{", "}", "mapping") if middle == ": " else (
                    ("[(", ")]", "items") if isinstance(before, str) and before.endswith("[(") else (
                        "[[", "]]", "pairs"))
            if not (isinstance(before, str) and before.endswith(opening) and isinstance(after, str)
                    and after.startswith(closing)):
                raise Fixed("its values are written one by one")
            found[place - 1:last + 1] = [before[:-len(opening)], _Hole(target, how), after[len(closing):]]
            place = 0
    return found


def _value_in(kind: str, value: Any) -> Any:
    return float(value) if kind == "float" and value is not None else value


def _literal(language: str, kind: str, value: Any, how: str) -> str:
    """A value as the translators write it where ``how`` says."""
    if how in _WHOLE:
        own = item_type(kind)
        if how == "list":
            opening, closing = _AROUND[language, "list"]
            items = [_literal(language, own, item, "whole") for item in value["items"] if item is not None]
            return opening + ", ".join(items) + closing
        items = [(_literal(language, "string" if how == "mapping" else value["key_type"], _key(key)
                           if how == "mapping" else key, "whole"), _literal(language, own, item, "whole"))
                 for key, item in value["items"]]
        return "{" + ", ".join(f"{key}: {item}" for key, item in items) + "}" if how == "mapping" else (
            "[" + ", ".join(f"({key}, {item})" if how == "items" else f"[{key}, {item}]" for key, item in items) + "]")
    if how == "decimal":
        return repr(float(value))
    value = _value_in(kind, value)
    if language == PYTHON:
        return repr(value)
    if value is None:
        return "NA" if language == R else "NULL"
    if isinstance(value, bool):
        return ("TRUE" if value else "FALSE") if language == R else str(int(value))
    if isinstance(value, str):
        return json.dumps(value, ensure_ascii=False) if language == R else (
            f"'{value}'" if kind == "date" else sql_string(value))
    return f"{value}L" if language == R and isinstance(value, int) and abs(value) < 2 ** 31 else repr(value)


def _key(value: Any) -> str:
    return "null" if value is None else str(value)


def _with_values(language: str, parts: Sequence[_Part], given: Given) -> str:
    """The code with values in their places: what the translators would write."""
    def inside(hole: _Hole) -> str:
        kind, value = given[hole.target]
        value = _value_in(kind or "", value)
        return repr(value) if hole.how == "whole" else str(value)

    written = []
    for part in parts:
        if isinstance(part, _Joined):
            only = _hole_of(part)
            text = "".join(item if isinstance(item, str) else inside(item) for item in part.parts)
            kind = given[only.target][0] if only is not None else "string"
            nothing = only is not None and given[only.target][1] is None
            written.append(_literal(language, kind or "", None if nothing else text, "whole"))
        elif isinstance(part, _Hole):
            kind, value = given[part.target]
            written.append(_literal(language, kind or "", value, part.how))
        else:
            written.append(part)
    return "".join(written)


def _same(language: str, one: str, other: str) -> bool:
    """Whether two pieces of code are the same, but for how the negative numbers and the texts are written."""
    def plain(text: str) -> str:
        text = re.sub(r"\((-[\d.]+(?:e[+-]?\d+)?)\)", r"\1", text)
        if language == R:
            text = re.sub(r"(?<![\w.])(\d+)L(?!\w)", r"\1", text)
        if language == TSQL:
            text = re.sub(r"\bN'", "'", text)
        if language != PYTHON:
            return text
        return _TEXTS[PYTHON].sub(lambda match: repr(ast.literal_eval(match.group())), text)

    return one == other or plain(one) == plain(other)


def _named(language: str, hole: _Hole, variable: Variable) -> str:
    """The name of a value where it goes by itself."""
    name = variable.name
    if language != PYTHON:
        return f"format({name})" if language == R and hole.how == "alone" and variable.kind == "date" else name
    if hole.how == "alone":
        text = f"str({name})" if variable.kind == "date" else name
        return f"None if {name} is None else {text}" if text != name and variable.may_lack else text
    if hole.how == "decimal":
        return f"float({name})"
    if hole.how == "list":
        some = f"[item for item in {name} if item is not None]" if variable.may_lack else name
        return f"list({name})" if variable.form == TUPLE and some == name else some
    if hole.how == "mapping":
        if variable.kind.startswith("dict<string,") and not variable.may_lack:
            return name
        return '{"null" if key is None else str(key): item for key, item in ' + name + ".items()}"
    if hole.how == "items":
        return f"list({name}.items())"
    if hole.how == "pairs":
        return f"[list(item) for item in {name}.items()]"
    return name


def _text_with(language: str, parts: Sequence[Union[str, _Hole]], variables: Mapping[str, Variable]) -> str:
    """A text with values inside, as code."""
    if language == PYTHON:
        pieces = []
        for part in parts:
            if isinstance(part, str):
                pieces.append(part.replace("{", "{{").replace("}", "}}"))
                continue
            variable = variables[part.target]
            if variable.kind in (*LIST_TYPES, *DICT_TYPES):
                raise Fixed("its values are written one by one")
            pieces.append("{" + variable.name + ("!r}" if part.how == "whole" else "}"))
        whole = "".join(pieces)
        quote = '"' if '"' not in whole else "'"
        if quote in whole or "\\" in whole or "\n" in whole:
            raise Fixed("it goes inside a text that cannot be written with it")
        return f"f{quote}{whole}{quote}"
    if language == TSQL or any(isinstance(part, _Hole) and variables[part.target].kind not in ("string", "date")
                               for part in parts):
        raise Fixed("it goes inside a text")
    items = [_literal(language, "string", part, "whole") if isinstance(part, str) else _named(
        language, _Hole(part.target, "alone"), variables[part.target]) for part in parts]
    return f"paste0({', '.join(items)})"


def _lists_in_texts(parts: Sequence[_Part], variables: Mapping[str, Variable]) -> List[_Part]:
    """The lists that go inside an expression, as one place."""
    found: List[_Part] = []
    for part in parts:
        if not isinstance(part, _Joined):
            found.append(part)
            continue
        inner: List[Union[str, _Hole]] = list(part.parts)
        for place, item in enumerate(part.parts):
            if isinstance(item, _Hole) and variables[item.target].kind in LIST_TYPES and item.how == "whole" \
                    and 0 < place < len(inner) - 1:
                before, after = inner[place - 1], inner[place + 1]
                if isinstance(before, str) and isinstance(after, str) and before.endswith("[") \
                        and after.startswith("]"):
                    inner[place - 1:place + 2] = [before[:-1], _Hole(item.target, "items"), after[1:]]
        found.append(_Joined(tuple(inner)))
    return found


def _with_names(language: str, parts: Sequence[_Part], variables: Mapping[str, Variable]) -> str:
    """The code with the names of the values in their places."""
    written = []
    for part in parts:
        hole = _hole_of(part)
        if hole is not None:
            written.append(_named(language, hole, variables[hole.target]))
        elif isinstance(part, _Joined):
            pieces: List[Union[str, _Hole]] = []
            names = dict(variables)
            for item in part.parts:
                if isinstance(item, _Hole) and item.how == "items":  # an expression has lists, and no other thing
                    own = variables[item.target]
                    code = _named(PYTHON, _Hole(item.target, "list"), own)
                    names[item.target + "\x03"] = Variable(code, "string")
                    item = _Hole(item.target + "\x03", "whole")
                pieces.append(item)
            written.append(_text_with(language, pieces, names))
        else:
            written.append(str(part))
    return "".join(written)


# ---------------------------------------------------------------------------
# From values to names
# ---------------------------------------------------------------------------

_FLAGS = {PYTHON: re.compile(r"\b(True|False)\b"), R: re.compile(r"\b(TRUE|FALSE)\b"),
          TSQL: re.compile(r"(?<![\w.@#])([01])(?![\w.])")}


def _emitted(language: str, emit: Emit, given: Given, flags: Sequence[str]) -> str:
    """The code, with the places that change with each of the values that are true or false."""
    text = emit({**given, **{target: ("bool", True) for target in flags}})
    if not flags:
        return text
    pieces = _FLAGS[language].split(text)
    result = list(pieces)
    for target in flags:
        other = _FLAGS[language].split(emit({**given, **{item: ("bool", item != target) for item in flags}}))
        places = [place for place, (one, two) in enumerate(zip(pieces, other)) if one != two]
        if len(other) != len(pieces) or not places or any(
                place % 2 == 0 or pieces[place].lower() not in ("true", "1") for place in places):
            raise Fixed("the code is another one when it is true and when it is false")
        for place in places:
            result[place] = _FLAG.format(target)
    return "".join(result)


def with_names(language: str, emit: Emit, variables: Mapping[str, Variable], given: Given, known: bool = True,
               lacking: Optional[List[str]] = None) -> str:
    """The code that ``emit`` writes, with the names of ``variables`` in the place of their values. ``given``: the
    value of everything the node is given; ``known``: the ones of the variables are the real ones. To ``lacking`` are
    added the variables that may have no value and that the operation cannot do without. :class:`Fixed` when it cannot
    be so."""
    if not variables:
        return emit(given)
    kinds = {target: variable.kind for target, variable in variables.items()}
    flags = [target for target, kind in kinds.items() if kind == "bool"]
    others = [target for target in kinds if target not in flags]
    found: List[List[_Part]] = []
    for turn in (0, 1):
        values = {target: stand_in(kinds[target], number, turn) for number, target in enumerate(others)}
        text = _emitted(language, emit, {**given, **{target: (kinds[target], values[target]) for target in others}},
                        flags)
        atoms = [atom for target in others for atom in _atoms(target, kinds[target], values[target])]
        parts = _lists_in_texts(_parsed(language, text, atoms, flags), variables)
        found.append(_gathered(language, parts, kinds))
    parts = found[0]
    there = {item.target for part in parts for item in (part.parts if isinstance(part, _Joined) else [part])
             if isinstance(item, _Hole)}
    if there != set(variables):
        raise Fixed("the code is written for the value that it has now")
    if parts != found[1]:
        raise Fixed("the code is another one for each value")
    if known:
        real = {target: (kinds[target], given[target][1]) for target in variables}
        if not _same(language, _filled(language, parts, real), emit({**given, **real})):
            raise Fixed("the code is another one for the value that it has now")
    for target in others:
        if kinds[target] not in ("integer", "float"):
            continue
        zero = {**given, **{name: (kinds[name], True if name in flags else stand_in(kinds[name], number))
                            for number, name in enumerate([*others, *flags])}, target: (kinds[target], 0)}
        try:
            text = emit(zero)
        except Exception:  # it is not a value that the operation takes
            continue
        if not _same(language, _filled(language, parts, zero), text):
            raise Fixed("the code is another one when it is zero")
    for target, variable in variables.items():
        if not variable.may_lack or kinds[target] in (*LIST_TYPES, *DICT_TYPES):
            continue
        nothing = {**given, **{name: (kinds[name], True if name in flags else stand_in(kinds[name], number))
                               for number, name in enumerate([*others, *flags])}, target: (kinds[target], None)}
        try:
            text = emit(nothing)
        except Exception:
            text = None
        if text is None:
            if lacking is not None:
                lacking.append(target)
        elif not _same(language, _filled(language, parts, nothing), text):
            raise Fixed("the code is another one when it has no value")
    return _with_names(language, parts, variables)


def _filled(language: str, parts: Sequence[_Part], given: Given) -> str:
    """:func:`_with_values`, with the lists of the expressions."""
    whole: List[_Part] = []
    for part in parts:
        if isinstance(part, _Joined) and any(isinstance(item, _Hole) and item.how == "items" for item in part.parts):
            items = [("[" + ", ".join(repr(_value_in(item_type(given[item.target][0] or ""), one))
                                      for one in given[item.target][1]["items"] if one is not None) + "]")
                     if isinstance(item, _Hole) and item.how == "items" else item for item in part.parts]
            part = _Joined(tuple(items))
        whole.append(part)
    return _with_values(language, whole, given)
