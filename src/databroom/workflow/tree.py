"""A script while it is being written: pieces of code inside blocks, and names that are chosen at the end.

Each piece knows the conditions it is written under (:mod:`databroom.workflow.blocks`), so that nodes that go one after
the other share a block, and a variable made in one branch and used after it is there, empty, when the branch does not
run.
"""

import json
import re
import unicodedata
from dataclasses import dataclass, field
from typing import Any, Callable, Dict, Iterable, List, Mapping, Optional, Sequence, Set, Tuple, Union

from databroom.workflow.blocks import Condition, Conditions, kept_open

Path = Tuple[Optional[str], str]  # the loop a node is in, and the node
_NAME = re.compile(r"_databroom_name_(\d+)_")
INDENT = {"python": "    ", "r": "  ", "tsql": ""}


class Names:
    """The variables of a script. Each one is a mark in the code until all of it is written."""

    def __init__(self) -> None:
        self._hints: List[str] = []

    def new(self, hint: str) -> str:
        """The mark of another variable, to be called like ``hint``."""
        self._hints.append(hint)
        return f"_databroom_name_{len(self._hints) - 1}_"

    def hint(self, mark: str) -> str:
        """What a variable was to be called like."""
        found = _NAME.fullmatch(mark)
        return self._hints[int(found.group(1))] if found else mark

    def chosen(self, code: str, taken: Iterable[str], fold: Callable[[str], str] = str) -> Dict[str, str]:
        """The name of each variable of ``code``, in the order they appear, none of them in ``taken``. ``fold``: what
        two names that are the same have in common."""
        used, found = {fold(name) for name in taken}, {}
        for match in _NAME.finditer(code):
            if match.group() in found:
                continue
            hint = _identifier(self._hints[int(match.group(1))])
            name, number = hint, 2
            while fold(name) in used:
                name, number = f"{hint}_{number}", number + 1
            used.add(fold(name))
            found[match.group()] = name
        return found


def _identifier(hint: str) -> str:
    plain = "".join(letter for letter in unicodedata.normalize("NFKD", hint) if not unicodedata.combining(letter))
    text = re.sub(r"\W+", "_", plain, flags=re.ASCII).strip("_").lower()[:80].rstrip("_")
    return text if text and not text[0].isdigit() else f"t_{text}" if text else "table"


def in_text(text: str) -> str:
    """A text as it is inside the ``f"..."`` of a script in Python."""
    return json.dumps(text, ensure_ascii=False)[1:-1].replace("{", "{{").replace("}", "}}")


def with_real_names(code: str, chosen: Mapping[str, str]) -> str:
    return _NAME.sub(lambda match: chosen[match.group()], code)


class Note(str):
    """What a script does in another way than the workflow, in words. ``code`` and ``values`` (``node``: the one it is
    about) are for who says it in other words."""

    code: str
    values: Dict[str, str]

    def __new__(cls, text: str, code: str, **values: str) -> "Note":
        note = super().__new__(cls, text)
        note.code, note.values = code, values
        return note

    def renamed(self, chosen: Mapping[str, str]) -> "Note":
        """The note with the names that the variables got."""
        return Note(with_real_names(self, chosen), self.code,
                    **{name: with_real_names(value, chosen) for name, value in self.values.items()})

    def to_dict(self) -> Dict[str, Any]:
        """The note as JSON data."""
        return {"code": self.code, "text": str(self), "values": dict(self.values)}


# ---------------------------------------------------------------------------
# The pieces
# ---------------------------------------------------------------------------

@dataclass
class Text:
    """Lines of code of a node (``path``; ``None``: of no one)."""

    lines: List[str]
    path: Optional[Path] = None
    close: bool = False  # right below what is before it


@dataclass
class Empty:
    """The variables that a branch may leave without a value, before it."""

    names: List[str] = field(default_factory=list)


@dataclass
class Arm:
    condition: Condition
    test: str
    items: List["Item"] = field(default_factory=list)


@dataclass
class Choice:
    """The branches of a decision that go one after the other. ``other``: the last one is what is left."""

    arms: List[Arm]


@dataclass
class Block:
    """Code inside other: ``opening`` … ``closing``."""

    opening: str
    items: List["Item"] = field(default_factory=list)
    path: Optional[Path] = None
    closing: str = "}"


Item = Union[Text, Empty, Choice, Block]


@dataclass
class _Open:
    """A place where code goes: the items and, for each condition around it, what was put right before its block."""

    items: List[Item]
    conditions: Conditions = ()
    empties: Tuple[Empty, ...] = ()


class Tree:
    """The code of a script, piece by piece."""

    def __init__(self) -> None:
        self.items: List[Item] = []
        self._open: List[_Open] = [_Open(self.items)]
        self._bases: List[int] = [0]  # where the innermost loop starts among those open
        self._made: Dict[str, Tuple[Conditions, Tuple[Empty, ...]]] = {}
        self._used: List[Tuple[Set[str], Conditions]] = []

    def _at(self, conditions: Conditions, test: Callable[[Condition], str]) -> _Open:
        """Where the code under ``conditions`` goes; blocks are closed and opened as it is needed."""
        base = self._bases[-1]
        now = tuple(place.conditions[-1] for place in self._open[base + 1:])
        kept = kept_open(now, conditions)
        del self._open[base + 1 + kept:]
        for condition in conditions[kept:]:
            place = self._open[-1]
            last = place.items[-1] if place.items else None
            arm = Arm(condition, test(condition))
            self.uses(arm.test, place.conditions)
            if isinstance(last, Choice) and not condition.there and all(
                    item.condition.node == condition.node and not item.condition.there
                    and item.condition.port != condition.port for item in last.arms):
                last.arms.append(arm)
                empty = place.items[-2]
                assert isinstance(empty, Empty)
            else:
                empty = Empty()
                place.items += [empty, Choice([arm])]
            self._open.append(_Open(arm.items, (*place.conditions, condition), (*place.empties, empty)))
        return self._open[-1]

    def add(self, conditions: Conditions, test: Callable[[Condition], str], lines: Sequence[str],
            path: Optional[Path], makes: Iterable[str] = (), close: bool = False) -> None:
        """Lines of a node that runs under ``conditions``. ``makes``: the variables they give a value to."""
        place = self._at(conditions, test)
        place.items.append(Text(list(lines), path, close))
        for name in makes:
            self._made.setdefault(name, (place.conditions, place.empties))
        self.uses("\n".join(lines), place.conditions)

    def uses(self, code: str, conditions: Conditions) -> None:
        """``code`` looks at some variables where ``conditions`` are met."""
        self._used.append(({match.group() for match in _NAME.finditer(code)}, conditions))

    def enter(self, conditions: Conditions, test: Callable[[Condition], str], blocks: Sequence[Block],
              path: Optional[Path], makes: Iterable[str] = ()) -> None:
        """Go on inside ``blocks``, one in the other, until :meth:`leave`."""
        place = self._at(conditions, test)
        for block in blocks:
            place.items.append(block)
            block.path = path
            self.uses(block.opening, place.conditions)
            place = _Open(block.items, place.conditions, place.empties)
        self._open.append(place)
        self._bases.append(len(self._open) - 1)
        for name in makes:
            self._made.setdefault(name, (place.conditions, place.empties))

    def leave(self) -> None:
        del self._open[self._bases.pop():]

    @property
    def around(self) -> Conditions:
        """The conditions around the innermost loop that is open."""
        return self._open[self._bases[-1]].conditions

    def finish(self) -> None:
        """Say which variables have to be empty before the branches that make them."""
        for name, (made, empties) in self._made.items():
            for names, conditions in self._used:
                place = next((place for place, item in enumerate(made) if item not in conditions), None)
                if name in names and place is not None and name not in empties[place].names:
                    empties[place].names.append(name)


# ---------------------------------------------------------------------------
# As text
# ---------------------------------------------------------------------------

class Lines:
    """The lines of the script with the node that each one is of."""

    def __init__(self, language: str, nothing: str):
        self.language, self.nothing = language, nothing  # how the script gives a variable no value
        self.lines: List[Tuple[str, Tuple[Path, ...]]] = []

    def _put(self, text: str, depth: int, owners: Tuple[Path, ...]) -> None:
        space = INDENT[self.language] * depth
        self.lines += [((space + line) if line.strip() else "", owners) for line in text.split("\n")]

    def write_apart(self, items: Sequence[Item]) -> List[Tuple[Tuple[str, ...], int, int]]:
        """Write the whole script, and say where each part of it that can be run by itself is: ``(its nodes, its first
        line, its last one)``."""
        groups: List[List[Item]] = []
        before: List[Item] = []
        last: Optional[Path] = None
        for item in items:
            if isinstance(item, Empty):
                before.append(item)
                continue
            path = None if isinstance(item, Choice) else item.path
            if path is not None and path == last and not before:
                groups[-1].append(item)
            else:
                groups.append([*before, item])
            before, last = [], path
        found = []
        for group in groups:
            if self.lines:
                self._put("", 0, ())
            first = len(self.lines) + 1
            self.write(group)
            nodes = dict.fromkeys(path[1] for _, owners in self.lines[first - 1:] for path in owners if path[0] is None)
            found.append((tuple(nodes), first, len(self.lines)))
        return found

    def write(self, items: Sequence[Item], depth: int = 0, owners: Tuple[Path, ...] = ()) -> None:
        first = True
        for item in items:
            if isinstance(item, Empty):
                if item.names:
                    if not first:
                        self._put("", 0, ())
                    for name in item.names:
                        self._put(self.nothing.format(name), depth, owners)
                    first = True  # it goes with what comes after it
                continue
            if not first and not (isinstance(item, Text) and item.close):
                self._put("", 0, owners)
            first = False
            if isinstance(item, Text):
                for line in item.lines:
                    self._put(line, depth, (*owners, item.path) if item.path else owners)
            elif isinstance(item, Block):
                own = (*owners, item.path) if item.path and item.path not in owners else owners
                self._put(item.opening + (":" if self.language == "python" else " {"), depth, own)
                self.write(item.items, depth + 1, own)
                if self.language == "r":
                    self._put(item.closing, depth, own)
            else:
                self._choice(item, depth, owners)

    def _choice(self, choice: Choice, depth: int, owners: Tuple[Path, ...]) -> None:
        python = self.language == "python"
        for number, arm in enumerate(choice.arms):
            left = number > 0 and {item.condition.port for item in choice.arms} == {"true", "false"}
            if python:
                self._put("else:" if left else f"{'elif' if number else 'if'} {arm.test}:", depth, owners)
            else:
                opening = "else {" if left else f"if ({arm.test}) {{"
                self._put(f"}} else {opening[5:] if left else opening}" if number else opening, depth, owners)
            self.write(arm.items, depth + 1, owners)
        if not python:
            self._put("}", depth, owners)

    def text(self) -> str:
        return "\n".join(line for line, _ in self.lines)

    def spans(self) -> List[Tuple[Path, int, int]]:
        """``(node, its first line, its last one)``, from 1, in the order they begin."""
        found: Dict[Path, List[int]] = {}
        for number, (line, owners) in enumerate(self.lines, 1):
            for path in owners if line.strip() else ():
                found.setdefault(path, [number, number])[1] = number
        return [(path, first, last) for path, (first, last) in found.items()]
