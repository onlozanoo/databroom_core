"""Which column of the working data goes with each column of the reference.

Only equal names are paired without asking, and only when each side has the name once. Everything else is a
suggestion, for a person to confirm: it changes no mapping.
"""

import math
import re
import unicodedata
from bisect import bisect_left, bisect_right
from dataclasses import dataclass
from typing import Any, Dict, List, Mapping, Optional, Set, Tuple

from databroom.validation import contracts as c
from databroom.validation import semantics

#: Two candidates whose scores are this close are a tie.
TIE = 0.05
#: Names less alike than this are not suggested.
LEAST_NAME = 0.5

Pair = Tuple[c.ColumnSpec, c.ColumnSpec]


@dataclass(frozen=True)
class MappingCandidate(c._Contract):
    """A pair of columns that may be the same one. ``score`` (0 to 1) orders candidates, it is not a probability.
    ``ambiguous``: another candidate for one of the two columns is as good."""

    reference: str
    working: str
    score: float
    reasons: Tuple[str, ...] = ()
    ambiguous: bool = False
    requires_confirmation: bool = True


def _by_name(columns: Tuple[c.ColumnSpec, ...]) -> Dict[str, c.ColumnSpec]:
    """The columns whose name no other one has."""
    found: Dict[str, Optional[c.ColumnSpec]] = {}
    for column in columns:
        found[column.name] = None if column.name in found else column
    return {name: column for name, column in found.items() if column is not None}


def exact_name_mapping(reference: c.DatasetHandle, working: c.DatasetHandle) -> c.ColumnMap:
    """The columns with exactly the same name. A name that a side repeats is left out: which one it is has to be
    said."""
    others = _by_name(working.schema())
    return c.ColumnMap(tuple((column.id, others[name].id) for name, column in _by_name(reference.schema()).items()
                             if name in others))


def resolve_mapping(reference: c.DatasetHandle, working: c.DatasetHandle, mapping: Optional[c.ColumnMap]
                    ) -> List[Pair]:
    """The pairs of columns to compare, in the order of the reference. Without ``mapping``, those of
    :func:`exact_name_mapping`; with it, only its pairs."""
    pairs = (exact_name_mapping(reference, working) if mapping is None else mapping).pairs
    sides = [{column.id: column for column in dataset.schema()} for dataset in (reference, working)]
    for pair in pairs:
        for name, columns, side in zip(pair, sides, ("reference", "working data")):
            if name not in columns:
                raise c.ValidationError("invalid_mapping", f"The {side} has no column '{name}'")
    chosen = dict(pairs)
    return [(column, sides[1][chosen[column.id]]) for column in reference.schema() if column.id in chosen]


# ---------------------------------------------------------------------------
# Suggestions
# ---------------------------------------------------------------------------

def _words(name: str) -> List[str]:
    plain = unicodedata.normalize("NFKD", re.sub(r"(?<=[a-z])(?=[A-Z])", " ", name))
    plain = "".join(letter for letter in plain if not unicodedata.combining(letter)).casefold()
    return re.findall(r"[^\W_]+", plain)


def _pairs_of_letters(text: str) -> Set[str]:
    return {text[at:at + 2] for at in range(len(text) - 1)}


class _Name:
    """A name ready to be compared with many others."""

    def __init__(self, name: str):
        words = _words(name)
        self.text = "".join(words)
        self.words = set(words)
        self.letters = _pairs_of_letters(self.text)


def _name_score(left: _Name, right: _Name) -> float:
    if not left.text or not right.text:
        return 0.0
    if left.text == right.text:
        return 1.0
    a, b = left.letters, right.letters
    letters = 2 * len(a & b) / (len(a) + len(b)) if a and b else 0.0
    words = len(left.words & right.words) / min(len(left.words), len(right.words))
    return min(0.95, max(letters, 0.7 * words))  # only the same name is worth 1


def _column_metrics(profile: Optional[c.LayerResult]) -> Dict[str, Dict[str, Any]]:
    found: Dict[str, Dict[str, Any]] = {}
    for metric in profile.metrics if profile is not None else ():
        if metric.scope.column is not None:
            found.setdefault(metric.scope.column, {})[metric.id] = metric.value
    return found


def _statistics_score(left: Mapping[str, Any], right: Mapping[str, Any]) -> Optional[float]:
    """How alike two columns are by what their profiles know, or ``None`` when that is nothing."""
    scores = []
    counts = [side.get("profile.count") for side in (left, right)]
    if all(counts):
        shares = [side["profile.nulls"] / side["profile.count"] for side in (left, right)]
        scores.append(1 - abs(shares[0] - shares[1]))
    unique: List[Any] = [side.get("profile.uniqueness") for side in (left, right)]
    if None not in unique:
        scores.append(1 - abs(unique[0] - unique[1]))
    ends: List[Any] = [side.get(name) for side in (left, right) for name in ("profile.min", "profile.max")]
    if any(isinstance(end, float) and math.isinf(end) for end in ends):
        pass  # an endless range says nothing
    elif all(isinstance(end, (int, float)) for end in ends):
        width = max(ends[1], ends[3]) - min(ends[0], ends[2])
        shared = min(ends[1], ends[3]) - max(ends[0], ends[2])
        scores.append(max(0.0, shared / width) if width > 0 else 1.0)
    elif None not in ends:
        scores.append(((ends[0] == ends[2]) + (ends[1] == ends[3])) / 2)
    return sum(scores) / len(scores) if scores else None


def suggest_column_maps(reference: c.DatasetHandle, working: c.DatasetHandle, *, limit: int = 10,
                        reference_profile: Optional[c.LayerResult] = None,
                        working_profile: Optional[c.LayerResult] = None) -> List[MappingCandidate]:
    """Pairs for the columns that have no other with their name, best first, at most ``limit`` for each reference
    column. They come from how alike the names are and from the types; also from the statistics, when the profiles of
    both datasets are given (nothing is computed here). Columns whose values cannot be compared are never paired."""
    if not isinstance(limit, int) or isinstance(limit, bool) or limit < 1:
        raise c.ValidationError("invalid_spec", "'limit' must be a whole number, 1 or more")
    paired = exact_name_mapping(reference, working).pairs
    taken = {pair[0] for pair in paired}, {pair[1] for pair in paired}
    left = [(column, _Name(column.name)) for column in reference.schema() if column.id not in taken[0]]
    right = [(column, _Name(column.name)) for column in working.schema() if column.id not in taken[1]]
    statistics = _column_metrics(reference_profile), _column_metrics(working_profile)
    found: List[Tuple[float, c.ColumnSpec, c.ColumnSpec, Tuple[str, ...]]] = []
    for column, words in left:
        candidates: List[Tuple[float, c.ColumnSpec, c.ColumnSpec, Tuple[str, ...]]] = []
        for other, others in right:
            name = _name_score(words, others)
            status = semantics.type_status(column, other) if name >= LEAST_NAME else semantics.DIFFERENT
            if status not in (semantics.SAME, semantics.COMPATIBLE):
                continue
            kind = 1.0 if status == semantics.SAME else 0.5
            known = _statistics_score(statistics[0].get(column.id, {}), statistics[1].get(other.id, {}))
            if known is None:
                candidates.append((0.8 * name + 0.2 * kind, column, other, ("name", "type")))
            else:
                candidates.append((0.6 * name + 0.15 * kind + 0.25 * known, column, other,
                                   ("name", "type", "statistics")))
        found.extend(sorted(candidates, key=lambda item: -item[0]))
    scores: Dict[Tuple[str, str], List[float]] = {}
    for score, column, other, _ in found:
        scores.setdefault(("reference", column.id), []).append(score)
        scores.setdefault(("working", other.id), []).append(score)

    for rivals in scores.values():
        rivals.sort()

    def tied(score: float, column: c.ColumnSpec, other: c.ColumnSpec) -> bool:
        return any(bisect_right(rivals, score + TIE) - bisect_left(rivals, score - TIE) > 1
                   for rivals in (scores[("reference", column.id)], scores[("working", other.id)]))

    chosen: List[MappingCandidate] = []
    given: Dict[str, int] = {}
    for score, column, other, reasons in sorted(found, key=lambda item: -item[0]):
        given[column.id] = given.get(column.id, 0) + 1
        if given[column.id] <= limit:  # after looking for ties: the ones left out count
            chosen.append(MappingCandidate(column.id, other.id, round(score, 4), reasons, tied(score, column, other)))
    return chosen
