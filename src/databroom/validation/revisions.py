"""Which states a result is about: how who has the data gives them, what depends on what, and when a result is still
about the same.

Nothing here keeps data, nor a graph of its own: the dependencies are those that the steps and the workflows already
know, and they are asked for each time.
"""

import hashlib
from collections.abc import Mapping as MappingABC
from dataclasses import dataclass
from typing import Any, Callable, Dict, List, Mapping, Optional, Protocol, Sequence, Tuple, Union

from databroom.validation import contracts as c
from databroom.validation.schema import canonical_digest, dump_spec

#: What each state is made from: a function, or a dictionary with the states that are made from others.
Dependencies = Union[Callable[[c.StateRef], Sequence[c.StateRef]], Mapping[c.StateRef, Sequence[c.StateRef]]]


class StateResolver(Protocol):
    """What a program that has the datasets offers, so that its states can be compared. A state that is not there raises
    ``missing_state``: it is never another one instead."""

    def resolve(self, ref: c.StateRef) -> c.ResolvedState:
        """The data of a state, with its revision. It does not change while it is compared."""

    def revision(self, ref: c.StateRef) -> Optional[str]:
        """The revision that :meth:`resolve` would give, without loading the data. Two different contents never have the
        same one, nor do all the rows and some of them. ``None``: nobody can tell."""

    def state_dependencies(self, ref: c.StateRef) -> Sequence[c.StateRef]:
        """The other states that this one is made from, those of its own steps included. A pinned state has none: what
        it was made from can change and it does not."""


@dataclass(frozen=True)
class Freshness(c._Contract):
    """Whether a result is about the data and the configuration of now. ``unavailable``: nobody can tell, because a
    state is not there or has no revision. The result itself never changes. The ``reasons`` have a code:
    ``binding_removed``, ``configuration_changed``, ``state_changed``, ``missing_state`` or ``unverifiable``."""

    status: str
    reasons: Tuple[c.Diagnostic, ...] = c._read(c._list_of(c.Diagnostic), default=())

    def _check(self) -> None:
        c._choice(self.status, c.FRESHNESS, "status")
        c._set(self, "reasons", c._all(self.reasons, c.Diagnostic, "reasons"))
        if (self.status == "fresh") != (not self.reasons):
            raise c.ValidationError("invalid_spec", "A result that is not fresh says why, and only that one", "reasons")


def _known(ref: c.StateRef) -> c.StateRef:
    """A state without the keys that this version does not know: they do not make it another one."""
    return c.StateRef(ref.dataset_id, ref.step_id, ref.revision, ref.mode) if ref.extra else ref


def same_state(one: c.StateRef, other: c.StateRef) -> bool:
    """Whether both are the same state."""
    return _known(one) == _known(other)


def _made_from(ref: c.StateRef, dependencies: Dependencies) -> Tuple[c.StateRef, ...]:
    if ref.mode == "pinned":
        return ()
    if not isinstance(dependencies, MappingABC):
        found = dependencies(ref)
    elif ref in dependencies:
        found = dependencies[ref]
    else:  # nobody tells about that step: it can be made from whatever the others are
        found = [used for state, uses in dependencies.items() if state.dataset_id == ref.dataset_id
                 and state.mode == "current" for used in uses]
    return tuple(_known(used) for used in c._all(found, c.StateRef, "state_dependencies"))


def dependency_closure(ref: c.StateRef, dependencies: Dependencies) -> Tuple[c.StateRef, ...]:
    """Every state that one is made from, near or far, each once and the nearest first. It stops at the pinned ones. A
    state that is not there raises what ``dependencies`` does."""
    found: Dict[c.StateRef, None] = {}
    ref = _known(ref)
    waiting = [ref]
    while waiting:
        ahead: List[c.StateRef] = []
        for state in waiting:
            for used in _made_from(state, dependencies):
                if used != ref and used not in found:
                    found[used] = None
                    ahead.append(used)
        waiting = ahead
    return tuple(found)


def _touches(changed: c.StateRef, state: c.StateRef) -> bool:
    """Whether a change of one can be a change of the other. Only who has the steps knows their order, so a change of a
    dataset is taken for one of all its states that follow it."""
    if "pinned" in (changed.mode, state.mode):
        return same_state(changed, state)
    return changed.dataset_id == state.dataset_id


def is_affected(ref: c.StateRef, changed: c.StateRef, dependencies: Dependencies) -> bool:
    """Whether a state may be another one after a change. When its dependencies cannot be known, it may."""
    if _touches(changed, ref):
        return True
    try:
        return any(_touches(changed, state) for state in dependency_closure(ref, dependencies))
    except Exception:  # whatever went wrong there, nobody knows
        return True


def cache_key(spec: c.ValidationSpec, revisions: c.Revisions, options: Optional[Mapping[str, Any]] = None
              ) -> Optional[str]:
    """What tells whether a result can be used again: the same question about the same data. ``options`` is whatever
    else can change the answer (the engine, the versions of the packages). ``None`` when the revision of a side is not
    known: then no result is ever used again."""
    c._is(spec, c.ValidationSpec, "spec")
    c._is(revisions, c.Revisions, "revisions")
    if revisions.reference is None or revisions.working is None:
        return None
    text = c.canonical_json({"spec": canonical_digest(dump_spec(spec)), "reference": revisions.reference,
                             "working": revisions.working, "options": dict(options or {})})
    return hashlib.sha256(text.encode("utf-8", "surrogatepass")).hexdigest()
