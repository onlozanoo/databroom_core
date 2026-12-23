"""In what order, and how many at once, the nodes of a run work."""

import contextvars
import warnings
from concurrent.futures import FIRST_COMPLETED, Future, ThreadPoolExecutor, wait
from typing import AbstractSet, Any, Callable, Dict, List, Mapping, Sequence, Set

WAKE_SECONDS = 0.5  # how long Ctrl+C may take to be seen while the nodes work in other threads


def run_plan(plan: Sequence[str], depends: Mapping[str, AbstractSet[str]], *, parallel: int,
             settle: Callable[[str], bool], work: Callable[[str], Any], done: Callable[[str, Any], None],
             alone: AbstractSet[str] = frozenset(), room: Callable[[str], bool] = lambda name: True,
             halt: Callable[[], None] = lambda: None) -> None:
    """
    ``done(name, work(name))`` for every name of ``plan``, each after those it ``depends`` on, which come before it.

    ``settle``, ``done`` and ``room`` are called in the thread that calls this, one at a time; ``work`` too when only
    one can run, and in other threads (which see the same context variables) when several can.

    Args:
        settle: ``True`` when, at its turn, there is nothing to do for a name.
        alone: those that never run at the same time as another of them, and keep the order of the plan.
        room: whether one more fits, asked when something is running already: one always goes on.
        halt: called when something here raises (Ctrl+C, a callback), before waiting for what is running.
    """
    if parallel == 1:
        for name in plan:
            if not settle(name):
                done(name, work(name))
        return
    with warnings.catch_warnings():  # the engines change the filters, which are of all the threads
        _run_together(plan, depends, parallel, settle, work, done, alone, room, halt)


def _run_together(plan, depends, parallel, settle, work, done, alone, room, halt) -> None:
    waiting: List[str] = list(plan)
    finished: Set[str] = set()
    active: "Dict[Future[Any], str]" = {}

    def finish(name: str) -> None:
        waiting.remove(name)
        finished.add(name)

    def chosen() -> List[str]:
        """What starts now, in the order of the plan."""
        found: List[str] = []
        for name in list(waiting):
            if len(active) + len(found) >= parallel:
                break
            if name in active.values() or not depends[name] <= finished:
                continue
            if settle(name):
                finish(name)
                continue
            if name in alone and name != next(other for other in waiting if other in alone):
                continue
            if (active or found) and not room(name):
                continue
            found.append(name)
        return found

    with ThreadPoolExecutor(parallel, thread_name_prefix="databroom-node") as pool:
        try:
            while waiting:
                names = chosen()
                if len(names) == 1 and not active:  # nothing else can start until it ends
                    done(names[0], work(names[0]))
                    finish(names[0])
                    continue
                for name in names:
                    active[pool.submit(contextvars.copy_context().run, work, name)] = name
                if not active:
                    continue
                ended = wait(active, timeout=WAKE_SECONDS, return_when=FIRST_COMPLETED).done
                for future in sorted(ended, key=lambda item: plan.index(active[item])):
                    name = active[future]
                    done(name, future.result())
                    del active[future]
                    finish(name)
        except BaseException:
            halt()
            raise  # once the pool has waited for the others
