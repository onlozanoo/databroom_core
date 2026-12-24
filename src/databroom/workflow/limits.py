"""How much a run may use, and where each of its results may be kept.

The limits are the memory and the disk for results kept between runs (``memory_mb``, ``disk_mb``; ``0``: not used) and
how many nodes run at once (``parallel``). For each one the closest setting wins: what the run is asked for, then the
workflow's (``execution.limits``) and then the default of whoever runs it (a preference). They are what a run plans
with, not a wall: an operation takes the memory it needs while it works.

Where a result may be kept is said by its node (``cache``) or else by the workflow (``execution.cache_policy``):

- ``auto``: in memory while there is room, and on disk when it would take long to have it again.
- ``memory``: never on disk.
- ``disk``: always on disk too.
- ``off``: nowhere. The node is computed every time, and so is what comes from it: for what does not depend only on its
  inputs.

None of this changes what is computed, so none of it is part of the identity of a result.
"""

from dataclasses import dataclass
from typing import Any, Dict, Iterable, Mapping, Optional

from databroom.workflow.model import LIMITS, WorkflowDefinition, WorkflowError, limits_problem

DEFAULT_PARALLEL = 2
AUTO, MEMORY, DISK, OFF = "auto", "memory", "disk", "off"
_STRICTEST = (OFF, MEMORY, DISK, AUTO)
MB = 1024 * 1024


@dataclass(frozen=True)
class RunLimits:
    """What a run may use. ``memory_mb`` and ``disk_mb`` are ``None`` when nothing sets them: the size its cache was
    made with."""

    memory_mb: Optional[float] = None
    disk_mb: Optional[float] = None
    parallel: int = DEFAULT_PARALLEL


def _checked(limits: Any, what: str) -> Dict[str, Any]:
    if limits is None:
        return {}
    problem = limits_problem(limits, what)
    if problem is None:
        unknown = sorted(str(key) for key in set(limits) - set(LIMITS))
        problem = f"{what}: there is no limit '{unknown[0]}'; they are {', '.join(LIMITS)}" if unknown else None
    if problem is not None:
        raise WorkflowError("invalid_request", problem)
    return {key: value for key, value in limits.items() if value is not None}


def resolve_limits(workflow: WorkflowDefinition, *, limits: Optional[Mapping[str, Any]] = None,
                   default_limits: Optional[Mapping[str, Any]] = None) -> RunLimits:
    """The limits a run works with. ``limits``: the ones it is asked for, in place of the workflow's;
    ``default_limits``: what applies where the workflow sets none."""
    own = workflow.document.get("execution", {}).get("limits") or {}
    found = {**_checked(default_limits, "'default_limits'"),
             **{key: own[key] for key in LIMITS if own.get(key) is not None}, **_checked(limits, "'limits'")}
    return RunLimits(**found)


def resolve_cache_policies(workflow: WorkflowDefinition) -> Dict[str, str]:
    """Where the result of each node may be kept (``auto``, ``memory``, ``disk`` or ``off``), by node id."""
    shared = workflow.document.get("execution", {}).get("cache_policy") or AUTO
    return {node["id"]: node.get("cache") or shared for node in workflow.nodes}


def strictest(policies: Iterable[str]) -> str:
    """The policy for what several nodes do together."""
    found = set(policies)
    return next(policy for policy in _STRICTEST if policy in found)
