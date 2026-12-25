"""Which engine each node of a workflow works in.

The closest setting wins: the node's (``config.engine``), then the one of the dataset it reads (``engine`` in a source
definition), then the workflow's (``execution.engine``, or the one the run is asked for) and then the default of whoever
runs it (a project, a preference). ``"inherit"``, or nothing, means the next one; past the last one it is ``"auto"``.

``"auto"`` never moves data from one engine to the other to go faster: a file is opened as everywhere in Databroom
(:func:`databroom.core.engine.select_engine`), a table given in memory stays as it is and every other node works in the
engine of its first input. With an explicit engine, every input is converted to it.
"""

from dataclasses import dataclass
from typing import Any, Dict, Mapping, Optional, Sequence

from databroom.core import engine as eng
from databroom.workflow.model import ENGINES, WorkflowDefinition, WorkflowError
from databroom.workflow.registry import PASSING_KINDS

INHERIT = "inherit"


@dataclass(frozen=True)
class EngineChoice:
    """The engine set for a node (``auto``, ``pandas`` or ``polars``) and where: ``node``, ``dataset``, ``workflow``,
    ``default``, or ``None`` when nothing sets one."""

    engine: str
    level: Optional[str]


def checked_engine(value: Any, what: str = "'engine'", node_id: Optional[str] = None,
                   code: str = "invalid_request") -> Optional[str]:
    """``value`` when it sets an engine; ``None`` when it leaves it to the next level."""
    if value is None or value == INHERIT:
        return None
    if value not in ENGINES:
        raise WorkflowError(code, f"{what} is one of {', '.join(ENGINES)}", node_id)
    return value


def resolve_engines(workflow: WorkflowDefinition, *, engine: Optional[str] = None,
                    default_engine: Optional[str] = None,
                    dataset_engines: Optional[Mapping[str, Optional[str]]] = None) -> Dict[str, EngineChoice]:
    """The engine set for every node that makes a table, by node id. An output and the nodes that choose a branch or
    check a table give the one they get.

    Args:
        engine: the one a run is asked for: it takes the place of the workflow's.
        default_engine: what applies when the workflow sets none.
        dataset_engines: node id of a source -> the engine of the dataset it reads; without one, the one in its
            ``config.definition``. It says nothing of a source that gives a snapshot.
    """
    given = dict(dataset_engines or {})
    own = checked_engine(engine) or checked_engine(workflow.document.get("execution", {}).get("engine"))
    shared = [("workflow", own), ("default", checked_engine(default_engine, "'default_engine'"))]
    found = {}
    for node in workflow.nodes:
        if node["kind"] in PASSING_KINDS and "snapshot" not in node:
            continue
        node_id, config = node["id"], node["config"]
        levels = [("node", checked_engine(config.get("engine"), f"Node '{node_id}': 'engine'", node_id,
                                          "invalid_config"))]
        if node["kind"] == "source" and "snapshot" not in node:
            definition = config.get("definition")
            value = given[node_id] if node_id in given else (definition.get("engine")
                                                             if isinstance(definition, Mapping) else None)
            levels.append(("dataset", checked_engine(value, f"Node '{node_id}': the 'engine' of its data", node_id,
                                                     "invalid_config")))
        found[node_id] = next((EngineChoice(value, level) for level, value in levels + shared if value is not None),
                              EngineChoice(eng.AUTO, None))
    return found


def working_engine(engine: str, inputs: Sequence[str]) -> str:
    """The engine a node works in, from the one set for it and those of its inputs in the order of its ports."""
    return inputs[0] if engine == eng.AUTO else engine
