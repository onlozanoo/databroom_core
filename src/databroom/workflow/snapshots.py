"""Frozen nodes: a node with a ``snapshot`` gives the table kept in a file instead of computing it.

``snapshot`` in a node says which file, and where its table came from::

    {"path": "snapshots/3f….parquet", "file_type": "parquet", "sha256": "3f…", "rows": 12, "columns": 5,
     "engine": "pandas", "taken_at": "…", "origin": {"fingerprint": "…", "run_id": "run_…"}}

The rest of the node stays as it was, to go back to it, and to tell whether it would give something else now: that is
its *fingerprint*, made of what it does and of the content of everything it is made from. The names, the notes, the
engines and what is done when something fails are not part of it. Nothing deletes the file to make room: it is not the
cache.

:func:`publish_table` keeps a table in the same way for something outside the workflow, which can tell with the same
fingerprint when it is old.
"""

import copy
import os
import time
import uuid
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable, Dict, List, Mapping, Optional, Sequence

from databroom.core import engine as eng
from databroom.core import pipeline_io
from databroom.core.expr import free_names
from databroom.core.snapshots import FILE_TYPE, SUFFIX, SnapshotError, file_sha256, write_snapshot
from databroom.workflow import checks, loops
from databroom.workflow.branches import EXPECTED, SELECT, joins_branches
from databroom.workflow.cache import digest
from databroom.workflow.collected import COLLECTION
from databroom.workflow.decisions import DECISION_KINDS
from databroom.workflow.graph import frozen_nodes, incoming
from databroom.workflow.limits import DISK, MEMORY, resolve_cache_policies
from databroom.workflow.model import FOR_EACH, WorkflowDefinition, WorkflowError, parse_workflow
from databroom.workflow.parameters import own_values
from databroom.workflow.registry import ASSERT, EACH_TABLE, FALLBACK, VALUE
from databroom.workflow.show import SHOW
from databroom.workflow.sources import Source, resolve_source, utc


@dataclass(frozen=True)
class SnapshotState:
    """How the snapshot of a node stands. ``outdated``: the node would give something else now (its own configuration,
    something before it or a file changed since it was taken); ``None``: it cannot be told, because it comes from a
    table given in memory, or from data that is not there now. ``missing``: its file is not there."""

    outdated: Optional[bool]
    missing: bool


def set_snapshot(workflow: WorkflowDefinition, node_id: str,
                 snapshot: Optional[Mapping[str, Any]]) -> WorkflowDefinition:
    """The workflow with a node frozen at ``snapshot`` (see :func:`take_snapshot`), or live again (``None``)."""
    document = workflow.document
    node = next((item for item in document["definition"]["nodes"] if item["id"] == node_id), None)
    if node is None:
        raise WorkflowError("unknown_node", f"There is no node '{node_id}'", node_id)
    node.pop("snapshot", None)
    if snapshot is not None:
        node["snapshot"] = copy.deepcopy(dict(snapshot))
    return parse_workflow(document)


def as_it_runs(workflow: WorkflowDefinition) -> WorkflowDefinition:
    """The workflow with each frozen node as a source that nothing is connected to."""
    frozen = frozen_nodes(workflow)
    if not frozen:
        return workflow
    document, policies = workflow.document, resolve_cache_policies(workflow)
    definition = document["definition"]
    definition["nodes"] = [
        {"id": node["id"], "kind": "source", "config": {"source": node["id"]},
         # it is a file already: never written again
         "cache": MEMORY if policies[node["id"]] == DISK else policies[node["id"]]}
        if node["id"] in frozen else node for node in definition["nodes"]]
    definition["edges"] = [edge for edge in definition["edges"] if edge["to"]["node"] not in frozen]
    return parse_workflow(document)


def given_in(snapshot: Mapping[str, Any]) -> str:
    """The engine a snapshot is read in when nothing sets one: the one it was taken in."""
    return snapshot["engine"] if snapshot.get("engine") in (eng.PANDAS, eng.POLARS) else eng.AUTO


# ---------------------------------------------------------------------------
# What a node would give
# ---------------------------------------------------------------------------

def _does(steps: Sequence[Any]) -> List[Any]:
    """What steps do: without the ones that are disabled, their ids and what is written about them."""
    return [[step["function"], list(step.get("args") or []), dict(step.get("kwargs") or {})] for step in steps
            if step.get("enabled", True) is not False]


class _Fingerprints:
    """The fingerprint of the nodes of a workflow, from what its ``sources`` read (``None``: not known). Of those
    inside a loop, from what goes ``into_round`` and the name of its value, the ``variable``."""

    def __init__(self, workflow: WorkflowDefinition, sources: Mapping[str, Optional[Source]],
                 into_round: Optional[Mapping[str, str]] = None, variable: Optional[str] = None):
        self.into_round = into_round or {}
        self.variable = variable
        self.workflow = workflow
        self.nodes = {node["id"]: node for node in workflow.nodes}
        self.into = incoming(workflow)
        self.sources = sources
        self.found: Dict[str, Optional[str]] = {}

    def of(self, node_id: str) -> Optional[str]:
        """What the node would give if it were live: a loop, by the first of its tables."""
        node = self.nodes[node_id]
        if node["kind"] == FOR_EACH:
            return self._by(node, loops.main_output(node))
        return self._once(node_id, lambda: self._made(node))

    def _once(self, name: str, make: Callable[[], Optional[str]]) -> Optional[str]:
        if name not in self.found:
            self.found[name] = None  # for a cycle, which gives nothing
            try:
                self.found[name] = make()
            except (KeyError, TypeError, ValueError, AttributeError):  # its configuration is not finished
                pass
        return self.found[name]

    def _by(self, node: Dict[str, Any], port: str) -> Optional[str]:
        """What a loop gives by one of its outputs."""
        return self._once(f"{node['id']}\0{port}", lambda: self._looped(node, port))

    def given(self, node_id: str) -> Optional[str]:
        """What the node gives to the ones after it."""
        node = self.nodes.get(node_id)
        if node is None:
            return None
        return digest({"snapshot": node["snapshot"]["sha256"]}) if "snapshot" in node else self.of(node_id)

    def _through(self, end: Mapping[str, str]) -> Optional[str]:
        """What comes out of one of the outputs of a node. An ``assert`` lets its table go by, or nothing."""
        node_id, port = end["node"], end["port"]
        kind = self.nodes.get(node_id, {}).get("kind")
        if kind == FOR_EACH and "snapshot" not in self.nodes[node_id]:
            return self._by(self.nodes[node_id], port)
        if kind == ASSERT and port != checks.REPORT:
            name = f"{node_id}\0{port}"
            if name not in self.found:
                self.found[name] = None  # for a cycle
                edges = self.into[node_id].get("input")
                self.found[name] = self._through(edges[0]["from"]) if edges else None
            return self.found[name]
        given = self.given(node_id)
        return digest({"port": port, "of": given}) if given and kind in (*DECISION_KINDS, ASSERT) else given

    def _looped(self, node: Dict[str, Any], port: str) -> Optional[str]:
        config, over = node["config"], node["config"]["over"]
        gets = {name: [self._through(edge["from"]) for edge in edges]
                for name, edges in self.into[node["id"]].items()}
        if not gets or any(given is None for found in gets.values() for given in found):
            return None
        names = loops.table_names(node, self.nodes, self.into[node["id"]][EACH_TABLE.name]) if (
            over["kind"] == loops.TABLES) else None
        each = digest({"rounds": {key: value for key, value in over.items() if key != "names"}, "names": names,
                       "of": gets.get("input", gets.get(EACH_TABLE.name))})
        inside = _Fingerprints(loops.body_of(self.workflow, node), {}, {
            loops.ROUND: each, **{name: given[0] for name, given in gets.items() if name.startswith(loops.TABLE)}},
            config["variable"])
        giving = [inner for inner in loops.inner_nodes(node) if inner["kind"] in loops.GIVING_KINDS]
        if port != loops.SUMMARY:
            giving = [inner for inner in giving if loops.OUT + inner["id"] == port]
        found = [[None if inner["kind"] == SHOW else {
            key: value for key, value in inner["config"].items() if key != "name" or port == loops.SUMMARY},
                  inside.of(inner["id"])] for inner in giving]
        if not found or any(given is None for _, given in found):
            return None
        return digest({"loop": each, "gives": sorted(found, key=str), "summary": port == loops.SUMMARY})

    def _of_round(self, source: Mapping[str, Any]) -> bool:
        """Whether a value that is not known yet is that of the round, or is made from it."""
        names = {source["parameter"]} if "parameter" in source else free_names(source["expression"])
        return self.variable is not None and names <= {self.variable}

    def _made(self, node: Dict[str, Any]) -> Optional[str]:
        config = node["config"]
        if node["kind"] == "source":
            return self._read(self.sources.get(node["id"]))
        if node["kind"] == loops.LOOP_INPUT:
            return self.into_round.get(config.get("input", loops.ROUND))
        bound = node.get("bindings") or {}
        waiting = {target: source for target, source in bound.items()
                   if "parameter" in source or "expression" in source}
        if not all(map(self._of_round, waiting.values())):  # it has no value
            return None
        inputs = [[port, self._through(edge["from"])]
                  for port, edges in sorted(self.into[node["id"]].items()) if port != FALLBACK
                  for edge in edges]
        inputs += [[f"round:{target}", source.get("expression", "")] for target, source in sorted(waiting.items())]
        if any(given is None for _, given in inputs) or not inputs and node["kind"] not in (COLLECTION, SHOW):
            return None
        if node["kind"] == "output":  # the table it gets
            return inputs[0][1]
        if node["kind"] in (*DECISION_KINDS, ASSERT, COLLECTION, SHOW):
            # the names of the nodes that give it values, and of what it gives, are not part of what it does
            values = {target: source for target, source in bound.items() if "node" not in source}
            does_it = {key: value for key, value in config.items() if key != "name" or node["kind"] != COLLECTION}
            return digest({"looks": [node["kind"], does_it], "bindings": values, "inputs": inputs})
        if node["kind"] == SELECT:
            return digest({"select": [bool(config.get("optional")), config.get(EXPECTED)], "inputs": inputs})
        if node["kind"] == VALUE:
            return digest({"value": [config["measure"], config.get("column"), config["type"]], "inputs": inputs})
        if node["kind"] == "subpipeline":
            document = pipeline_io.migrate(config["pipeline"])
            does: Dict[str, Any] = {"steps": _does(document["steps"]), "datasets": {
                alias: source["sha256"] for alias, source in document["datasets"].items()
                if isinstance(source, dict) and source.get("sha256")}}
        else:
            does = {"steps": _does([{**config, "function": config["operation"]}]),
                    **({"without_branches": config.get(EXPECTED)} if joins_branches(node) else {})}
        return digest({**does, "inputs": inputs})

    @staticmethod
    def _read(source: Optional[Source]) -> Optional[str]:
        if source is None or source.path is None:
            return None
        try:
            return digest({
                "content": source.sha256 or file_sha256(source.path), "extension": Path(source.path).suffix.lower(),
                "file_type": source.file_type, "read_options": source.read_options, "steps": _does(source.steps),
                "datasets": {alias: [other.get("sha256") or file_sha256(other["path"]), other.get("file_type"),
                                     other["read_options"]] for alias, other in source.datasets.items()}})
        except OSError:  # one of its files is not there
            return None


def _before(workflow: WorkflowDefinition, node_id: str) -> List[str]:
    """The node and all it is made from: nothing of what is before a frozen one."""
    frozen = frozen_nodes(workflow)
    into = incoming(workflow)
    found, pending = [node_id], [node_id]
    while pending:
        for port, edges in into.get(pending.pop(), {}).items():
            for origin in (edge["from"]["node"] for edge in edges if port != FALLBACK):
                if origin not in found:
                    found.append(origin)
                    if origin not in frozen:
                        pending.append(origin)
    return found


def _now(workflow: WorkflowDefinition, node_ids: Sequence[str], inputs: Optional[Mapping[str, Any]],
         base: Optional[Path]) -> _Fingerprints:
    """The fingerprints of ``node_ids`` with the data there is and the values the workflow has by itself."""
    workflow = own_values(workflow)[0]
    needed = {origin for node_id in node_ids for origin in _before(workflow, node_id)}
    sources: Dict[str, Optional[Source]] = {}
    for node in workflow.nodes:
        if node["kind"] == "source" and node["id"] in needed:
            try:
                sources[node["id"]] = resolve_source(node, inputs or {}, base)
            except (WorkflowError, KeyError):  # nobody gave it, or it is not there
                sources[node["id"]] = None
    return _Fingerprints(workflow, sources)


def node_fingerprint(workflow: WorkflowDefinition, node_id: str, *, inputs: Optional[Mapping[str, Any]] = None,
                     base_dir: Any = None, live: bool = True) -> Optional[str]:
    """
    The fingerprint of what a node would give now if it were live, or ``None`` when it cannot be told: what goes in
    ``origin.fingerprint`` of a snapshot made from a table that is known to be that one. With ``live=False``, of what
    it gives as it is, which for a frozen node is its snapshot: what :func:`publish_table` notes. The other arguments
    are those of :func:`snapshot_states`.
    """
    if not any(node["id"] == node_id for node in workflow.nodes):
        raise WorkflowError("unknown_node", f"There is no node '{node_id}'", node_id)
    now = _now(workflow, [node_id], inputs, None if base_dir is None else Path(base_dir))
    return now.of(node_id) if live else now.given(node_id)


def snapshot_states(workflow: WorkflowDefinition, *, inputs: Optional[Mapping[str, Any]] = None,
                    base_dir: Any = None) -> Dict[str, SnapshotState]:
    """
    How the snapshot of each frozen node stands, by node id. Nothing is run, but the files its data would come from are
    read to tell whether they are the same.

    Args:
        inputs: the data of the sources, as in :func:`run_workflow`.
        base_dir: where the relative paths of the workflow start (the folder of its file).
    """
    frozen = [node for node in workflow.nodes if "snapshot" in node]
    base = None if base_dir is None else Path(base_dir)
    now = _now(workflow, [node["id"] for node in frozen], inputs, base)
    states = {}
    for node in frozen:
        snapshot = node["snapshot"]
        taken = snapshot.get("origin", {}).get("fingerprint")
        would = now.of(node["id"]) if taken else None
        path = Path(snapshot["path"]) if base is None else base / snapshot["path"]
        states[node["id"]] = SnapshotState(None if would is None else would != taken, not path.is_file())
    return states


def _kept(result: Any, node_id: str, folder: Any, base_dir: Any, fingerprint: Optional[str],
          table: Any) -> Dict[str, Any]:
    """Write a table of a run as a file of ``folder`` named by its content, and say what it is."""
    try:
        directory = Path(folder)
        directory.mkdir(parents=True, exist_ok=True)
        written = directory / f".{uuid.uuid4().hex}{SUFFIX}"
        info = write_snapshot(table, str(written))
        path = directory / f"{info.sha256}{SUFFIX}"
        try:
            os.replace(written, path)
        finally:
            written.unlink(missing_ok=True)
    except (OSError, SnapshotError) as exc:
        raise WorkflowError("snapshot_failed", f"Node '{node_id}': its table could not be written: {exc}",
                            node_id) from exc
    return {"path": str(path.resolve()) if base_dir is None else Path(os.path.relpath(path, base_dir)).as_posix(),
            "file_type": FILE_TYPE, "sha256": info.sha256, "rows": info.rows, "columns": info.columns,
            "engine": info.engine, "taken_at": utc(time.time()),
            "origin": {"fingerprint": fingerprint, "run_id": result.run_id}}


def _table(result: Any, node_id: str) -> Any:
    """The table of a node: of a loop, always the first of those it gives."""
    node: Dict[str, Any] = next((item for item in result._ran[0].nodes if item["id"] == node_id), {})
    live = node.get("kind") == FOR_EACH and "snapshot" not in node
    return result.data(node_id, port=loops.main_output(node) if live else None)


def _read_otherwise(result: Any, origin: str) -> bool:
    """Whether the files of a source are not the ones the run read."""
    sources = result._ran[1]
    return origin in sources and sources[origin].described()["files"] != result.sources[origin]["files"]


def take_snapshot(result: Any, node_id: str, folder: Any, *, base_dir: Any = None) -> Dict[str, Any]:
    """
    Keep what a node gave in a full run as a file of ``folder``, named by its content. Returns what goes in the
    ``snapshot`` of the node (:func:`set_snapshot`), which also says where the table came from.

    Args:
        result: the :class:`RunResult` of the run. Its workflow is not changed.
        folder: it is made if it is not there. A file with the same content is used as it is.
        base_dir: the folder of the workflow's file: ``path`` is relative to it. Without it, ``path`` is absolute.

    Raises:
        WorkflowError: ``invalid_request`` (a preview, a node that gives the table it gets, as an output or one that
            decides or checks, a loop that gives more than one table, or one that gave a snapshot already), ``no_data``
            or ``not_kept`` (see :meth:`RunResult.data`), ``fallback_used`` (the node, or one before it, failed and
            something else was used in its place, or some rounds of a loop failed), ``changed`` (a file it comes from
            is not the one that was read) or ``snapshot_failed`` (the table cannot be written).
    """
    workflow, sources = result._ran
    node = next((item for item in workflow.nodes if item["id"] == node_id), {})
    if result.mode != "full":
        raise WorkflowError("invalid_request", "A snapshot holds every row: take it from a full run", node_id)
    if node.get("kind") == "output":
        raise WorkflowError("invalid_request", f"Node '{node_id}': an output gives the table it gets; freeze the node "
                                               "before it", node_id)
    if node.get("kind") in (*DECISION_KINDS, ASSERT):
        raise WorkflowError("invalid_request", f"Node '{node_id}' has to look at the table each time; freeze the node "
                                               "before it", node_id)
    if "snapshot" in node:
        raise WorkflowError("invalid_request", f"Node '{node_id}' gave its snapshot in this run: run it live to take "
                                               "another", node_id)
    if node.get("kind") == FOR_EACH:
        if list(loops.given_types(node).values()) != ["dataset", "dataset"]:
            raise WorkflowError("invalid_request", f"Node '{node_id}': a snapshot holds one table, so only a loop that "
                                                   "gives a single table can be frozen", node_id)
        if any(edge["from"] == {"node": node_id, "port": loops.SUMMARY} for edge in workflow.edges):
            raise WorkflowError("invalid_request", f"Node '{node_id}': another node uses its summary, which would not "
                                                   "be there if it were frozen", node_id)
    table = _table(result, node_id)
    for origin in _before(workflow, node_id):
        if result.nodes[origin].failed_rounds:
            raise WorkflowError("fallback_used", f"Some rounds of '{origin}' failed: what it gave is only a part of "
                                                 "what the workflow says", origin)
        if result.nodes[origin].fallback is not None:
            raise WorkflowError("fallback_used", f"Node '{origin}' failed and something else was used in its place: it "
                                                 "is not what the workflow says", origin)
        if _read_otherwise(result, origin):
            raise WorkflowError("changed", f"The data of '{origin}' changed after the run: run it again", origin)
    return _kept(result, node_id, folder, base_dir, _Fingerprints(workflow, sources).of(node_id), table)


def publish_table(result: Any, node_id: str, folder: Any, *, allow_partial: bool = False) -> Dict[str, Any]:
    """
    Keep the table a node or an output gave in a successful full run as a Parquet file of ``folder``, named by its
    content, to use it as data outside the workflow. Returns what :func:`take_snapshot` does, with the whole ``path``.
    ``origin.fingerprint`` is the one :func:`node_fingerprint` gives with ``live=False`` while the node would give that
    same table; it is ``None`` when that will not be possible to tell, because something else was used in the place of
    a node that failed, some rounds of a loop failed, or a file it comes from changed after the run.

    Args:
        allow_partial: also from a ``"partial"`` run, where something the node does not depend on failed.

    Raises:
        WorkflowError: ``not_publishable`` (a preview, or a run that did not succeed or did only in part), ``no_data``
            or ``not_kept`` (see :meth:`RunResult.data`), or ``snapshot_failed`` (the table cannot be written).
    """
    if result.mode != "full" or result.status != "success" and not (allow_partial and result.status == "partial"):
        raise WorkflowError("not_publishable", "Only the results of a successful full run are published", node_id)
    table = _table(result, node_id)
    workflow, sources = result._ran
    made_from = [node_id] if node_id in frozen_nodes(workflow) else _before(workflow, node_id)
    exact = not any(result.nodes[origin].fallback is not None or result.nodes[origin].failed_rounds
                    or _read_otherwise(result, origin) for origin in made_from)
    return _kept(result, node_id, folder, None, _Fingerprints(workflow, sources).given(node_id) if exact else None,
                 table)
