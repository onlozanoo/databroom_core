"""Where the data of each source node comes from, and how it is read.

A source is a table given in memory, a file, or a *definition*::

    {"path": "loans.csv", "file_type": "csv", "read_options": {}, "sha256": "…", "engine": "polars",
     "steps": [...], "datasets": {"clients": {"path": "clients.csv"}}}

``steps`` is the history the file goes through (pipeline steps) and ``datasets`` the other files those steps read. It
is given to the run (``inputs``) or written in the node (``config.definition``).
"""

import datetime
import os
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable, Dict, List, Mapping, Optional, Sequence, Tuple

from databroom.core import custom
from databroom.core import engine as eng
from databroom.core import pipeline_io, registry
from databroom.core.broom import Broom
from databroom.core.execution import _apply_at, register_datasets
from databroom.core.snapshots import SnapshotInfo, file_sha256, verify_snapshot
from databroom.workflow.cache import digest
from databroom.workflow.model import WorkflowDefinition, WorkflowError
from databroom.workflow.registry import own_rule

_KEYS = {"path", "file_type", "read_options", "sha256", "steps", "datasets", "engine"}


def utc(seconds: float) -> str:
    """A moment (seconds since 1970) as ISO 8601 text."""
    return datetime.datetime.fromtimestamp(seconds, datetime.timezone.utc).isoformat(timespec="milliseconds")


class RunCancelled(Exception):
    """The run was given up in the middle of a node."""


@dataclass
class Source:
    node_id: str
    data: Any = None                       # a table given in memory
    path: Optional[str] = None
    file_type: Optional[str] = None
    read_options: Dict[str, Any] = field(default_factory=dict)
    sha256: Optional[str] = None
    steps: List[Dict[str, Any]] = field(default_factory=list)
    datasets: Dict[str, Dict[str, Any]] = field(default_factory=dict)
    engine: Optional[str] = None           # the one the data is worked in, when its definition says it

    def described(self) -> Dict[str, Any]:
        """What it reads, for the record of a run: its files as they are now and the steps they go through."""
        found = []
        for path in self.files:
            try:
                stat = os.stat(path)
            except OSError:  # it went away: reading it will say so
                found.append({"path": path, "bytes": None, "modified": None})
                continue
            found.append({"path": path, "bytes": stat.st_size, "modified": utc(stat.st_mtime)})
        return {"files": found, "steps": len(self.steps), "digest": None}

    def check_files(self) -> None:
        for path in self.files:
            if not os.path.isfile(path):
                raise FileNotFoundError(f"The file '{path}' was not found")

    def runs_functions(self) -> bool:
        """Whether its history runs a function of the user."""
        return any(isinstance(step, Mapping) and step.get("function") == custom.OPERATION
                   and step.get("enabled", True) is not False for step in self.steps)

    @property
    def files(self) -> List[str]:
        """Every file it reads."""
        own = [] if self.path is None else [self.path]
        return own + [value["path"] for value in self.datasets.values()]


def _options(given: Any) -> Dict[str, Any]:
    options = dict(given or {})
    options.pop("trust_pickle", None)  # never granted by data
    return options


def _located(node_id: str, path: Any, base: Optional[Path], needed: bool = True) -> str:
    target = Path(path)
    if base is not None and not target.is_absolute():
        target = base / target
    if needed and not target.is_file():
        raise WorkflowError("unresolved_source", f"Node '{node_id}': the file '{target}' was not found", node_id)
    return str(target.resolve())


def _wrong(node_id: str, code: str) -> WorkflowError:
    return WorkflowError(code, f"Node '{node_id}': give a table, a file or {{'path', 'file_type'?, "
                               "'read_options'?, 'sha256'?, 'steps'?, 'datasets'?, 'engine'?}", node_id)


def _history(node_id: str, value: Mapping[str, Any], base: Optional[Path],
             code: str, needed: bool = True) -> Tuple[List[Dict[str, Any]], Dict[str, Dict[str, Any]]]:
    """``(steps, datasets)`` of a definition."""
    steps, datasets = value.get("steps") or [], value.get("datasets") or {}
    if not isinstance(steps, (list, tuple)) or not isinstance(datasets, Mapping):
        raise _wrong(node_id, code)
    found = {}
    for alias, other in datasets.items():
        if isinstance(other, SnapshotInfo):
            other = other.source()
        if isinstance(other, (str, os.PathLike)):
            other = {"path": other}
        if not isinstance(other, Mapping) or not isinstance(other.get("path"), (str, os.PathLike)):
            raise _wrong(node_id, code)
        found[alias] = {**other, "path": _located(node_id, other["path"], base, needed),
                        "read_options": _options(other.get("read_options"))}
    return list(steps), found


def _source(node_id: str, value: Any, base: Optional[Path], code: str, needed: bool = True) -> Source:
    """``value`` (see the module) as a :class:`Source`; ``code``: the error when it is none of those."""
    if eng.is_dataframe(value):
        return Source(node_id, data=value)
    if isinstance(value, SnapshotInfo):
        value = value.source()
    if isinstance(value, (str, os.PathLike)):
        value = {"path": value}
    if not isinstance(value, Mapping) or not set(value) <= _KEYS or not isinstance(value.get("path"),
                                                                                   (str, os.PathLike)):
        raise _wrong(node_id, code)
    steps, datasets = _history(node_id, value, base, code, needed)
    return Source(node_id, path=_located(node_id, value["path"], base, needed),
                  file_type=value.get("file_type"), read_options=_options(value.get("read_options")),
                  sha256=value.get("sha256"), steps=steps,
                  datasets=datasets, engine=value.get("engine"))


def resolve_sources(workflow: WorkflowDefinition, plan: Sequence[str], inputs: Optional[Mapping[str, Any]],
                    base_dir: Any = None, may_fail: bool = False) -> Dict[str, Source]:
    """The source of every source node in ``plan``, before anything runs.

    ``inputs`` are looked up by node id and then by the name in ``config.source``; a name no source node has is
    refused. Without one, ``config.definition`` is used, its relative paths counted from ``base_dir``. A table, file
    or snapshot given for a node that has a definition goes through the history written there; a definition given as
    input replaces both.

    A file that is not there is refused, unless something was said for when a node fails: a rule of its own, or
    ``may_fail`` (the run goes on without it). It is then that node which fails, when its turn comes.
    """
    inputs = dict(inputs or {})
    sources = [node for node in workflow.nodes if node["kind"] == "source"]
    known = {node["id"] for node in sources} | {node["config"].get("source") for node in sources}
    unknown = sorted(str(key) for key in set(inputs) - known)
    if unknown:
        raise WorkflowError("invalid_request", f"There is no source '{unknown[0]}' in the workflow")
    base = None if base_dir is None else Path(base_dir)
    found = {}
    for node in sources:
        node_id, config = node["id"], node["config"]
        if node_id not in plan:
            continue
        needed = not (may_fail or own_rule(node))
        key = next((key for key in (node_id, config["source"]) if key in inputs), None)
        definition = config.get("definition")
        if key is not None:
            source = _source(node_id, inputs[key], None, "invalid_request", needed)
            if isinstance(definition, Mapping) and not isinstance(inputs[key], Mapping):
                source.steps, source.datasets = _history(node_id, definition, base, "invalid_config",
                                                          needed)
                source.engine = definition.get("engine")
        elif definition is not None:
            source = _source(node_id, definition, base, "invalid_config", needed)
        else:
            raise WorkflowError("unresolved_source", f"Node '{node_id}': give the input '{config['source']}'",
                                node_id)
        if config.get("state") == "original":
            source.steps = []
        found[node_id] = source
    return found


def pinned_datasets(workflow: WorkflowDefinition, plan: Sequence[str],
                    base_dir: Any = None) -> Dict[str, Dict[str, Dict[str, Any]]]:
    """The snapshots each subpipeline node in ``plan`` carries (node id -> alias -> source), before anything runs.
    Their relative paths are counted from ``base_dir``."""
    base = None if base_dir is None else Path(base_dir)
    found: Dict[str, Dict[str, Dict[str, Any]]] = {}
    for node in workflow.nodes:
        if node["kind"] != "subpipeline" or node["id"] not in plan:
            continue
        datasets = pipeline_io.migrate(node["config"]["pipeline"])["datasets"]
        found[node["id"]] = {
            alias: {**source, "path": _located(node["id"], source["path"], base),
                    "read_options": _options(source.get("read_options"))}
            for alias, source in datasets.items() if isinstance(source, dict) and source.get("sha256")}
    return found


def _runs_own_code(steps: Sequence[Any]) -> bool:
    """Whether a history runs functions or macros of the user (the internal operations of the registry)."""
    for step in steps:
        name = step.get("function") if isinstance(step, Mapping) else None
        if isinstance(name, str) and registry.exists(name) and registry.get(name).internal:
            return True
    return False


def source_key(source: Source, engine: str, sample_rows: Optional[int]) -> Optional[str]:
    """What identifies the data of a source, or ``None`` when nothing does: a table in memory, or a history with the
    user's own code, which may give something else each time and has to be allowed each time."""
    if source.data is not None or _runs_own_code(source.steps):
        return None
    others = {alias: {**value, "path": Path(value["path"]).suffix, "content": file_sha256(value["path"])}
              for alias, value in source.datasets.items()}
    return digest({"content": file_sha256(source.path), "extension": Path(source.path).suffix,
                   "file_type": source.file_type, "read_options": source.read_options, "steps": source.steps,
                   "datasets": others, "engine": engine, "sample_rows": sample_rows})


def load_source(source: Source, engine: str, sample_rows: Optional[int],
                cancel: Optional[Callable[[], bool]] = None) -> Tuple[Any, bool]:
    """``(table, is a sample)``. ``sample_rows``: read only the first rows and run the history on them (a preview);
    ``None``: all of them."""
    wanted = None if sample_rows is None else sample_rows + 1  # one more tells whether there are others
    if source.data is not None:
        data = source.data if engine == eng.AUTO else eng.convert(source.data, engine)
        data = eng.copy_df(data if wanted is None else eng.head(data, wanted))
    else:
        if source.sha256:
            verify_snapshot(source.path, source.sha256)
        options = dict(source.read_options)
        if wanted is not None:
            options["nrows"] = wanted
        data = Broom.from_file(source.path, source.file_type, engine=engine, **options).get_df()
    sample = sample_rows is not None and eng.shape(data)[0] > sample_rows
    if sample:
        data = eng.head(data, sample_rows)
    if not source.steps:
        return data, sample
    broom = Broom(data)
    register_datasets(broom, source.datasets)
    for index in range(len(source.steps)):
        if cancel is not None and cancel():
            raise RunCancelled
        _apply_at(broom, source.steps, index, sample)
    return broom.get_df(), sample
