"""Running a workflow: the nodes it needs, one after another, each with the operations of the catalog."""

import time
import uuid
from dataclasses import dataclass, field
from typing import Any, Callable, Dict, List, Mapping, Optional, Sequence, Tuple

from databroom.core import custom, pipeline_io
from databroom.core import engine as eng
from databroom.core import registry
from databroom.core.broom import Broom
from databroom.core.execution import DEFAULT_SAMPLE_ROWS, _apply_at, register_datasets
from databroom.core.snapshots import file_sha256
from databroom.workflow.cache import MemoryCache, digest, semantic_digest
from databroom.workflow.engines import EngineChoice, resolve_engines, working_engine
from databroom.workflow.graph import descendants, input_edges, plan_nodes, validate_graph
from databroom.workflow.model import WorkflowDefinition, WorkflowError
from databroom.workflow.registry import ports_of
from databroom.workflow.sources import (RunCancelled, Source, load_source, pinned_datasets, resolve_sources,
                                       source_key)

RUN_MODES = ("full", "preview")
RUNNABLE_KINDS = ("source", "operation", "combine", "validation", "custom", "subpipeline", "output")

SUCCESS = "success"
FAILED = "failed"
BLOCKED = "blocked"      # it depends on a node that failed
NOT_RUN = "not_run"      # left out because the run stopped at another node's failure
CANCELLED = "cancelled"
RUNNING = "running"        # only said to ``progress``, while a node runs


@dataclass
class NodeRun:
    """What happened to one node. ``sample``: its rows come from only the first rows of a source; ``approximate``: and
    they may not be those of the whole data, because something on the way looks at other rows (a join, an aggregation,
    a ranking, your own code) instead of at each row by itself. ``engine``: the one
    it worked in, and ``conversions`` the inputs that came in the other one, or the table given to a source:
    ``{"port", "node", "from", "to", "rows"}``."""

    node_id: str
    status: str
    rows: Optional[int] = None
    columns: Optional[List[Dict[str, str]]] = None
    sample: bool = False
    approximate: bool = False
    cached: bool = False
    engine: Optional[str] = None
    conversions: List[Dict[str, Any]] = field(default_factory=list)
    seconds: float = 0.0
    code: Optional[str] = None
    message: Optional[str] = None
    error: Optional[BaseException] = field(default=None, repr=False)  # what was raised (not part of to_dict)

    def to_dict(self) -> Dict[str, Any]:
        return {"node_id": self.node_id, "status": self.status, "rows": self.rows, "columns": self.columns,
                "sample": self.sample, "approximate": self.approximate, "cached": self.cached, "engine": self.engine,
                "conversions": [dict(item) for item in self.conversions], "seconds": self.seconds,
                "code": self.code, "message": self.message}


@dataclass
class RunResult:
    """One run: ``nodes`` in the order they were planned, ``outputs`` (node id -> name) the results that can be
    published and ``source_files`` what was read. ``digest`` is :func:`semantic_digest` of what ran."""

    run_id: str
    workflow_id: str
    digest: str
    mode: str
    scope: str
    targets: Tuple[str, ...]
    status: str
    nodes: Dict[str, NodeRun]
    outputs: Dict[str, str]
    source_files: Tuple[str, ...]
    seconds: float = 0.0
    _tables: Dict[str, Any] = field(default_factory=dict, init=False, repr=False)

    def data(self, node_id: str, offset: int = 0, limit: Optional[int] = None):
        """A copy of the rows a node gave, or of ``limit`` of them from ``offset``."""
        if node_id not in self._tables:
            raise WorkflowError("no_data", f"Node '{node_id}' has no data in this run", node_id)
        if offset < 0 or (limit is not None and limit < 0):
            raise _request_error("'offset' and 'limit' are 0 or more")
        table = self._tables[node_id]
        if offset or limit is not None:
            table = (table.slice(offset, limit) if eng.is_polars(table)
                     else table.iloc[offset:None if limit is None else offset + limit])
        return eng.copy_df(table)

    def to_dict(self) -> Dict[str, Any]:
        """The run as JSON data, without the tables."""
        return {"run_id": self.run_id, "workflow_id": self.workflow_id, "digest": self.digest, "mode": self.mode,
                "scope": self.scope, "targets": list(self.targets), "status": self.status,
                "seconds": self.seconds, "outputs": dict(self.outputs),
                "nodes": [node.to_dict() for node in self.nodes.values()]}


def _request_error(message: str) -> WorkflowError:
    return WorkflowError("invalid_request", message)


Inputs = List[Tuple[str, Any, bool]]  # (port, table, is a sample) of each connection, in the order of the ports


def _started(inputs: Inputs) -> Tuple[Broom, List[str], bool]:
    """A Broom on the first input (all of them are in the same engine), with the others registered as datasets (a
    ``ref:<alias>`` port under its alias), the aliases of those that are not ``ref:`` ones and whether any input is a
    sample."""
    broom = Broom(eng.copy_df(inputs[0][1]))
    aliases: List[str] = []
    for port, table, _ in inputs[1:]:
        named = port.startswith("ref:")
        alias = port[len("ref:"):] if named else f"_input{len(aliases) + 1}"
        broom.pipeline.datasets.add(alias, eng.copy_df(table))
        if not named:
            aliases.append(alias)
    return broom, aliases, any(sampled for _, _, sampled in inputs)


def _run_operation(node: Dict[str, Any], inputs: Inputs) -> Tuple[Any, bool]:
    """The operation of the node on its inputs: the first is the table it changes, the others the datasets it
    names."""
    config = node["config"]
    spec = registry.get(config["operation"])
    params = dict(spec.bind(config.get("args", []), config.get("kwargs", {})))
    broom, aliases, sample = _started(inputs)
    datasets = spec.dataset_params()
    if datasets and aliases:
        params[datasets[0].name] = aliases if datasets[0].kind == "datasets" else aliases[0]
    # on a sample, an operation that names rows by position works on those it has
    _apply_at(broom, [{"function": spec.name, "args": [], "kwargs": params}], 0, sample)
    return broom.get_df(), sample


def _run_subpipeline(node: Dict[str, Any], inputs: Inputs, pinned: Dict[str, Dict[str, Any]],
                     cancel: Optional[Callable[[], bool]]) -> Tuple[Any, bool]:
    """The steps of the node's pipeline on its input, with the connected datasets and the snapshots it carries."""
    steps = pipeline_io.migrate(node["config"]["pipeline"])["steps"]
    broom, _, sample = _started(inputs)
    register_datasets(broom, pinned)
    for index in range(len(steps)):
        if cancel is not None and cancel():
            raise RunCancelled
        _apply_at(broom, steps, index, sample)
    return broom.get_df(), sample


def _identity(node: Dict[str, Any], pinned: Dict[str, Dict[str, Any]]) -> Optional[Dict[str, Any]]:
    """What a node does, for the cache; ``None`` when it runs a user's own code, which may give something else each
    time and has to be allowed each time."""
    config = node["config"]
    if node["kind"] == "subpipeline":
        document = pipeline_io.migrate(config["pipeline"])
        if any(step["function"] == custom.OPERATION for step in document["steps"]):
            return None
        return {"steps": document["steps"], "datasets": document["datasets"],
                "files": {alias: file_sha256(source["path"]) for alias, source in pinned.items()}}
    if config["operation"] == custom.OPERATION:
        return None
    return {"operation": config["operation"], "args": config.get("args", []), "kwargs": config.get("kwargs", {})}


def _looks_at_other_rows(node: Dict[str, Any], source: Optional[Source]) -> bool:
    """Whether what a node gives for the first rows may not be what it gives for them within all the rows."""
    config = node["config"]
    if node["kind"] == "source":
        steps = source.steps if source is not None else []
    elif node["kind"] == "subpipeline":
        steps = pipeline_io.migrate(config["pipeline"])["steps"]
    elif node["kind"] == "combine":
        return True
    else:
        steps = [{"function": config["operation"], "args": config.get("args", []), "kwargs": config.get("kwargs", {})}]
    for step in steps:
        if step.get("enabled", True) is False:
            continue
        spec = registry.get(step["function"])
        if not spec.is_row_local(spec.bind(step.get("args") or [], step.get("kwargs") or {})):
            return True
    return False


def run_workflow(workflow: WorkflowDefinition, *, inputs: Optional[Mapping[str, Any]] = None, scope: str = "all",
                 targets: Sequence[str] = (), mode: str = "full", sample_rows: int = DEFAULT_SAMPLE_ROWS,
                 engine: Optional[str] = None, default_engine: Optional[str] = None,
                 cache: Optional[MemoryCache] = None, cancel: Optional[Callable[[], bool]] = None,
                 base_dir: Any = None, progress: Optional[Callable[[str, str], None]] = None) -> RunResult:
    """
    Run a workflow, or the part of it that ``scope`` and ``targets`` need (see :func:`plan_nodes`).

    Args:
        inputs: the data of the source nodes, by node id or by their ``config.source``: a table, a file path, a
            snapshot or a source definition (``{"path", "file_type"?, "read_options"?, "sha256"?, "steps"?,
            "datasets"?, "engine"?}``). Without one, a source uses its ``config.definition``.
        mode: ``"full"`` reads every row; ``"preview"`` only the first ``sample_rows`` of each source.
        engine: ``"pandas"``, ``"polars"`` or ``"auto"``, in place of the workflow's; ``None``: the workflow's. The
            nodes and the source definitions that set their own keep it (see :func:`resolve_engines`).
        default_engine: the one used when the workflow sets none (``"inherit"``).
        cache: a :class:`MemoryCache` shared between runs.
        cancel: called before each node (and each step of a source's history): ``True`` gives the run up.
        progress: called with a node's id and ``"running"`` before it runs, and with its status after.
        base_dir: where relative paths in the workflow's definitions start (the folder of its file).

    Raises:
        WorkflowError: nothing ran: the graph cannot run, a node kind is not supported, a source cannot be found
            or the request is wrong. A node that fails while running is reported in the result instead.
    """
    started = time.perf_counter()
    if mode not in RUN_MODES:
        raise _request_error(f"'mode' is one of {', '.join(RUN_MODES)}")
    if mode == "preview" and (not isinstance(sample_rows, int) or isinstance(sample_rows, bool) or sample_rows < 1):
        raise _request_error("'sample_rows' must be a whole number, 1 or more")
    resolve_engines(workflow, engine=engine, default_engine=default_engine)  # a wrong one, before anything else
    plan = plan_nodes(workflow, scope=scope, targets=targets)
    validate_graph(workflow, node_ids=plan)
    nodes = {node["id"]: node for node in workflow.nodes}
    for node_id in plan:
        if nodes[node_id]["kind"] not in RUNNABLE_KINDS:
            raise WorkflowError("unsupported_capability",
                                f"Node '{node_id}': '{nodes[node_id]['kind']}' nodes cannot run yet", node_id)
    sources = resolve_sources(workflow, plan, inputs, base_dir)
    pinned = pinned_datasets(workflow, plan, base_dir)
    engines = resolve_engines(workflow, engine=engine, default_engine=default_engine,
                              dataset_engines={node_id: source.engine for node_id, source in sources.items()})
    run = _Run(workflow, sources, pinned, engines, None if mode == "full" else sample_rows, cache, cancel)

    results: Dict[str, NodeRun] = {}
    status = SUCCESS
    left_out: frozenset = frozenset()
    for node_id in plan:
        if status == FAILED:
            results[node_id] = NodeRun(node_id, BLOCKED if node_id in left_out else NOT_RUN)
        elif status == CANCELLED or run.given_up():
            status = CANCELLED
            results[node_id] = NodeRun(node_id, CANCELLED)
        else:
            if progress is not None:
                progress(node_id, RUNNING)
            results[node_id] = result = run.node(nodes[node_id])
            if result.status == FAILED:
                status, left_out = FAILED, descendants(workflow, [node_id])
            elif result.status == CANCELLED:
                status = CANCELLED
        if progress is not None:
            progress(node_id, results[node_id].status)
    if status == SUCCESS and run.given_up():  # given up while the last node ran
        status = CANCELLED
    outputs = {node_id: nodes[node_id]["config"]["name"] for node_id, result in results.items()
               if nodes[node_id]["kind"] == "output" and result.status == SUCCESS}
    files = tuple(dict.fromkeys([path for source in sources.values() for path in source.files]
                                + [item["path"] for items in pinned.values() for item in items.values()]))
    result = RunResult(f"run_{uuid.uuid4().hex[:12]}", workflow.id, semantic_digest(workflow), mode, scope,
                       tuple(targets), status, results, outputs if status == SUCCESS else {}, files,
                       time.perf_counter() - started)
    result._tables = run.tables
    return result


class _Run:
    """The tables and identities of one run, node by node."""

    def __init__(self, workflow: WorkflowDefinition, sources: Dict[str, Source],
                 pinned: Dict[str, Dict[str, Dict[str, Any]]], engines: Dict[str, EngineChoice],
                 sample_rows: Optional[int], cache: Optional[MemoryCache], cancel: Optional[Callable[[], bool]]):
        self.workflow = workflow
        self.sources = sources
        self.pinned = pinned
        self.engines = engines
        self.sample_rows = sample_rows
        self.cache = cache
        self.cancel = cancel
        self.tables: Dict[str, Any] = {}
        self.samples: Dict[str, bool] = {}
        self.approximate: Dict[str, bool] = {}
        self.keys: Dict[str, Optional[str]] = {}
        self.conversions: Dict[str, List[Dict[str, Any]]] = {}

    def given_up(self) -> bool:
        return self.cancel is not None and bool(self.cancel())

    def node(self, node: Dict[str, Any]) -> NodeRun:
        node_id = node["id"]
        started = time.perf_counter()
        try:
            table, sample, cached = self._output(node) if node["kind"] == "output" else self._computed(node)
        except RunCancelled:
            return NodeRun(node_id, CANCELLED, conversions=self.conversions.get(node_id, []))
        except Exception as exc:  # engines and operations raise many types: the node failed
            return NodeRun(node_id, FAILED, seconds=time.perf_counter() - started, code="execution_failed",
                           message=str(exc), error=exc, conversions=self.conversions.get(node_id, []))
        self.tables[node_id] = table
        self.samples[node_id] = sample
        self.approximate[node_id] = sample and self._approximate(node)
        columns = [{"name": str(name), "dtype": str(dtype)}
                   for name, dtype in zip(eng.columns(table), eng.column_dtypes(table))]
        return NodeRun(node_id, SUCCESS, rows=eng.shape(table)[0], columns=columns, sample=sample,
                       approximate=self.approximate[node_id], cached=cached,
                       engine=eng.detect_backend(table), conversions=self.conversions.get(node_id, []),
                       seconds=time.perf_counter() - started)

    def _inputs(self, node: Dict[str, Any], ports: Sequence[str]) -> List[Tuple[str, str]]:
        """``(port, node it comes from)`` of every connection into the node, in the order they are used."""
        edges = input_edges(self.workflow, node["id"])
        return [(port, edge["from"]["node"]) for port in ports for edge in edges.get(port, [])]

    def _note(self, node_id: str, tables: Sequence[Tuple[str, Optional[str], Any]], engine: str) -> None:
        """Keep which of ``(port, node it comes from, table)`` are in the other engine than ``engine``."""
        self.conversions[node_id] = [
            {"port": port, "node": origin, "from": eng.detect_backend(table), "to": engine, "rows": eng.shape(table)[0]}
            for port, origin, table in tables if eng.detect_backend(table) != engine]

    def _approximate(self, node: Dict[str, Any]) -> bool:
        """For a node made from a sample."""
        ports = [port.name for port in ports_of(node)[0]]
        if any(self.approximate[origin] for _, origin in self._inputs(node, ports)):
            return True
        return node["kind"] != "output" and _looks_at_other_rows(node, self.sources.get(node["id"]))

    def _output(self, node):
        origin = self._inputs(node, ["input"])[0][1]
        return self.tables[origin], self.samples[origin], False

    def _computed(self, node):
        """A node that makes a table: from the cache when it was made before from the same things."""
        engine = self.engines[node["id"]].engine
        if node["kind"] == "source":
            source = self.sources[node["id"]]
            if source.data is not None and engine != eng.AUTO:
                self._note(node["id"], [("dataset", None, source.data)], engine)
            key = source_key(source, engine, self.sample_rows) if self.cache is not None else None
        else:
            origins = self._inputs(node, [port.name for port in ports_of(node)[0]])
            engine = working_engine(engine, [eng.detect_backend(self.tables[origin]) for _, origin in origins])
            self._note(node["id"], [(port, origin, self.tables[origin]) for port, origin in origins], engine)
            made_from = [[port, self.keys.get(origin)] for port, origin in origins]
            key = None
            if self.cache is not None and all(item[1] is not None for item in made_from):
                identity = _identity(node, self.pinned.get(node["id"], {}))
                if identity is not None:
                    key = digest({**identity, "inputs": made_from, "engine": engine})
        self.keys[node["id"]] = key
        kept = self.cache._get(key) if key is not None else None
        if kept is not None:
            return kept[0], kept[1], True
        if node["kind"] == "source":
            table, sample = load_source(self.sources[node["id"]], engine, self.sample_rows, self.cancel)
        else:
            inputs = [(port, eng.convert(self.tables[origin], engine), self.samples[origin])
                      for port, origin in origins]
            if node["kind"] == "subpipeline":
                table, sample = _run_subpipeline(node, inputs, self.pinned.get(node["id"], {}), self.cancel)
            else:
                table, sample = _run_operation(node, inputs)
        if key is not None:
            self.cache._put(key, table, sample)
        return table, sample, False
