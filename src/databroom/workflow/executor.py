"""Running a workflow: the nodes it needs, one after another, each with the operations of the catalog."""

import time
import uuid
from dataclasses import dataclass, field
from typing import Any, Callable, Dict, List, Mapping, Optional, Sequence, Tuple

from databroom.core import engine as eng
from databroom.core import registry
from databroom.core.broom import Broom
from databroom.core.execution import DEFAULT_SAMPLE_ROWS, _apply_at
from databroom.workflow.cache import MemoryCache, digest, semantic_digest
from databroom.workflow.graph import descendants, input_edges, plan_nodes, validate_graph
from databroom.workflow.model import WorkflowDefinition, WorkflowError
from databroom.workflow.registry import ENGINES, operation_inputs
from databroom.workflow.sources import RunCancelled, Source, load_source, resolve_sources, source_key

RUN_MODES = ("full", "preview")
RUNNABLE_KINDS = ("source", "operation", "combine", "output")

SUCCESS = "success"
FAILED = "failed"
BLOCKED = "blocked"      # it depends on a node that failed
NOT_RUN = "not_run"      # left out because the run stopped at another node's failure
CANCELLED = "cancelled"


@dataclass
class NodeRun:
    """What happened to one node. ``sample``: its rows come from only the first rows of a source."""

    node_id: str
    status: str
    rows: Optional[int] = None
    columns: Optional[List[Dict[str, str]]] = None
    sample: bool = False
    cached: bool = False
    engine: Optional[str] = None
    seconds: float = 0.0
    code: Optional[str] = None
    message: Optional[str] = None
    error: Optional[BaseException] = field(default=None, repr=False)  # what was raised (not part of to_dict)

    def to_dict(self) -> Dict[str, Any]:
        return {"node_id": self.node_id, "status": self.status, "rows": self.rows, "columns": self.columns,
                "sample": self.sample, "cached": self.cached, "engine": self.engine, "seconds": self.seconds,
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
                "outputs": dict(self.outputs), "nodes": [node.to_dict() for node in self.nodes.values()]}


def _request_error(message: str) -> WorkflowError:
    return WorkflowError("invalid_request", message)


def _engine_of(workflow: WorkflowDefinition, engine: Optional[str]) -> str:
    chosen = engine or workflow.document.get("execution", {}).get("engine") or eng.AUTO
    chosen = eng.AUTO if chosen == "inherit" else chosen
    if chosen not in (eng.AUTO, *ENGINES):
        raise _request_error(f"'engine' is one of {', '.join((eng.AUTO, *ENGINES))}")
    return chosen


def _run_operation(node: Dict[str, Any], inputs: List[Tuple[Any, bool]]) -> Tuple[Any, bool]:
    """The operation of the node on its inputs: the first is the table it changes, the others the datasets it
    names."""
    config = node["config"]
    spec = registry.get(config["operation"])
    params = dict(spec.bind(config.get("args", []), config.get("kwargs", {})))
    broom = Broom(eng.copy_df(inputs[0][0]))
    aliases = []
    for number, (table, _) in enumerate(inputs[1:], 1):
        alias = f"_input{number}"
        broom.pipeline.datasets.add(alias, eng.copy_df(eng.convert(table, broom.engine)))
        aliases.append(alias)
    datasets = spec.dataset_params()
    if datasets and aliases:
        params[datasets[0].name] = aliases if datasets[0].kind == "datasets" else aliases[0]
    sample = any(sampled for _, sampled in inputs)
    # on a sample, an operation that names rows by position works on those it has
    _apply_at(broom, [{"function": spec.name, "args": [], "kwargs": params}], 0, sample)
    return broom.get_df(), sample


def run_workflow(workflow: WorkflowDefinition, *, inputs: Optional[Mapping[str, Any]] = None, scope: str = "all",
                 targets: Sequence[str] = (), mode: str = "full", sample_rows: int = DEFAULT_SAMPLE_ROWS,
                 engine: Optional[str] = None, cache: Optional[MemoryCache] = None,
                 cancel: Optional[Callable[[], bool]] = None, base_dir: Any = None) -> RunResult:
    """
    Run a workflow, or the part of it that ``scope`` and ``targets`` need (see :func:`plan_nodes`).

    Args:
        inputs: the data of the source nodes, by node id or by their ``config.source``: a table, a file path, a
            snapshot or a source definition (``{"path", "file_type"?, "read_options"?, "sha256"?, "steps"?,
            "datasets"?}``). Without one, a source uses its ``config.definition``.
        mode: ``"full"`` reads every row; ``"preview"`` only the first ``sample_rows`` of each source.
        engine: ``"pandas"``, ``"polars"`` or ``"auto"``; ``None``: the workflow's.
        cache: a :class:`MemoryCache` shared between runs.
        cancel: called before each node (and each step of a source's history): ``True`` gives the run up.
        base_dir: where relative paths in the workflow's definitions start (the folder of its file).

    Raises:
        WorkflowError: nothing ran: the graph cannot run, a node kind is not supported, a source cannot be found
            or the request is wrong. A node that fails while running is reported in the result instead.
    """
    if mode not in RUN_MODES:
        raise _request_error(f"'mode' is one of {', '.join(RUN_MODES)}")
    if mode == "preview" and (not isinstance(sample_rows, int) or isinstance(sample_rows, bool) or sample_rows < 1):
        raise _request_error("'sample_rows' must be a whole number, 1 or more")
    chosen = _engine_of(workflow, engine)
    plan = plan_nodes(workflow, scope=scope, targets=targets)
    validate_graph(workflow, node_ids=plan)
    nodes = {node["id"]: node for node in workflow.nodes}
    for node_id in plan:
        if nodes[node_id]["kind"] not in RUNNABLE_KINDS:
            raise WorkflowError("unsupported_capability",
                                f"Node '{node_id}': '{nodes[node_id]['kind']}' nodes cannot run yet", node_id)
    sources = resolve_sources(workflow, plan, inputs, base_dir)
    run = _Run(workflow, sources, chosen, None if mode == "full" else sample_rows, cache, cancel)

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
            results[node_id] = result = run.node(nodes[node_id])
            if result.status == FAILED:
                status, left_out = FAILED, descendants(workflow, [node_id])
            elif result.status == CANCELLED:
                status = CANCELLED
    if status == SUCCESS and run.given_up():  # given up while the last node ran
        status = CANCELLED
    outputs = {node_id: nodes[node_id]["config"]["name"] for node_id, result in results.items()
               if nodes[node_id]["kind"] == "output" and result.status == SUCCESS}
    files = tuple(dict.fromkeys(path for source in sources.values() for path in source.files))
    result = RunResult(f"run_{uuid.uuid4().hex[:12]}", workflow.id, semantic_digest(workflow), mode, scope,
                       tuple(targets), status, results, outputs if status == SUCCESS else {}, files)
    result._tables = run.tables
    return result


class _Run:
    """The tables and identities of one run, node by node."""

    def __init__(self, workflow: WorkflowDefinition, sources: Dict[str, Source], engine: str,
                 sample_rows: Optional[int], cache: Optional[MemoryCache], cancel: Optional[Callable[[], bool]]):
        self.workflow = workflow
        self.sources = sources
        self.engine = engine
        self.sample_rows = sample_rows
        self.cache = cache
        self.cancel = cancel
        self.tables: Dict[str, Any] = {}
        self.samples: Dict[str, bool] = {}
        self.keys: Dict[str, Optional[str]] = {}

    def given_up(self) -> bool:
        return self.cancel is not None and bool(self.cancel())

    def node(self, node: Dict[str, Any]) -> NodeRun:
        node_id = node["id"]
        started = time.perf_counter()
        try:
            table, sample, cached = self._output(node) if node["kind"] == "output" else self._computed(node)
        except RunCancelled:
            return NodeRun(node_id, CANCELLED)
        except Exception as exc:  # engines and operations raise many types: the node failed
            return NodeRun(node_id, FAILED, seconds=time.perf_counter() - started, code="execution_failed",
                           message=str(exc), error=exc)
        self.tables[node_id] = table
        self.samples[node_id] = sample
        columns = [{"name": str(name), "dtype": str(dtype)}
                   for name, dtype in zip(eng.columns(table), eng.column_dtypes(table))]
        return NodeRun(node_id, SUCCESS, rows=eng.shape(table)[0], columns=columns, sample=sample, cached=cached,
                       engine=eng.detect_backend(table), seconds=time.perf_counter() - started)

    def _inputs(self, node: Dict[str, Any], ports: Sequence[str]) -> List[Tuple[str, str]]:
        """``(port, node it comes from)`` of every connection into the node, in the order they are used."""
        edges = input_edges(self.workflow, node["id"])
        return [(port, edge["from"]["node"]) for port in ports for edge in edges.get(port, [])]

    def _output(self, node):
        origin = self._inputs(node, ["input"])[0][1]
        return self.tables[origin], self.samples[origin], False

    def _computed(self, node):
        """A source or an operation: from the cache when it was made before from the same things."""
        if node["kind"] == "source":
            source = self.sources[node["id"]]
            key = source_key(source, self.engine, self.sample_rows) if self.cache is not None else None
        else:
            spec = registry.get(node["config"]["operation"])
            origins = self._inputs(node, [port.name for port in operation_inputs(spec)])
            made_from = [[port, self.keys.get(origin)] for port, origin in origins]
            key = None
            if self.cache is not None and all(item[1] is not None for item in made_from):
                config = node["config"]
                key = digest({"operation": spec.name, "args": config.get("args", []),
                              "kwargs": config.get("kwargs", {}), "inputs": made_from})
        self.keys[node["id"]] = key
        kept = self.cache._get(key) if key is not None else None
        if kept is not None:
            return kept[0], kept[1], True
        if node["kind"] == "source":
            table, sample = load_source(self.sources[node["id"]], self.engine, self.sample_rows, self.cancel)
        else:
            table, sample = _run_operation(node, [(self.tables[origin], self.samples[origin])
                                                  for _, origin in origins])
        if key is not None:
            self.cache._put(key, table, sample)
        return table, sample, False
