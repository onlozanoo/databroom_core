"""Running a workflow: the nodes it needs, each after those it depends on, with the operations of the catalog.

Before anything runs, the results of other runs that are still good are looked up (:meth:`_Run.survey`): that says
which tables are needed, so what nothing needs is neither read nor computed again. A table is let go when the last
node that uses it is done, unless the run keeps it for who asked (``keep``).
"""

import copy
import os
import threading
import time
import uuid
from concurrent.futures import Future, wait
from dataclasses import dataclass, field, replace
from typing import Any, Callable, Dict, List, Mapping, Optional, Sequence, Set, Tuple

from databroom.core import custom, pipeline_io
from databroom.core import engine as eng
from databroom.core import memory, registry
from databroom.core.broom import Broom
from databroom.core.execution import DEFAULT_SAMPLE_ROWS, StepExecutionError, _apply_at, register_datasets
from databroom.core.snapshots import file_sha256
from databroom.workflow.bindings import with_values
from databroom.workflow.cache import RESERVE_BYTES, Known, MemoryCache, digest, semantic_digest
from databroom.workflow.components import changed_components, given_components
from databroom.workflow.engines import EngineChoice, resolve_engines, working_engine
from databroom.workflow.graph import dependencies, incoming, plan_nodes, validate_graph
from databroom.workflow.limits import MEMORY, OFF, resolve_cache_policies, resolve_limits
from databroom.workflow.model import ERROR_POLICIES, WorkflowDefinition, WorkflowError
from databroom.workflow.parameters import parameter_values, put_values
from databroom.workflow.registry import FALLBACK, ONLY, VALUE, ports_of, runs_own_code, unsafe_retry
from databroom.workflow.scheduler import run_plan
from databroom.workflow.snapshots import as_it_runs, given_in
from databroom.workflow.sources import (RunCancelled, Source, load_source, pinned_datasets, resolve_sources,
                                       source_key, utc)
from databroom.workflow.values import take_value, value_table

RUN_MODES = ("full", "preview")
KEEP_ALL, KEEP_RESULTS = "all", "results"
KEEP = (KEEP_ALL, KEEP_RESULTS)
RUNNABLE_KINDS = ("source", "operation", "combine", "validation", "custom", "subpipeline", VALUE, "output")

SUCCESS = "success"
PARTIAL = "partial"      # of a run: something failed, and what did not depend on it got to its end
FAILED = "failed"
BLOCKED = "blocked"      # it depends on a node that failed
NOT_RUN = "not_run"      # left out because the run stopped at another node's failure
CANCELLED = "cancelled"
RUNNING = "running"        # only said to ``progress``, while a node runs
RETRYING = "retrying"      # only said to ``progress``, while it waits to try again
DEFAULT_WAIT_SECONDS = 1.0


@dataclass
class NodeRun:
    """What happened to one node. ``sample``: its rows come from only the first rows of a source; ``approximate``: and
    they may not be those of the whole data, because something on the way looks at other rows (a join, an aggregation,
    a ranking, your own code) instead of at each row by itself. ``engine``: the one
    it worked in, and ``conversions`` the inputs that came in the other one, or the table given to a source:
    ``{"port", "node", "from", "to", "rows"}``.

    ``cached``: it was not computed, because nothing it depends on changed; ``cached_in``: where its rows were taken
    from (``"memory"`` or ``"disk"``), ``None`` when nothing needed them.

    ``failures``: every time it failed (``{"message", "type", "seconds"}``), also when it worked in the end.
    ``fallback``: what was used in its place after failing (``{"kind": "input" | "connection", "node"}``).
    ``snapshot``: the one it gave instead of computing anything (``{"path", "sha256", "taken_at"}``).
    ``component``: what it was made from and the version it used (``{"id", "name", "mode", "digest"}``).
    ``values``: the ones that its bindings put in it, by where they go. ``value``: the one that a ``value`` node gave.
    A date is a text (``YYYY-MM-DD``) in both."""

    node_id: str
    status: str
    rows: Optional[int] = None
    columns: Optional[List[Dict[str, str]]] = None
    sample: bool = False
    approximate: bool = False
    cached: bool = False
    cached_in: Optional[str] = None
    engine: Optional[str] = None
    conversions: List[Dict[str, Any]] = field(default_factory=list)
    seconds: float = 0.0
    code: Optional[str] = None
    message: Optional[str] = None
    failures: List[Dict[str, Any]] = field(default_factory=list)
    fallback: Optional[Dict[str, str]] = None
    snapshot: Optional[Dict[str, Any]] = None
    component: Optional[Dict[str, Any]] = None
    values: Dict[str, Any] = field(default_factory=dict)
    value: Any = None
    error: Optional[BaseException] = field(default=None, repr=False)  # the last thing raised (not in to_dict)

    def to_dict(self) -> Dict[str, Any]:
        return {"node_id": self.node_id, "status": self.status, "rows": self.rows, "columns": self.columns,
                "sample": self.sample, "approximate": self.approximate, "cached": self.cached,
                "cached_in": self.cached_in, "engine": self.engine,
                "conversions": [dict(item) for item in self.conversions], "seconds": self.seconds,
                "code": self.code, "message": self.message, "failures": [dict(item) for item in self.failures],
                "fallback": None if self.fallback is None else dict(self.fallback),
                "snapshot": None if self.snapshot is None else dict(self.snapshot),
                "component": None if self.component is None else dict(self.component),
                "values": dict(self.values), "value": self.value}


@dataclass
class RunResult:
    """One run: ``nodes`` in the order they were planned, ``outputs`` (node id -> name) the results that can be
    published and ``source_files`` what was read. ``digest`` is :func:`semantic_digest` of what ran. ``status``:
    ``success``, ``partial`` (something failed and, with ``error_policy`` ``fail_branch``, what did not depend on it got
    to its end), ``failed`` or ``cancelled``. ``sources``: for each source node, and each one that gave a snapshot,
    its ``files`` (path, bytes, when they were modified), how many ``steps`` they went through and the ``digest`` of all
    that, when it is known (a run with a cache). ``artifacts``: the files :func:`publish_outputs` wrote. ``parameters``:
    what each parameter of the workflow was worth, ``{"id", "type", "value", "level"}``, and where it came from: the
    ``"run"``, the ``"workflow"``, the ``"project"``, ``"global"`` (the computer) or nowhere (``None``)."""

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
    started_at: str = ""
    error_policy: str = ERROR_POLICIES[0]
    engine: str = eng.AUTO
    sources: Dict[str, Dict[str, Any]] = field(default_factory=dict)
    artifacts: List[Dict[str, str]] = field(default_factory=list)
    parameters: List[Dict[str, Any]] = field(default_factory=list)
    _tables: Dict[str, Any] = field(default_factory=dict, init=False, repr=False)
    _keys: Dict[str, str] = field(default_factory=dict, init=False, repr=False)
    _cache: Optional[MemoryCache] = field(default=None, init=False, repr=False)
    _ran: Any = field(default=None, init=False, repr=False)  # the workflow and its sources, to take a snapshot

    def kept(self, node_id: str) -> Optional[str]:
        """Where the rows a node gave are now: ``"result"`` (this run holds them), ``"memory"`` or ``"disk"`` (the
        cache does, until it needs the room), or ``None``: they have to be computed again."""
        if node_id in self._tables:
            return "result"
        return self._cache._where(self._keys[node_id]) if self._cache is not None and node_id in self._keys else None

    def data(self, node_id: str, offset: int = 0, limit: Optional[int] = None):
        """A copy of the rows a node gave, or of ``limit`` of them from ``offset``. ``WorkflowError``: ``no_data``
        (it gave none) or ``not_kept`` (they are nowhere now; run up to that node to have them)."""
        if offset < 0 or (limit is not None and limit < 0):
            raise _request_error("'offset' and 'limit' are 0 or more")
        table = self._tables.get(node_id)
        if table is None and self._cache is not None and node_id in self._keys:
            found = self._cache._get(self._keys[node_id])
            table = None if found is None else found[0]
        if table is None:
            if node_id in self.nodes and self.nodes[node_id].status == SUCCESS:
                raise WorkflowError("not_kept", f"The rows of node '{node_id}' are not kept any more; run up to it to "
                                                "have them again", node_id)
            raise WorkflowError("no_data", f"Node '{node_id}' has no data in this run", node_id)
        table = eng.separate_view(table)
        if offset or limit is not None:
            table = (table.slice(offset, limit) if eng.is_polars(table)
                     else table.iloc[offset:None if limit is None else offset + limit])
        return eng.copy_df(table)

    def to_dict(self) -> Dict[str, Any]:
        """The run as JSON data, without the tables: the record of what was done, with what and how it went."""
        return {"run_id": self.run_id, "workflow_id": self.workflow_id, "digest": self.digest, "mode": self.mode,
                "scope": self.scope, "targets": list(self.targets), "status": self.status,
                "seconds": self.seconds, "outputs": dict(self.outputs), "started_at": self.started_at,
                "error_policy": self.error_policy, "engine": self.engine,
                "sources": copy.deepcopy(self.sources), "artifacts": [dict(item) for item in self.artifacts],
                "parameters": [dict(item) for item in self.parameters],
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


def _run_value(node: Dict[str, Any], inputs: Inputs, engine: str) -> Tuple[Any, bool, Any]:
    """The table with the value the node takes out of its input, whether that is a sample, and the value."""
    _, table, sample = inputs[0]
    value = take_value(table, node["config"], sample)
    return value_table(value, node["config"]["type"], engine), sample, value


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
    if node["kind"] == VALUE:
        return {"value": [config["measure"], config.get("column"), config["type"]]}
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
    elif node["kind"] in ("combine", VALUE):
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


def _recoverable(exc: BaseException) -> bool:
    """Whether trying again may be enough: a file, a disk or a network that did not answer (``OSError``), or an error
    inside a function of the user, which only gets here when they said it can be repeated. Nothing else is: the same
    data gives the same error."""
    cause: Optional[BaseException] = exc
    own_code = False
    while cause is not None:
        if isinstance(cause, (custom.CodeNotAllowedError, custom.DefinitionError)):
            return False
        if isinstance(cause, OSError):
            return True
        own_code = own_code or isinstance(cause, custom.CustomFunctionError) or (
            isinstance(cause, StepExecutionError) and cause.function == custom.OPERATION)
        cause = cause.__cause__
    return own_code


def _root(exc: BaseException) -> BaseException:
    while exc.__cause__ is not None:
        exc = exc.__cause__
    return exc


def run_workflow(workflow: WorkflowDefinition, *, inputs: Optional[Mapping[str, Any]] = None, scope: str = "all",
                 targets: Sequence[str] = (), mode: str = "full", sample_rows: int = DEFAULT_SAMPLE_ROWS,
                 engine: Optional[str] = None, default_engine: Optional[str] = None,
                 cache: Optional[MemoryCache] = None, cancel: Optional[Callable[[], bool]] = None,
                 base_dir: Any = None, progress: Optional[Callable[[str, str], None]] = None,
                 error_policy: Optional[str] = None, limits: Optional[Mapping[str, Any]] = None,
                 default_limits: Optional[Mapping[str, Any]] = None, keep: str = KEEP_ALL,
                 interrupt: Optional[Callable[[], None]] = None,
                 components: Optional[Mapping[str, Mapping[str, Any]]] = None,
                 parameters: Optional[Mapping[str, Any]] = None,
                 project_parameters: Optional[Sequence[Mapping[str, Any]]] = None,
                 global_parameters: Optional[Sequence[Mapping[str, Any]]] = None) -> RunResult:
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
        progress: called with a node's id and ``"running"`` before it runs, ``"retrying"`` while it waits to be
            tried again, and with its status after. Neither is called twice at the same time, but they may be from
            another thread.
        limits: ``{"memory_mb"?, "disk_mb"?, "parallel"?}`` in place of the workflow's, each on its own (see
            :func:`resolve_limits`). Without any, two nodes that do not depend on each other run at once.
        default_limits: the ones used where the workflow sets none.
        keep: the tables the result holds: ``"all"``, or ``"results"``: the outputs, the ``targets``, the ends of the
            branches and what a node that failed was given. The others are let go when nothing in the run needs them,
            and are there only while the cache has them (:meth:`RunResult.kept`).
        interrupt: called once if a failure stops the run (``"fail_fast"``) while other nodes are running, which stop
            before their next step, to cut short something of yours they wait for.
        error_policy: ``"fail_fast"`` (the first node that fails stops the run) or ``"fail_branch"`` (what does not
            depend on it goes on), in place of the workflow's.
        base_dir: where relative paths in the workflow's definitions start (the folder of its file).
        components: the latest version of the components that the workflow follows (``component.mode`` ``"live"``), by
            the id of each one (see :func:`read_component`).
        parameters: the values of parameters for this run, by id, in place of the ones they have. The workflow does not
            change.
        project_parameters, global_parameters: declarations of parameters whose ``default`` is used for those of the
            same id that have none in the workflow, the project's first (see :func:`parameter_values`).

    Raises:
        WorkflowError: nothing ran: the graph cannot run, a node kind is not supported, a source cannot be found,
            a parameter that is needed has no value or the request is wrong. A node that fails while running is
            reported in the result instead.
    """
    started = time.perf_counter()
    if mode not in RUN_MODES:
        raise _request_error(f"'mode' is one of {', '.join(RUN_MODES)}")
    if mode == "preview" and (not isinstance(sample_rows, int) or isinstance(sample_rows, bool) or sample_rows < 1):
        raise _request_error("'sample_rows' must be a whole number, 1 or more")
    execution = workflow.document.get("execution", {})
    policy = error_policy or execution.get("error_policy") or ERROR_POLICIES[0]
    if policy not in ERROR_POLICIES:
        raise _request_error(f"'error_policy' is one of {', '.join(ERROR_POLICIES)}")
    if keep not in KEEP:
        raise _request_error(f"'keep' is one of {', '.join(KEEP)}")
    allowed = resolve_limits(workflow, limits=limits, default_limits=default_limits)
    resolve_engines(workflow, engine=engine, default_engine=default_engine)  # a wrong one, before anything else
    workflow, made_from = given_components(workflow, components)
    known = parameter_values(workflow, parameters=parameters, project_parameters=project_parameters,
                             global_parameters=global_parameters)
    plan = plan_nodes(workflow, scope=scope, targets=targets)
    changed = next((problem for problem in changed_components(workflow) if problem.node_id in plan), None)
    if changed is not None:  # it cannot be told once the values are in place
        raise changed
    workflow, given, wrong = put_values(workflow, known)
    nodes = {node["id"]: node for node in workflow.nodes}
    for problem in wrong:  # a node that gives its snapshot uses none of its values
        if problem.node_id in plan and "snapshot" not in nodes[problem.node_id]:
            raise problem
    validate_graph(workflow, node_ids=plan)
    for node_id in plan:
        if nodes[node_id]["kind"] not in RUNNABLE_KINDS:
            raise WorkflowError("unsupported_capability",
                                f"Node '{node_id}': '{nodes[node_id]['kind']}' nodes cannot run yet", node_id)
    sources = resolve_sources(workflow, plan, inputs, base_dir, policy == "fail_branch")
    for node_id, source in sources.items():
        unsafe = unsafe_retry(nodes[node_id], source.runs_functions())
        if unsafe is not None:
            raise unsafe
    pinned = pinned_datasets(workflow, plan, base_dir)
    engines = resolve_engines(workflow, engine=engine, default_engine=default_engine,
                              dataset_engines={node_id: source.engine for node_id, source in sources.items()})
    asked, workflow = workflow, as_it_runs(workflow)
    nodes = {node["id"]: node for node in workflow.nodes}
    for node in asked.nodes:
        if "snapshot" in node and engines.get(node["id"]) and engines[node["id"]].engine == eng.AUTO:
            engines[node["id"]] = replace(engines[node["id"]], engine=given_in(node["snapshot"]))
    if cache is not None:
        cache._work_within(allowed)
    run = _Run(workflow, plan, sources, pinned, engines, None if mode == "full" else sample_rows, cache, cancel,
               progress, {node["id"]: node["config"]["type"] for node in asked.nodes
                          if node["kind"] == VALUE and node["id"] in plan})
    started_at = utc(time.time())
    run.survey(targets, keep)

    done: Dict[str, NodeRun] = {}
    status = SUCCESS

    def settle(node_id: str) -> bool:
        """What becomes of a node without running it, if that is so."""
        # its alternative is not something it depends on until it fails
        needs = [done[origin].status for _, origin in run.origins(nodes[node_id])]
        if status != CANCELLED and (FAILED in needs or BLOCKED in needs):
            became = BLOCKED
        elif status == FAILED and policy == "fail_fast":
            became = NOT_RUN
        elif status == CANCELLED or run.given_up():
            became = CANCELLED
        else:
            return False
        finish(node_id, NodeRun(node_id, became))
        return True

    def work(node_id: str) -> NodeRun:
        run.say(node_id, RUNNING)
        return run.node(nodes[node_id])

    def finish(node_id: str, result: NodeRun) -> None:
        nonlocal status
        done[node_id] = result
        if result.status == FAILED:
            status = FAILED if status == SUCCESS else status
        elif result.status == CANCELLED:
            status = CANCELLED
        run.let_go(node_id, result.status)
        run.say(node_id, result.status)
        if result.status == FAILED and policy == "fail_fast" and not run.halted.is_set():
            run.halted.set()
            if interrupt is not None and run.working:
                interrupt()

    run_plan(plan, {node_id: set(run.reads[node_id]) for node_id in plan}, parallel=allowed.parallel, settle=settle,
             work=work, done=finish, room=run.fits, halt=run.halted.set,
             alone={node_id for node_id in plan if runs_own_code(nodes[node_id])
                    or node_id in sources and sources[node_id].runs_functions()})
    results = {node_id: done[node_id] for node_id in plan}
    if status == SUCCESS and run.given_up():  # given up while the last node ran
        status = CANCELLED
    fed = {edge["from"]["node"] for edge in dependencies(workflow) if edge["to"]["node"] in results}
    if status == FAILED and policy == "fail_branch" and any(
            result.status == SUCCESS and node_id not in fed for node_id, result in results.items()):
        status = PARTIAL
    outputs = {node_id: nodes[node_id]["config"]["name"] for node_id, result in results.items()
               if nodes[node_id]["kind"] == "output" and result.status == SUCCESS}
    files = tuple(dict.fromkeys([path for source in sources.values() for path in source.files]
                                + [item["path"] for items in pinned.values() for item in items.values()]))
    for node in asked.nodes:
        if node["id"] in results and "snapshot" not in node:
            results[node["id"]].values = {**given.get(node["id"], {}), **run.values.get(node["id"], {})}
        if node["id"] in results and node["id"] in made_from and "snapshot" not in node:
            results[node["id"]].component = made_from[node["id"]]
        if "snapshot" in node and node["id"] in results:
            results[node["id"]].snapshot = {"path": sources[node["id"]].path, "sha256": node["snapshot"]["sha256"],
                                            "taken_at": node["snapshot"].get("taken_at")}
    result = RunResult(f"run_{uuid.uuid4().hex[:12]}", workflow.id, semantic_digest(asked), mode, scope,
                       tuple(targets), status, results, outputs if status in (SUCCESS, PARTIAL) else {}, files,
                       time.perf_counter() - started, started_at, policy,
                       next((name for name in (engine, execution.get("engine"), default_engine)
                             if name not in (None, "inherit")), eng.AUTO),
                       {node_id: {**item, "digest": run.read_digest(results[node_id])}
                        for node_id, item in run.described.items()}, parameters=[item.to_dict() for item in known])
    result._tables = {node_id: table for node_id, table in run.tables.items() if results[node_id].status == SUCCESS}
    result._cache = cache
    result._ran = asked, {node_id: replace(source, data=None) for node_id, source in sources.items()}
    result._keys = {node_id: key for node_id, (key, _) in run.made.items() if key is not None}
    return result


@dataclass
class _Made:
    """What a node gives: what is known of it, its table (``None``: nothing in this run needs it) and, when it was not
    computed, where it was taken from."""

    known: Known
    table: Any = None
    cached: bool = False
    cached_in: Optional[str] = None


class _Run:
    """The tables and identities of one run, node by node. The nodes may be in several threads: what they share is
    only added to, and only the thread that asked for the run takes tables away."""

    def __init__(self, workflow: WorkflowDefinition, plan: Sequence[str], sources: Dict[str, Source],
                 pinned: Dict[str, Dict[str, Dict[str, Any]]], engines: Dict[str, EngineChoice],
                 sample_rows: Optional[int], cache: Optional[MemoryCache], cancel: Optional[Callable[[], bool]],
                 progress: Optional[Callable[[str, str], None]] = None,
                 value_types: Optional[Mapping[str, str]] = None):
        self.plan = plan
        self.value_types = value_types or {}  # of the nodes that give a value, also from a snapshot
        self.values: Dict[str, Dict[str, Any]] = {}  # those that each node was given by others
        self.nodes = {node["id"]: node for node in workflow.nodes}
        self.sources = sources
        self.pinned = pinned
        self.engines = engines
        self.sample_rows = sample_rows
        self.cache = cache
        self.cancel = cancel
        self.progress = progress
        self.policies = resolve_cache_policies(workflow)
        into = incoming(workflow)
        self.edges = {node_id: into[node_id] for node_id in plan}
        self.reads: Dict[str, List[str]] = {  # every node it takes a table from, its alternative too
            node_id: list(dict.fromkeys(edge["from"]["node"] for edges in self.edges[node_id].values()
                                        for edge in edges)) for node_id in plan}
        self.users = {node_id: 0 for node_id in plan}  # of each table, how many are not done
        for origins in self.reads.values():
            for origin in origins:
                self.users[origin] += 1
        self.described = {node_id: source.described() for node_id, source in sources.items()}
        self.tables: Dict[str, Any] = {}
        self.made: Dict[str, Tuple[Optional[str], Known]] = {}    # what identifies each result, and what is known of it
        self.before: Dict[str, Tuple[Optional[str], Known]] = {}  # the same, of those that other runs left
        self.needed: Set[str] = set(plan)                         # whose tables have to be there
        self.retained: Set[str] = set(plan)                       # and stay after the run
        self.replaced: Dict[str, str] = {}                        # node that failed -> the one used in its place
        self.approximate: Dict[str, bool] = {}
        self.conversions: Dict[str, List[Dict[str, Any]]] = {}
        self.source_keys: Dict[str, Tuple[Any, Optional[str]]] = {}
        self.working: Set[str] = set()
        self.making: "Dict[str, Future[_Made]]" = {}  # what is being computed now, by what identifies it
        self.halted = threading.Event()  # a failure stopped the run
        self._asking, self._starting = threading.Lock(), threading.Lock()
        self._telling, self._again = threading.RLock(), threading.RLock()

    # -- what the run says and is told -------------------------------------------------------------
    def given_up(self) -> bool:
        if self.cancel is None:
            return False
        with self._asking:
            return bool(self.cancel())

    def stopped(self) -> bool:
        return self.halted.is_set() or self.given_up()

    def say(self, node_id: str, status: str) -> None:
        if self.progress is not None:
            with self._telling:
                self.progress(node_id, status)

    # -- what is needed ----------------------------------------------------------------------------
    def survey(self, targets: Sequence[str], keep: str) -> None:
        """Find what other runs left that is still good, and with it which tables this one needs."""
        if keep == KEEP_RESULTS:
            self.retained = {node_id for node_id in self.plan if not self.users[node_id]} | set(targets)
            for node_id in list(self.retained):  # an output is the table it gets
                if self.nodes[node_id]["kind"] == "output":
                    self.retained.update(self.reads[node_id])
        for node_id in self.plan if self.cache is not None else ():
            node = self.nodes[node_id]
            if node["kind"] == "output" or any(origin not in self.before for _, origin in self.origins(node)):
                continue
            if self.given_up():
                return
            try:
                if self.policies[node_id] in (MEMORY, OFF):  # it may have been written before that was said
                    key = self._identified(node, self.before, although_off=True)[1]
                    if key is not None:
                        self.cache._unsave(key)
                key = self._identified(node, self.before)[1]
            except Exception:  # a file that is not there…: its node says so at its turn
                continue
            known = None if key is None else self.cache._known(key)
            if known is not None:
                self.before[node_id] = key, known
        self.needed = set(self.retained)
        for node_id in reversed(self.plan):
            key = self.before[node_id][0] if node_id in self.before else None
            where = None
            if key is not None:
                if node_id not in self.needed:
                    continue
                where = self.cache._where(key)
            if where == MEMORY:  # held from now on: another result could take its place
                found = self.cache._get(key)
                if found is not None:
                    self.tables[node_id] = found[0]
            if where is None:
                # a value is known without its table
                self.needed.update(origin for _, origin in self.tables_into(self.nodes[node_id]))

    def let_go(self, node_id: str, status: str) -> None:
        """A node is done: the tables that nothing else needs go, but what a failed one was given stays to be seen."""
        self.working.discard(node_id)
        for origin in self.reads[node_id]:
            self.users[origin] -= 1
            if status == FAILED:
                self.retained.add(origin)
            if not self.users[origin] and origin not in self.retained:
                self.tables.pop(origin, None)

    def fits(self, node_id: str) -> bool:
        """Whether there is memory for one more node besides those that are running."""
        free = memory.available_memory()
        if free is None:
            return True
        if self.nodes[node_id]["kind"] == "source":
            size = sum(item["bytes"] or 0 for item in self.described[node_id]["files"]) if not self.sample_rows else 0
        else:
            size = sum(self.made[origin][1].bytes for origin in self.reads[node_id] if origin in self.made)
        return free >= RESERVE_BYTES + 2 * size  # what it reads, and as much for what it makes

    # -- one node ----------------------------------------------------------------------------------
    def node(self, node: Dict[str, Any]) -> NodeRun:
        node_id, rule = node["id"], node.get("on_error") or {}
        self.working.add(node_id)
        started = time.perf_counter()
        failures: List[Dict[str, Any]] = []
        fallback, error = None, None

        def ended(status: str, **found: Any) -> NodeRun:
            return NodeRun(node_id, status, conversions=self.conversions.get(node_id, []), failures=failures, **found)

        while True:
            tried = time.perf_counter()
            try:
                self.values[node_id] = {target: self.made[origin][1].value for target, origin in self.bound(node)}
                made = self._output(node) if node["kind"] == "output" else self._valued(node_id, self._computed(node))
                break
            except RunCancelled:
                return ended(CANCELLED if self.given_up() else NOT_RUN)
            except Exception as exc:  # engines and operations raise many types: the node failed
                error = exc
                failures.append({"message": str(exc), "type": type(_root(exc)).__name__,
                                 "seconds": time.perf_counter() - tried})
            if self.halted.is_set():  # another failure stopped the run, and may have made this one
                return ended(NOT_RUN)
            again = len(failures) <= rule.get("retries", 0) and _recoverable(error)
            if (again and not self._waited(node_id, rule.get("wait_seconds", DEFAULT_WAIT_SECONDS))
                    or rule.get("fallback") and self.stopped()):
                return ended(CANCELLED if self.given_up() else NOT_RUN)
            if again:
                continue
            message = str(error)
            if rule.get("fallback"):
                try:
                    made, fallback = self._instead(node, rule["fallback"])
                    break
                except Exception as exc:
                    message = f"{message}. Its alternative could not be used: {exc}"
            return ended(FAILED, seconds=time.perf_counter() - started, code="execution_failed", message=message,
                         error=error)
        known = made.known
        self.approximate[node_id] = (self.approximate[fallback["node"]] if fallback
                                     else known.sample and self._approximate(node))
        if made.table is not None:
            self.tables[node_id] = made.table
        return ended(SUCCESS, rows=known.rows, columns=[dict(column) for column in known.columns],
                     sample=known.sample, approximate=self.approximate[node_id], cached=made.cached,
                     cached_in=made.cached_in, engine=known.engine, seconds=time.perf_counter() - started,
                     fallback=fallback, error=error, value=known.value if node_id in self.value_types else None)

    def read_digest(self, result: NodeRun) -> Optional[str]:
        """What identifies the data a source gave, when it gave its own."""
        found = self.source_keys.get(result.node_id)
        return found[1] if found and result.status == SUCCESS and result.fallback is None else None

    def _waited(self, node_id: str, seconds: float) -> bool:
        """Wait before trying again. ``False``: the run was stopped meanwhile."""
        self.say(node_id, RETRYING)
        until = time.monotonic() + seconds
        while not self.stopped():
            left = until - time.monotonic()
            if left <= 0:
                return True
            time.sleep(min(left, 0.1))
        return False

    def _instead(self, node: Dict[str, Any], kind: str) -> Tuple[_Made, Dict[str, str]]:
        """What a node that failed gives: its main input or the table connected as its alternative, in the engine it
        works in. What follows is identified by that table, never by this node."""
        node_id = node["id"]
        inputs = self.tables_into(node)
        port, origin = inputs[0] if kind == "input" else self._inputs(node, [FALLBACK])[0]
        if origin not in self.made:
            raise ValueError(f"'{origin}' has no result")
        table, engine = self.table(origin), self.engines[node_id].engine
        key, known = self.made[origin]
        if engine == eng.AUTO:
            first = inputs[0][1] if inputs else origin
            engine = self.made[first][1].engine if first in self.made else known.engine
        if kind == "connection" and engine != known.engine:
            self.conversions.setdefault(node_id, []).append(
                {"port": port, "node": origin, "from": known.engine, "to": engine, "rows": known.rows})
        if engine != known.engine:
            table = eng.convert(table, engine)
            key = None if key is None else digest({"table": key, "engine": engine})
            known = Known.of(table, known.sample, size=known.bytes, seconds=known.seconds, cost=known.cost)
        self.made[node_id] = key, known
        self.replaced[node_id] = origin
        return _Made(known, table), {"kind": kind, "node": origin}

    def origins(self, node: Dict[str, Any]) -> List[Tuple[str, str]]:
        """``(port, node it comes from)`` of all a node depends on, without its alternative: tables, and then values."""
        return self.tables_into(node) + [(f"binding:{target}", origin) for target, origin in self.bound(node)]

    def tables_into(self, node: Dict[str, Any]) -> List[Tuple[str, str]]:
        """``(port, node it comes from)`` of the tables a node works on, without its alternative."""
        return self._inputs(node, [port.name for port in ports_of(node)[0] if port.name != FALLBACK])

    @staticmethod
    def bound(node: Dict[str, Any]) -> List[Tuple[str, str]]:
        """``(where it goes, node it comes from)`` of the values a node is given by others."""
        return [(target, source["node"]) for target, source in (node.get("bindings") or {}).items() if "node" in source]

    def _with_values(self, node: Dict[str, Any]) -> Dict[str, Any]:
        """The node with the values that others gave it in their place."""
        return with_values(node, {target: (self.value_types[origin], self.made[origin][1].value)
                                  for target, origin in self.bound(node)})

    def _valued(self, node_id: str, made: _Made) -> _Made:
        """What a node gives, with its value when it is one that gives it and only its table is there: a snapshot."""
        if node_id not in self.value_types or made.known.value is not None:
            return made
        table = self.table(node_id) if made.table is None else made.table
        value = take_value(table, {"measure": ONLY, "column": VALUE, "type": self.value_types[node_id]})
        key, known = self.made[node_id][0], replace(made.known, value=value)
        self.made[node_id] = key, known
        return replace(made, known=known)

    def _inputs(self, node: Dict[str, Any], ports: Sequence[str]) -> List[Tuple[str, str]]:
        """``(port, node it comes from)`` of every connection into the node, in the order they are used."""
        edges = self.edges[node["id"]]
        return [(port, edge["from"]["node"]) for port in ports for edge in edges.get(port, [])]

    def _note(self, node_id: str, given: Sequence[Tuple[str, Optional[str], str, int]], engine: str) -> None:
        """Keep which of ``(port, node it comes from, engine, rows)`` are in the other engine than ``engine``."""
        self.conversions[node_id] = [{"port": port, "node": origin, "from": own, "to": engine, "rows": rows}
                                     for port, origin, own, rows in given if own != engine]

    def _approximate(self, node: Dict[str, Any]) -> bool:
        """For a node made from a sample."""
        if any(self.approximate[origin] for _, origin in self.origins(node)):
            return True
        return node["kind"] != "output" and _looks_at_other_rows(self._with_values(node), self.sources.get(node["id"]))

    def _output(self, node: Dict[str, Any]) -> _Made:
        origin = self._inputs(node, ["input"])[0][1]
        return _Made(self.made[origin][1], self.table(origin))

    # -- a table, from where it is or from what makes it -------------------------------------------
    def table(self, node_id: str) -> Any:
        """The table of a node that is done, to read it: other threads may be reading it too."""
        table = self.tables.get(node_id)
        if table is None:  # the survey counted on having it, or on nobody needing it, and it was not so
            with self._again:
                table = self.tables.get(node_id)
                if table is None:
                    table = self.tables[node_id] = self._had_again(node_id)
        return eng.separate_view(table)

    def _had_again(self, node_id: str) -> Any:
        key, known = self.made[node_id]
        found = self.cache._get(key) if self.cache is not None and key is not None else None
        if found is not None:
            return found[0]
        if node_id in self.replaced:
            return eng.convert(self.table(self.replaced[node_id]), known.engine)
        return self._produced(self.nodes[node_id], key).table

    def _changed(self, node_id: str) -> Exception:
        return ValueError(f"The data of '{node_id}' changed while the workflow was running; run it again")

    def _source_key(self, node_id: str, engine: str) -> Optional[str]:
        """What identifies the data of a source: its files are read again for it only when they are others."""
        source = self.sources[node_id]
        files = _signature(source)
        found = self.source_keys.get(node_id)
        if found is None or found[0] != files:
            found = files, source_key(source, engine, self.sample_rows)
            self.source_keys[node_id] = found
        return found[1]

    def _identified(self, node: Dict[str, Any], made: Mapping[str, Tuple[Optional[str], Known]],
                    although_off: bool = False) -> Tuple[str, Optional[str]]:
        """``(the engine a node works in, what identifies its result)``, from what is known of its inputs. Without an
        identity, it is computed each time."""
        node_id = node["id"]
        engine = self.engines[node_id].engine
        kept = self.cache is not None and (although_off or self.policies[node_id] != OFF)
        if node["kind"] == "source":
            key = self._source_key(node_id, engine) if self.cache is not None else None
            return engine, key if kept else None
        engine = working_engine(engine, [made[origin][1].engine for _, origin in self.tables_into(node)])
        made_from = [[port, made[origin][0]] for port, origin in self.origins(node)]
        if not kept or any(item[1] is None for item in made_from):
            return engine, None
        identity = _identity(node, self.pinned.get(node_id, {}))
        return engine, None if identity is None else digest({**identity, "inputs": made_from, "engine": engine})

    def _computed(self, node: Dict[str, Any]) -> _Made:
        """A node that makes a table: from the cache when it was made before from the same things."""
        node_id = node["id"]
        if node["kind"] == "source":
            source = self.sources[node_id]
            source.check_files()
            self.described[node_id] = source.described()  # as they are now that they are read
        engine, key = self._identified(node, self.made)
        before = self.before.get(node_id)
        if node["kind"] == "source":
            if before is not None and before[0] != key:  # what was made from it was looked up already
                raise self._changed(node_id)
            if source.data is not None and engine != eng.AUTO:
                self._note(node_id, [("dataset", None, eng.detect_backend(source.data), eng.shape(source.data)[0])],
                           engine)
        else:
            self._note(node_id, [(port, origin, self.made[origin][1].engine, self.made[origin][1].rows)
                                 for port, origin in self.tables_into(node)], engine)
        held = self.tables.pop(node_id, None)
        if before is not None and before[0] == key:
            if held is not None or node_id not in self.needed:
                self.made[node_id] = before
                return _Made(before[1], held, True, None if held is None else MEMORY)
        made = self._produced(node, None, engine) if key is None else self._once(node, key, engine)
        self.made[node_id] = key, made.known
        return made

    def _once(self, node: Dict[str, Any], key: str, engine: str) -> _Made:
        """What ``key`` identifies, from the cache or computed; when another node is computing it now, from that one."""
        with self._starting:
            first = self.making.get(key)
            mine: "Future[_Made]" = Future()
            if first is None:
                self.making[key] = mine
        if first is not None:
            while not wait([first], timeout=0.1).done:
                if self.stopped():
                    raise RunCancelled
            if first.exception() is None:
                return replace(first.result(), cached=True, cached_in=MEMORY)
            return self._produced(node, key, engine)
        try:
            where = self.cache._where(key)
            found = None if where is None else self.cache._get(key)
            made = (self._produced(node, key, engine) if found is None else
                    _Made(self.cache._known(key) or Known.of(found[0], found[1]), found[0], True, where))
            mine.set_result(made)
            return made
        except BaseException as exc:
            mine.set_exception(exc)
            raise
        finally:
            with self._starting:
                del self.making[key]

    def _produced(self, node: Dict[str, Any], key: Optional[str], engine: Optional[str] = None) -> _Made:
        """Run a node, and keep what it gives under ``key``."""
        node_id = node["id"]
        origins = [] if node["kind"] == "source" else self.origins(node)
        if engine is None:
            engine = self._identified(node, self.made)[0]
        inputs = [] if node["kind"] == "source" else [
            (port, eng.convert(self.table(origin), engine), self.made[origin][1].sample)
            for port, origin in self.tables_into(node)]
        # a value taken from the first rows makes what uses it as uncertain as they are
        guessed = any(self.made[origin][1].sample for _, origin in self.bound(node))
        node, value = self._with_values(node), None
        started = time.perf_counter()
        if node["kind"] == "source":
            source, files = self.sources[node_id], _signature(self.sources[node_id])
            if key is not None and self.source_keys[node_id] != (files, key):
                raise self._changed(node_id)
            table, sample = load_source(source, engine, self.sample_rows, self.stopped)
            if key is not None and _signature(source) != files:
                raise self._changed(node_id)
        elif node["kind"] == "subpipeline":
            table, sample = _run_subpipeline(node, inputs, self.pinned.get(node_id, {}), self.stopped)
        elif node["kind"] == VALUE:
            table, sample, value = _run_value(node, inputs, engine)
        else:
            table, sample = _run_operation(node, inputs)
        sample = sample or guessed
        seconds = time.perf_counter() - started
        if key is None:
            size = sum(memory.frame_buffers(table).values())
            return _Made(Known.of(table, sample, size=size, seconds=seconds, cost=seconds, value=value), table)
        cost = seconds + sum(self._cost(origin) for origin in {origin for _, origin in origins})
        return _Made(self.cache._put(key, table, sample, seconds=seconds, cost=cost, policy=self.policies[node_id],
                                     value=value), table)

    def _cost(self, node_id: str) -> float:
        """Seconds to have the table of a node again: none that count when it is on disk."""
        key, known = self.made[node_id]
        return 0.0 if key is not None and self.cache is not None and self.cache._saved(key) else known.cost


def _signature(source: Source) -> List[Tuple[str, int, int]]:
    """What tells, without reading them, that the files of a source are not the same."""
    found = []
    for path in source.files:
        stat = os.stat(path)
        found.append((path, stat.st_size, stat.st_mtime_ns))
    return found
