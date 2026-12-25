"""Running a workflow: the nodes it needs, each after those it depends on, with the operations of the catalog.

Before anything runs, the results of other runs that are still good are looked up (:meth:`_Run.survey`): that says
which tables are needed, so what nothing needs is neither read nor computed again. A table is let go when the last
node that uses it is done, unless the run keeps it for who asked (``keep``).

Each round of a loop is a run of its body, with the data of the round already in its inputs. The rounds share with the
run around them the results that are kept and how many nodes can work at once.
"""

import copy
import os
import threading
import time
import uuid
from concurrent.futures import Future, wait
from contextlib import nullcontext
from dataclasses import dataclass, field, replace
from typing import AbstractSet, Any, Callable, Dict, List, Mapping, Optional, Sequence, Set, Tuple

from databroom.core import custom, pipeline_io
from databroom.core import engine as eng
from databroom.core import memory, registry
from databroom.core.broom import Broom
from databroom.core.execution import DEFAULT_SAMPLE_ROWS, StepExecutionError, _apply_at, register_datasets
from databroom.core.snapshots import file_sha256
from databroom.workflow import checks, collected, loops, rounds
from databroom.workflow.bindings import COLLECTED, SAMPLES, with_values
from databroom.workflow.branches import EXPECTED, SELECT, Branches, joins_branches, with_expected, with_places
from databroom.workflow.cache import RESERVE_BYTES, Known, MemoryCache, config_of, digest, semantic_digest
from databroom.workflow.collected import COLLECTION
from databroom.workflow.components import changed_components, given_components
from databroom.workflow.decisions import CASE, DATUM, DECISION_KINDS, IF, OTHER, constants, decide
from databroom.workflow.engines import EngineChoice, resolve_engines, working_engine
from databroom.workflow.graph import (NOTHING_GIVEN, check_graph, decisions_before, dependencies, edges_into, incoming,
                                      plan_nodes, validate_graph, whole_order)
from databroom.workflow.limits import DISK, MEMORY, OFF, resolve_cache_policies, resolve_limits
from databroom.workflow.loops import LOOP_INPUT, OUT, ROUND, SUMMARY, TABLE
from databroom.workflow.model import ERROR_POLICIES, FOR_EACH, WorkflowDefinition, WorkflowError, parse_workflow
from databroom.workflow.parameters import parameter_values, put_values
from databroom.workflow.registry import (ASSERT, FALLBACK, ONLY, PASSING_KINDS, VALUE, ports_of, runs_own_code,
                                         unsafe_retry)
from databroom.workflow.scheduler import run_plan
from databroom.workflow.show import SHOW, first_rows, said, text_of
from databroom.workflow.snapshots import as_it_runs, given_in
from databroom.workflow.sources import (RunCancelled, Source, load_source, pinned_datasets, resolve_sources,
                                       source_key, utc)
from databroom.workflow.values import measure, take_value, value_table

RUN_MODES = ("full", "preview")
KEEP_ALL, KEEP_RESULTS = "all", "results"
KEEP = (KEEP_ALL, KEEP_RESULTS)
RUNNABLE_KINDS = ("source", "operation", "combine", "validation", "custom", "subpipeline", VALUE, *DECISION_KINDS,
                  SELECT, ASSERT, "output", FOR_EACH, SHOW, LOOP_INPUT, COLLECTION)
MAX_LISTED = 1000  # rounds that a run says there are, besides those that ran

SUCCESS = "success"
PARTIAL = "partial"      # of a run: something failed, and what did not depend on it got to its end
FAILED = "failed"
BLOCKED = "blocked"      # it depends on a node that failed
SKIPPED = "skipped"      # a decision chose another branch
NOT_RUN = "not_run"      # left out because the run stopped at another node's failure
CANCELLED = "cancelled"
RUNNING = "running"        # only said to ``progress``, while a node runs
RETRYING = "retrying"      # only said to ``progress``, while it waits to try again
DEFAULT_WAIT_SECONDS = 1.0
CHECKS_FAILED = "checks_failed"  # the code of an "assert" whose table does not meet its rules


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
    A date is a text (``YYYY-MM-DD``) in both.

    ``decision``: the output that an ``if`` or a ``switch`` chose, and those of the cases that were met too
    (``{"port", "also"}``). ``omitted_by``: the decision that leaves the node out, and what it chose (``{"node",
    "port"}``): with the status ``skipped`` it did not run, and in a preview that was asked for that node it ran as if
    its branch had been chosen. ``branches``: for a node that goes on without the branches left out, the nodes it took
    its tables from and those that gave none (``{"used", "missing"}``). ``checks``: what each rule of an ``assert``
    gave (see :func:`databroom.workflow.checks.run_checks`). ``warnings``: what to look at although the node did what
    it had to (``{"code", "message"}``; in a loop, those of its nodes are also of a ``node`` and of ``rounds``:
    ``{"count", "values": the first 3}``).

    ``shown``: what a ``show`` node says: ``{"text", "table"}``, the table as ``{"columns", "rows", "total"}``.
    ``rounds``: of a loop, how many there are (``total``), their ``values`` (the first 1000), the outputs that gave
    nothing in any of them (``left_out``) and what became of those that ``ran``: ``{"number", "value", "status",
    "message", "node": the one that failed, "checks": of an ``assert`` that did, its critical rules that were not met,
    "rows": {output: how many}, "shown": [{"node", "text", "table"}]}``.
    ``outputs``: each thing that a loop gives, by its port: ``{"name", "type", "rows", "columns", "value"}``; of a
    collection, ``value`` says what is in it (see :meth:`RunResult.collection`). ``rows`` and ``columns`` are those of
    its first table, or of its summary."""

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
    decision: Optional[Dict[str, Any]] = None
    omitted_by: Optional[Dict[str, str]] = None
    branches: Optional[Dict[str, List[str]]] = None
    checks: Optional[List[Dict[str, Any]]] = None
    warnings: List[Dict[str, Any]] = field(default_factory=list)
    shown: Optional[Dict[str, Any]] = None
    rounds: Optional[Dict[str, Any]] = None
    outputs: Optional[Dict[str, Dict[str, Any]]] = None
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
                "values": dict(self.values), "value": self.value, "decision": copy.deepcopy(self.decision),
                "omitted_by": None if self.omitted_by is None else dict(self.omitted_by),
                "branches": copy.deepcopy(self.branches), "checks": copy.deepcopy(self.checks),
                "warnings": copy.deepcopy(self.warnings), "shown": copy.deepcopy(self.shown),
                "rounds": copy.deepcopy(self.rounds), "outputs": copy.deepcopy(self.outputs)}

    @property
    def failed_rounds(self) -> List[Dict[str, Any]]:
        """The rounds of a loop that failed: with some of them, what it gives is only a part."""
        return [item for item in (self.rounds or {}).get("ran", []) if item["status"] == FAILED]


@dataclass
class RunResult:
    """One run: ``nodes`` in the order they were planned, ``outputs`` (node id -> name) the results that can be
    published and ``source_files`` what was read. ``digest`` is :func:`semantic_digest` of what ran. ``status``:
    ``success``, ``partial`` (something failed and, with ``error_policy`` ``fail_branch``, what did not depend on it got
    to its end, or some rounds of a loop failed and it went on with the others), ``failed`` or ``cancelled``.
    ``sources``: for each source node, and each one that gave a snapshot, its ``files`` (path, bytes, when they
    were modified), how many ``steps`` they went through and the ``digest`` of all that, when it is known (a run with a
    cache). ``artifacts``: the files :func:`publish_outputs` wrote. ``parameters``: what each parameter
    of the workflow was worth, ``{"id", "type", "value", "level"}``, and where it came from: the ``"run"``, the
    ``"workflow"``, the ``"project"``, ``"global"`` (the computer) or nowhere (``None``).
    ``skipped_outputs`` (node id -> name): those in a branch that was not chosen, which have no result and are not
    published. ``loop``: of :func:`run_round`, the round it is of: ``{"node", "number", "value", "total", "values"}``,
    and then ``nodes`` are those inside that loop."""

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
    skipped_outputs: Dict[str, str] = field(default_factory=dict)
    loop: Optional[Dict[str, Any]] = None
    _tables: Dict[str, Any] = field(default_factory=dict, init=False, repr=False)
    _keys: Dict[str, str] = field(default_factory=dict, init=False, repr=False)
    _cache: Optional[MemoryCache] = field(default=None, init=False, repr=False)
    _ran: Any = field(default=None, init=False, repr=False)  # the workflow and its sources, to take a snapshot

    def kept(self, node_id: str) -> Optional[str]:
        """Where the rows a node gave are now: ``"result"`` (this run holds them), ``"memory"`` or ``"disk"`` (the
        cache does, until it needs the room), or ``None``: they have to be computed again. Of a loop, those of the
        table that is seen when none of its outputs is asked for."""
        name = self._result(node_id, None)
        if name in self._tables:
            return "result"
        return self._cache._where(self._keys[name]) if self._cache is not None and name in self._keys else None

    def _result(self, node_id: str, port: Optional[str]) -> str:
        """The name of the result that a node gave by one of its outputs, which can be called as the loop calls it."""
        given = self.nodes[node_id].outputs if node_id in self.nodes else None
        if given is None:
            return node_id
        if port is None:
            port = next((name for name, item in given.items() if item["type"] == "dataset"), SUMMARY)
        elif port not in given:
            port = next((name for name, item in given.items() if item["name"] == port), port)
        return _named(node_id, port)

    def _rounds_into(self, node_id: str, port: Optional[str]) -> List[Dict[str, Any]]:
        """The rounds of a loop that gave rows to one of its tables, which are in it one after the other."""
        node = next((item for item in self._ran[0].nodes if item["id"] == node_id), None)
        run, name = self.nodes.get(node_id), _port_of(self._result(node_id, port))
        inner = next((item for item in loops.outputs_inside(node) if OUT + item["id"] == name), None) if node else None
        if run is None or run.rounds is None or inner is None or inner["kind"] != "output" or (
                inner["config"].get("shape", loops.ROWS) != loops.ROWS):
            raise _request_error(f"Node '{node_id}' has no output '{port}' with the rows of each round one after the "
                                 "other")
        return [item for item in run.rounds["ran"] if name in item["rows"]]

    def round_tables(self, node_id: str, port: Optional[str] = None, form: str = collected.DICT) -> Any:
        """The table that each round of a loop gave to one of its outputs (its name or its port; the first one when it
        is not said), as a ``"dict"`` (the value of the round -> its table), a ``"list"`` or a ``"tuple"``. The errors
        are those of :meth:`data`, and ``invalid_request`` when that output does not have the rows of the rounds one
        after the other."""
        if form not in (collected.DICT, collected.LIST, collected.TUPLE):
            raise _request_error("The tables of the rounds are a dict, a list or a tuple")
        ran, found, start = self._rounds_into(node_id, port), [], 0
        table = self.data(node_id, port=port)
        for item in ran:
            rows = item["rows"][_port_of(self._result(node_id, port))]
            part = _part(table, start, rows)
            found.append(part if eng.is_polars(part) else part.reset_index(drop=True))
            start += rows
        if form == collected.DICT:
            return {item["value"]: part for item, part in zip(ran, found)}
        return found if form == collected.LIST else tuple(found)

    def collection(self, node_id: str, port: Optional[str] = None) -> Any:
        """The ``list``, ``tuple``, ``set`` or ``dict`` that a loop gathered, by its name or its port (the first one
        when it is not said). ``WorkflowError``: ``no_data``."""
        given = (self.nodes[node_id].outputs if node_id in self.nodes else None) or {}
        if port is None:
            port = next((name for name, item in given.items() if item["type"] != "dataset"), None)
        else:
            port = _port_of(self._result(node_id, port))
        if port not in given or given[port]["type"] == "dataset":
            raise WorkflowError("no_data", f"Node '{node_id}' gave no such collection in this run", node_id)
        return collected.as_python(given[port]["value"])

    @property
    def warnings(self) -> List[Dict[str, Any]]:
        """What the nodes say that has to be looked at although they did what they had to: ``{"node_id", "code",
        "message"}``."""
        return [{"node_id": node.node_id, **item} for node in self.nodes.values() for item in node.warnings]

    def data(self, node_id: str, offset: int = 0, limit: Optional[int] = None, port: Optional[str] = None,
             round_number: Optional[int] = None):
        """A copy of the rows a node gave, or of ``limit`` of them from ``offset``. ``port``: by which of its outputs,
        for an ``assert``, whose ``"report"`` is there also when it failed, and for a loop, whose tables can also be
        called by their name; without it, its first table, or its ``"summary"``. ``round_number``: only the rows of a
        round of the loop, counted from 1. ``WorkflowError``: ``no_data``
        (it gave none) or ``not_kept`` (they are nowhere now; run up to that node to have them)."""
        if offset < 0 or (limit is not None and limit < 0):
            raise _request_error("'offset' and 'limit' are 0 or more")
        if round_number is not None:
            start = 0
            for item in self._rounds_into(node_id, port):
                rows = item["rows"][_port_of(self._result(node_id, port))]
                if item["number"] == round_number:
                    return self.data(node_id, start + offset, max(min(rows - offset, rows if limit is None else limit),
                                                                  0), port)
                start += rows
            raise WorkflowError("no_data", f"The round {round_number} of '{node_id}' gave no rows there", node_id)
        if port == checks.REPORT and node_id in self.nodes and self.nodes[node_id].checks is not None:
            engine = self.nodes[node_id].engine or eng.PANDAS
            return _part(checks.report_table(self.nodes[node_id].checks or [], engine), offset, limit)
        name = self._result(node_id, port)
        table = self._tables.get(name)
        if table is None and self._cache is not None and name in self._keys:
            found = self._cache._get(self._keys[name])
            table = None if found is None else found[0]
        if table is None:
            outputs = self.nodes[node_id].outputs if node_id in self.nodes else None
            if outputs is not None and outputs.get(_port_of(name), {}).get("type") != "dataset":
                raise WorkflowError("no_data", f"Node '{node_id}' gave no table by '{port}' in this run", node_id)
            if node_id in self.nodes and self.nodes[node_id].status == SUCCESS and _gives_table(self.nodes[node_id]):
                raise WorkflowError("not_kept", f"The rows of node '{node_id}' are not kept any more; run up to it to "
                                                "have them again", node_id)
            left_out = self.nodes[node_id].omitted_by if node_id in self.nodes else None
            raise WorkflowError("no_data", f"Node '{node_id}' has no data in this run" + (
                "" if left_out is None else f": '{left_out['node']}' chose another branch"
                if left_out["port"] not in self._empty(left_out["node"]) else
                f": no round of '{left_out['node']}' gave anything there"), node_id)
        return eng.copy_df(_part(eng.separate_view(table), offset, limit))

    def _empty(self, node_id: str) -> List[str]:
        """The outputs of a loop that gave nothing."""
        run = self.nodes.get(node_id)
        return [] if run is None or run.rounds is None else run.rounds["left_out"]

    def failing_rows(self, node_id: str, check: int, columns: Optional[str] = None, offset: int = 0,
                     limit: Optional[int] = None):
        """The rows that do not meet a rule of an ``assert``: the one at the position ``check``, for one of its
        ``columns`` when it looks at several. ``WorkflowError``: ``invalid_request`` (it is not a rule about rows, or it
        could not be checked), ``no_data`` or ``not_kept`` (the table is nowhere now)."""
        nodes = {node["id"]: node for node in self._ran[0].nodes}
        node, run = nodes.get(node_id), self.nodes.get(node_id)
        if node is None or node["kind"] != ASSERT or run is None or run.checks is None:
            raise _request_error(f"Node '{node_id}' checked no rules in this run")
        if not 0 <= check < len(node["config"]["checks"]):
            raise _request_error(f"Node '{node_id}' has no rule {check}")
        tables = {port: self.data(edges[0]["from"]["node"], port=edges[0]["from"]["port"])
                  for port, edges in incoming(self._ran[0])[node_id].items() if port != FALLBACK
                  and not port.startswith("binding:")}
        engine = eng.detect_backend(tables["input"])
        types = {target: source.get("type") for target, source in (node.get("bindings") or {}).items()}
        values = {target: (types.get(target), value) for target, value in run.values.items()}
        try:
            found = checks.failing_rows(tables.pop("input"), node, check, values,
                                        {port[len("ref:"):]: eng.convert(table, engine)
                                         for port, table in tables.items()}, columns)
        except Exception as exc:  # engines and operations raise many types
            raise WorkflowError("invalid_request", f"Node '{node_id}': {exc}", node_id) from exc
        return _part(found, offset, limit)

    def to_dict(self) -> Dict[str, Any]:
        """The run as JSON data, without the tables: the record of what was done, with what and how it went."""
        return {"run_id": self.run_id, "workflow_id": self.workflow_id, "digest": self.digest, "mode": self.mode,
                "scope": self.scope, "targets": list(self.targets), "status": self.status,
                "seconds": self.seconds, "outputs": dict(self.outputs), "started_at": self.started_at,
                "error_policy": self.error_policy, "engine": self.engine,
                "sources": copy.deepcopy(self.sources), "artifacts": [dict(item) for item in self.artifacts],
                "parameters": [dict(item) for item in self.parameters],
                "skipped_outputs": dict(self.skipped_outputs), "loop": copy.deepcopy(self.loop),
                "nodes": [node.to_dict() for node in self.nodes.values()]}


def _request_error(message: str) -> WorkflowError:
    return WorkflowError("invalid_request", message)


def _part(table: Any, offset: int, limit: Optional[int]) -> Any:
    if not offset and limit is None:
        return table
    if eng.is_polars(table):
        return table.slice(offset, limit)
    return table.iloc[offset:None if limit is None else offset + limit]


# A result is named by its node. Each one of a loop, and what an "assert" says of its table, by the node and the output
_REPORT = "\0report"


def _named(node_id: str, port: str) -> str:
    return f"{node_id}\0{port}"


def _result_of(end: Mapping[str, str], node: Mapping[str, Any]) -> str:
    """The name of what comes out of a connection."""
    several = node["kind"] == FOR_EACH or node["kind"] == ASSERT and end["port"] == checks.REPORT
    return _named(end["node"], end["port"]) if several else end["node"]


def _node_of(name: str) -> str:
    return name.partition("\0")[0]


def _port_of(name: str) -> str:
    return name.partition("\0")[2]


def _gives_table(run: NodeRun) -> bool:
    """Whether a node that is done has rows to look at."""
    return run.shown is None and run.columns is not None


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


def _join_present(node: Dict[str, Any], inputs: Inputs, places: Sequence[int]) -> Tuple[Any, bool]:
    """What a ``concat`` gives of the branches that ran. ``places``: the one of each table among all its connections,
    since the names that ``source_column`` writes are those they have when none is missing."""
    config = node["config"]
    params = dict(registry.get("concat").bind(config.get("args", []), config.get("kwargs", {})))
    column = params.pop("source_column", None)
    if column and params.get("how") == "horizontal":
        raise registry.OperationError("source_column only applies to vertical concatenation")
    if len(inputs) > 1:
        table, sample = _run_operation({**node, "config": {**config, "args": [], "kwargs": params}}, inputs)
    else:
        table, sample = eng.copy_df(inputs[0][1]), inputs[0][2]
    if column:
        table = with_places(table, column, [(f"_input{place}" if place else "main", eng.shape(part)[0])
                                            for place, (_, part, _) in zip(places, inputs)])
    return table, sample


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
    if node["kind"] == FOR_EACH:
        if runs_own_code(node):
            return None
        return {"loop": [config["over"], config["variable"], config_of(node)["body"]]}
    if node["kind"] == SHOW:
        return {"shows": [config.get("text"), config.get("rows")], "bindings": node.get("bindings") or {}}
    if node["kind"] == VALUE:
        return {"value": [config["measure"], config.get("column"), config["type"]]}
    if node["kind"] in DECISION_KINDS:
        cases = [[case["id"], case.get("values"), case.get("condition")] for case in config.get("cases") or []]
        return {"decides": [node["kind"], config.get("condition"), config.get("mode"), cases],
                "bindings": node.get("bindings") or {}}
    if node["kind"] == ASSERT:
        return {"checks": config["checks"], "bindings": node.get("bindings") or {}}
    if node["kind"] == SELECT:
        return {"expected": config[EXPECTED]}
    if node["kind"] == "subpipeline":
        document = pipeline_io.migrate(config["pipeline"])
        if any(step["function"] == custom.OPERATION for step in document["steps"]):
            return None
        return {"steps": document["steps"], "datasets": document["datasets"],
                "files": {alias: file_sha256(source["path"]) for alias, source in pinned.items()}}
    if config["operation"] == custom.OPERATION:
        return None
    return {"operation": config["operation"], "args": config.get("args", []), "kwargs": config.get("kwargs", {}),
            **({"expected": config[EXPECTED]} if config.get(EXPECTED) else {})}


def _looks_at_other_rows(node: Dict[str, Any], source: Optional[Source]) -> bool:
    """Whether what a node gives for the first rows may not be what it gives for them within all the rows."""
    config = node["config"]
    if node["kind"] in PASSING_KINDS:
        return False
    if node["kind"] == "source":
        steps = source.steps if source is not None else []
    elif node["kind"] == "subpipeline":
        steps = pipeline_io.migrate(config["pipeline"])["steps"]
    elif node["kind"] in ("combine", VALUE, FOR_EACH):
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


@dataclass
class _Body:
    """The inside of a loop as it is before any round: its nodes in order (``plan``), which of them give something and
    what its decisions say of the others."""

    flow: WorkflowDefinition
    plan: Tuple[str, ...]
    giving: Tuple[str, ...]
    controls: Dict[str, Set[str]]
    waits: Dict[str, Set[str]]
    pinned: Dict[str, Dict[str, Dict[str, Any]]]


def _body(workflow: WorkflowDefinition, node: Mapping[str, Any], pinned: Mapping[str, Dict[str, Dict[str, Any]]],
          targets: Optional[Sequence[str]] = None) -> _Body:
    """What runs in each round of a loop: all that ``targets`` need (everything, when there are none), or else what is
    needed by the nodes that give something. ``pinned``: the snapshots that the pipelines inside carry."""
    flow = loops.body_of(workflow, node)
    giving = tuple(targets) if targets is not None else tuple(
        inner["id"] for inner in flow.nodes if inner["kind"] in loops.GIVING_KINDS)
    plan = plan_nodes(flow, scope="until", targets=giving) if giving else plan_nodes(flow)
    return _Body(flow, plan, giving, *decisions_before(flow, plan, giving),
                 {node_id: pinned[node_id] for node_id in plan if node_id in pinned})


def _only_for(workflow: WorkflowDefinition, node: Mapping[str, Any], targets: Sequence[str]) -> WorkflowDefinition:
    """The workflow with only what ``targets`` need inside a loop: the rest can be unfinished."""
    flow, document = loops.body_of(workflow, node), workflow.document
    plan = set(plan_nodes(flow, scope="until", targets=targets))
    body = {"nodes": [inner for inner in flow.nodes if inner["id"] in plan],
            "edges": [edge for edge in flow.edges if edge["to"]["node"] in plan]}
    next(item for item in document["definition"]["nodes"] if item["id"] == node["id"])["config"]["body"] = body
    return parse_workflow(document)


@dataclass
class _Look:
    """One round of a loop to look at: its inside is what the run gives. ``found``: what it was, once it ran."""

    node_id: str
    targets: Tuple[str, ...]
    progress: Optional[Callable[[str, str], None]] = None
    found: "Optional[Tuple[_Run, Dict[str, NodeRun], str, Dict[str, Any]]]" = None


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
                 global_parameters: Optional[Sequence[Mapping[str, Any]]] = None,
                 loop_rounds: Optional[Mapping[str, Any]] = None,
                 on_round: Optional[Callable[[str, int, int], None]] = None) -> RunResult:
    """
    Run a workflow, or the part of it that ``scope`` and ``targets`` need (see :func:`plan_nodes`).

    Args:
        inputs: the data of the source nodes, by node id or by their ``config.source``: a table, a file path, a
            snapshot or a source definition (``{"path", "file_type"?, "read_options"?, "sha256"?, "steps"?,
            "datasets"?, "engine"?}``). Without one, a source uses its ``config.definition``.
        mode: ``"full"`` reads every row; ``"preview"`` only the first ``sample_rows`` of each source. A preview of one
            target shows it also when a decision leaves it out, as if its branch had been chosen
            (``NodeRun.omitted_by``), and an ``assert`` marks what its rules refuse and lets it go on. A loop runs one
            round, the first one or that of ``loop_rounds``.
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
        loop_rounds: for a preview, which round of each loop to run: the value of the round, by the id of the loop.
        on_round: called with the id of a loop, how many of its rounds are done and how many there are, after each one.
            As ``progress``, never twice at the same time.

    Raises:
        WorkflowError: nothing ran: the graph cannot run, a node kind is not supported, a source cannot be found,
            a parameter that is needed has no value or the request is wrong. A node that fails while running is
            reported in the result instead.
    """
    return _run_workflow(workflow, None, inputs=inputs, scope=scope, targets=targets, mode=mode,
                         sample_rows=sample_rows, engine=engine, default_engine=default_engine, cache=cache,
                         cancel=cancel, base_dir=base_dir, progress=progress, error_policy=error_policy, limits=limits,
                         default_limits=default_limits, keep=keep, interrupt=interrupt, components=components,
                         parameters=parameters, project_parameters=project_parameters,
                         global_parameters=global_parameters, loop_rounds=loop_rounds, on_round=on_round)


def run_round(workflow: WorkflowDefinition, node_id: str, *, targets: Sequence[str] = (),
              inputs: Optional[Mapping[str, Any]] = None, mode: str = "full", sample_rows: int = DEFAULT_SAMPLE_ROWS,
              engine: Optional[str] = None, default_engine: Optional[str] = None, cache: Optional[MemoryCache] = None,
              cancel: Optional[Callable[[], bool]] = None, base_dir: Any = None,
              progress: Optional[Callable[[str, str], None]] = None, limits: Optional[Mapping[str, Any]] = None,
              default_limits: Optional[Mapping[str, Any]] = None, interrupt: Optional[Callable[[], None]] = None,
              components: Optional[Mapping[str, Mapping[str, Any]]] = None,
              parameters: Optional[Mapping[str, Any]] = None,
              project_parameters: Optional[Sequence[Mapping[str, Any]]] = None,
              global_parameters: Optional[Sequence[Mapping[str, Any]]] = None,
              loop_rounds: Optional[Mapping[str, Any]] = None) -> RunResult:
    """
    Run one round of a loop to see what is inside: what the loop ``node_id`` needs, and then, of its body, ``targets``
    and what they need (everything, without any); with ``targets``, the rest of the body can be unfinished. The result
    is about the nodes inside, with all their tables, and ``RunResult.loop`` says which round it is. Nothing of it is an
    output of the workflow. What does not depend on a node that fails goes on. The round is the first one, or that of
    ``loop_rounds``.

    The other arguments are those of :func:`run_workflow`; ``progress`` is told of the nodes inside.

    Raises:
        WorkflowError: as :func:`run_workflow`, and also ``invalid_request`` (the node is not a loop), ``no_rounds``
            (there are none), ``unknown_round`` or ``inputs_failed``: something before the loop failed.
    """
    node = loops.loop_of(workflow, node_id)
    look = _Look(node_id, tuple(targets), progress)
    if "snapshot" in node:
        raise _request_error(f"Node '{node_id}' gives its snapshot: it has no rounds")
    if targets:
        workflow = _only_for(workflow, node, targets)
    return _run_workflow(workflow, look, inputs=inputs, scope="until", targets=(node_id,), mode=mode,
                         sample_rows=sample_rows, engine=engine, default_engine=default_engine, cache=cache,
                         cancel=cancel, base_dir=base_dir, progress=None, error_policy=ERROR_POLICIES[0],
                         limits=limits, default_limits=default_limits, keep=KEEP_RESULTS, interrupt=interrupt,
                         components=components, parameters=parameters, project_parameters=project_parameters,
                         global_parameters=global_parameters, loop_rounds=loop_rounds, on_round=None)


def _run_workflow(workflow: WorkflowDefinition, look: Optional[_Look], *, inputs, scope, targets, mode, sample_rows,
                  engine, default_engine, cache, cancel, base_dir, progress, error_policy, limits, default_limits, keep,
                  interrupt, components, parameters, project_parameters, global_parameters, loop_rounds,
                  on_round) -> RunResult:
    """:func:`run_workflow`, or the inside of a round of a loop (``look``)."""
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
    if loop_rounds and mode == "full" and look is None:
        raise _request_error("'loop_rounds' is for a preview: a full run goes over all the rounds")
    not_loops = sorted(set(loop_rounds or {}) - {node["id"] for node in workflow.nodes if node["kind"] == FOR_EACH})
    if not_loops:
        raise _request_error(f"'loop_rounds': '{not_loops[0]}' is not a loop of the workflow")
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
    if look is None:
        validate_graph(workflow, node_ids=plan)
    else:  # the loop itself does not have to give anything
        for problem in check_graph(workflow, node_ids=plan):
            if (problem.code, problem.node_id) != (NOTHING_GIVEN, look.node_id):
                raise problem
    for node_id in plan:
        if nodes[node_id]["kind"] not in RUNNABLE_KINDS:
            raise WorkflowError("unsupported_capability",
                                f"Node '{node_id}': '{nodes[node_id]['kind']}' nodes cannot run yet", node_id)
    controls, waits = decisions_before(workflow, plan, targets)
    # what a decision may leave out is not asked for before it is known
    sources = resolve_sources(workflow, plan, inputs, base_dir,
                              plan if policy == "fail_branch" else {*controls, *waits})
    for node_id, source in sources.items():
        unsafe = unsafe_retry(nodes[node_id], source.runs_functions())
        if unsafe is not None:
            raise unsafe
    pinned = pinned_datasets(workflow, plan, base_dir)
    bodies = {}
    for node_id in plan:
        if nodes[node_id]["kind"] == FOR_EACH and "snapshot" not in nodes[node_id]:
            flow = loops.body_of(workflow, nodes[node_id])
            bodies[node_id] = _body(
                workflow, nodes[node_id], pinned_datasets(flow, [node["id"] for node in flow.nodes], base_dir),
                None if look is None or look.node_id != node_id else look.targets)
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
               progress, _value_types(asked, plan),
               Branches({node["id"]: node for node in asked.nodes}, whole_order(asked), edges_into(asked), plan,
                        targets, targets[0] if mode == "preview" and len(targets) == 1 else None))
    run.bodies, run.chosen_rounds, run.on_round, run.look = bodies, dict(loop_rounds or {}), on_round, look
    run.parallel = allowed.parallel
    run.slots = threading.BoundedSemaphore(allowed.parallel) if allowed.parallel > 1 else None
    started_at = utc(time.time())
    run.survey(targets, keep)
    results, status = _carry_out(
        run, policy=policy, parallel=allowed.parallel, controls=controls, waits=waits, interrupt=interrupt,
        alone={node_id for node_id in plan if runs_own_code(nodes[node_id])
               or node_id in sources and sources[node_id].runs_functions()})
    chosen_engine = next((name for name in (engine, execution.get("engine"), default_engine)
                          if name not in (None, "inherit")), eng.AUTO)
    if look is not None:
        found = _looked_at(look, results, workflow.id, mode, policy, chosen_engine, made_from)
        found.source_files, found.sources = _files_of(sources, pinned), {
            node_id: {**item, "digest": run.read_digest(results[node_id])} for node_id, item in run.described.items()}
        found.seconds, found.started_at = time.perf_counter() - started, started_at
        found.parameters, found._cache = [item.to_dict() for item in known], cache
        return found
    fed = {edge["from"]["node"] for edge in dependencies(workflow) if edge["to"]["node"] in results}
    if status == FAILED and policy == "fail_branch" and any(
            result.status == SUCCESS and node_id not in fed for node_id, result in results.items()):
        status = PARTIAL
    if status == SUCCESS and any(result.failed_rounds for result in results.values()):
        status = PARTIAL
    outputs = {node_id: nodes[node_id]["config"]["name"] for node_id, result in results.items()
               if nodes[node_id]["kind"] == "output" and result.status == SUCCESS}
    for node in asked.nodes:
        if node["id"] in results and "snapshot" not in node:
            results[node["id"]].values = {**given.get(node["id"], {}), **run.values.get(node["id"], {})}
        if node["id"] in results and node["id"] in made_from and "snapshot" not in node:
            results[node["id"]].component = made_from[node["id"]]
        if "snapshot" in node and node["id"] in results:
            results[node["id"]].snapshot = {"path": sources[node["id"]].path, "sha256": node["snapshot"]["sha256"],
                                            "taken_at": node["snapshot"].get("taken_at")}
    result = RunResult(f"run_{uuid.uuid4().hex[:12]}", workflow.id, semantic_digest(asked), mode, scope,
                       tuple(targets), status, results, outputs if status in (SUCCESS, PARTIAL) else {},
                       _files_of(sources, pinned), time.perf_counter() - started, started_at, policy, chosen_engine,
                       {node_id: {**item, "digest": run.read_digest(results[node_id])}
                        for node_id, item in run.described.items()}, parameters=[item.to_dict() for item in known],
                       skipped_outputs={node_id: nodes[node_id]["config"]["name"] for node_id, item in results.items()
                                        if nodes[node_id]["kind"] == "output" and item.status == SKIPPED})
    result._ran = asked, {node_id: replace(source, data=None) for node_id, source in sources.items()}
    result._cache = cache
    _hand_over(run, results, result)
    return result


def _value_types(workflow: WorkflowDefinition, plan: Sequence[str]) -> Dict[str, str]:
    """The type of each result that is a value, or a collection of them."""
    found = {}
    for node in workflow.nodes:
        if node["id"] in plan and node["kind"] == VALUE:
            found[node["id"]] = node["config"]["type"]
        elif node["id"] in plan and node["kind"] == FOR_EACH:
            found.update({_named(node["id"], port): kind for port, kind in loops.given_types(node).items()
                          if kind != "dataset"})
    return found


def _files_of(sources: Mapping[str, Source], pinned: Mapping[str, Mapping[str, Mapping[str, Any]]]) -> Tuple[str, ...]:
    return tuple(dict.fromkeys([path for source in sources.values() for path in source.files]
                               + [item["path"] for items in pinned.values() for item in items.values()]))


def _hand_over(run: "_Run", results: Mapping[str, NodeRun], result: RunResult) -> None:
    """Give a result the tables that the run kept for it, and what identifies the others."""
    names = {name for node_id in results for name in run.names(node_id)}
    result._tables = {name: table for name, table in run.tables.items()
                      if name in names and results[_node_of(name)].status == SUCCESS}
    result._keys = {name: key for name, (key, _) in run.made.items() if key is not None and name in names}


def _looked_at(look: _Look, before: Mapping[str, NodeRun], workflow_id: str, mode: str, policy: str, engine: str,
               made_from: Mapping[Any, Dict[str, Any]]) -> RunResult:
    """The result of :func:`run_round`."""
    if look.found is None:
        wrong = next((run for run in before.values() if run.status == FAILED), None)
        if wrong is not None and isinstance(wrong.error, WorkflowError):  # there is no such round
            raise wrong.error
        if wrong is not None:
            raise WorkflowError("inputs_failed", f"Node '{wrong.node_id}' failed, and the loop needs it: "
                                                 f"{wrong.message}" if wrong.node_id != look.node_id else
                                f"The loop '{look.node_id}' could not start: {wrong.message}", wrong.node_id)
        left_out = before[look.node_id].omitted_by
        if left_out is not None:
            raise WorkflowError("inputs_failed", f"The loop '{look.node_id}' does not run: '{left_out['node']}' chose "
                                                 "another branch", look.node_id)
        raise WorkflowError("cancelled", "The run was cancelled before the loop", look.node_id)
    run, results, status, loop = look.found
    if status == FAILED and any(item.status == SUCCESS for item in results.values()):
        status = PARTIAL
    for node_id, item in results.items():
        item.values = {**run.given_values.get(node_id, {}), **run.values.get(node_id, {})}
        item.component = made_from.get((look.node_id, node_id))
    result = RunResult(f"run_{uuid.uuid4().hex[:12]}", workflow_id, semantic_digest(run.flow), mode,
                       "until" if look.targets else "all", look.targets, status, results, {}, (), error_policy=policy,
                       engine=engine, loop=loop)
    result._ran = run.flow, {}
    _hand_over(run, results, result)
    return result


def _carry_out(run: "_Run", *, policy: str, parallel: int, controls: Mapping[str, Set[str]],
               waits: Mapping[str, Set[str]], alone: AbstractSet[str] = frozenset(),
               interrupt: Optional[Callable[[], None]] = None) -> Tuple[Dict[str, NodeRun], str]:
    """Every node of the plan of a run, each at its turn: what happened to them, and to all of it."""
    nodes = run.nodes
    done: Dict[str, NodeRun] = {}
    status = SUCCESS

    def settle(node_id: str) -> bool:
        """What becomes of a node without running it, if that is so."""
        # its alternative is not something it depends on until it fails
        needs = [done[origin].status for origin in [_node_of(name) for _, name in run.origins(nodes[node_id])]
                 + sorted(controls.get(node_id, ()))]
        if status != CANCELLED and run.branches.left_out(node_id) is not None:
            became = SKIPPED
        elif status != CANCELLED and (FAILED in needs or BLOCKED in needs):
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
        # a loop only waits for its rounds, whose nodes take a place each
        with nullcontext() if run.slots is None or nodes[node_id]["kind"] == FOR_EACH else run.slots:
            run.say(node_id, RUNNING)
            return run.node(nodes[node_id])

    def finish(node_id: str, result: NodeRun) -> None:
        nonlocal status
        done[node_id] = result
        if result.status == SUCCESS and result.decision is not None:
            run.branches.decided(node_id, result.decision["port"])
        if result.status == SUCCESS and result.rounds is not None and result.rounds["left_out"]:
            run.branches.gave_nothing(node_id, result.rounds["left_out"])
        omission = (run.branches.left_out if result.status == SKIPPED else run.branches.not_chosen)(node_id)
        if omission is not None and result.status != CANCELLED:
            result.omitted_by = {"node": omission.decision,
                                 "port": run.branches.chosen.get(omission.decision, omission.port)}
        if result.status == FAILED:
            status = FAILED if status == SUCCESS else status
        elif result.status == CANCELLED:
            status = CANCELLED
        run.let_go(node_id, result.status == FAILED or any(not item["passed"] for item in result.checks or []))
        run.say(node_id, result.status)
        if result.status == FAILED and policy == "fail_fast" and not run.halted.is_set():
            run.halted.set()
            if interrupt is not None and run.working:
                interrupt()

    run_plan(run.plan, {node_id: {*run.reads[node_id], *controls.get(node_id, ()), *waits.get(node_id, ())}
                        for node_id in run.plan}, parallel=parallel, settle=settle, work=work, done=finish,
             room=run.fits, halt=run.halted.set, alone=alone)
    if status == SUCCESS and run.given_up():  # given up while the last node ran
        status = CANCELLED
    return {node_id: done[node_id] for node_id in run.plan}, status


@dataclass
class _Made:
    """What a node gives: what is known of it, its table (``None``: nothing in this run needs it) and, when it was not
    computed, where it was taken from."""

    known: Known
    table: Any = None
    cached: bool = False
    cached_in: Optional[str] = None


@dataclass
class _Entering:
    """A table that goes into a round: what identifies it and what is known of it."""

    key: Optional[str]
    known: Known
    table: Any
    approximate: bool


@dataclass
class _Loop:
    """What a loop gave. ``record``: its ``rounds`` and ``warnings``, as JSON data; the results, by their output."""

    record: Dict[str, Any]
    made: Dict[str, Tuple[Optional[str], Known]]
    tables: Dict[str, Any]
    cached_in: Optional[str] = None


@dataclass
class _Outcome:
    """What a round gave. ``record``: what a run says of it; ``given``: the table or the value of each output."""

    record: Dict[str, Any]
    given: Dict[str, Any] = field(default_factory=dict)
    warnings: List[Tuple[str, str, str]] = field(default_factory=list)  # (the node, the code, the message)
    error: Optional[BaseException] = None


def _key_by(key: str, port: str) -> str:
    """What identifies one of the results of a loop."""
    return digest({"loop": key, "port": port})


def _in_rounds(outcomes: Sequence[_Outcome], total: int) -> List[Dict[str, Any]]:
    """The warnings of the nodes inside, once each, with the rounds they are of."""
    found: Dict[Tuple[str, str], List[Tuple[Any, str]]] = {}
    for outcome in outcomes:
        for node_id, code, message in outcome.warnings:
            found.setdefault((node_id, code), []).append((outcome.record["value"], message))
    notes = []
    for (node_id, code), given in found.items():
        first = [value for value, _ in given[:3]]
        names = ", ".join(f"'{said(value)}'" for value in first) + (", …" if len(given) > 3 else "")
        where = f"in {len(given)} of its {total} rounds ({names})" if total > 1 else "inside"
        notes.append({"code": code, "message": f"'{node_id}', {where}: {given[0][1]}", "node": node_id,
                      "rounds": {"count": len(given), "values": first}})
    return notes


def _output_name(node: Mapping[str, Any], port: str) -> str:
    """How to call an output of a node that decides."""
    case = next((case for case in node["config"].get("cases") or [] if f"{CASE}{case['id']}" == port), None)
    if node["kind"] == IF or case is None:
        return f"'{port}'"
    return f"the case '{case.get('label') or case['id']}'"


class _Run:
    """The tables and identities of one run, node by node. The nodes may be in several threads: what they share is
    only added to, and only the thread that asked for the run takes tables away."""

    def __init__(self, workflow: WorkflowDefinition, plan: Sequence[str], sources: Dict[str, Source],
                 pinned: Dict[str, Dict[str, Dict[str, Any]]], engines: Dict[str, EngineChoice],
                 sample_rows: Optional[int], cache: Optional[MemoryCache], cancel: Optional[Callable[[], bool]],
                 progress: Optional[Callable[[str, str], None]] = None,
                 value_types: Optional[Mapping[str, str]] = None, branches: Optional[Branches] = None):
        self.flow = workflow
        self.plan = plan
        self.branches = branches or Branches({}, (), {}, ())
        self.notes: Dict[str, Dict[str, Any]] = {}  # what the record of a node says besides its table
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
        self.connected = {(edge["from"]["node"], edge["from"]["port"]) for edge in workflow.edges}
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
        self.parallel = 1
        self.slots: Optional[threading.BoundedSemaphore] = None   # how many nodes can work, those of rounds too
        self.foreseen: Set[str] = set()  # nodes that give no table of their own and are known from other runs
        # loops: what is inside, which round a preview runs, who is told of the rounds and which one is looked at
        self.bodies: Dict[str, _Body] = {}
        self.chosen_rounds: Dict[str, Any] = {}
        self.on_round: Optional[Callable[[str, int, int], None]] = None
        self.look: Optional[_Look] = None
        # a round: what goes into it, the values its nodes got and whether it only tells which columns come out
        self.entering: Dict[str, _Entering] = {}
        self.given_values: Dict[str, Dict[str, Any]] = {}
        self.trial = False

    def names(self, node_id: str) -> List[str]:
        """The names of the results of a node."""
        node = self.nodes[node_id]
        return [_named(node_id, port) for port in loops.given_types(node)] if node["kind"] == FOR_EACH else [node_id]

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
        expected, self.branches = self.branches, self.branches.undecided()
        self._look_up()
        self.needed = {*self.retained, *(name for node_id in self.retained for name in self.names(node_id))}
        self._look_for_tables()
        self.branches = expected

    def _look_up(self) -> None:
        """What is known of the nodes from other runs, and what their decisions will choose, as far as it goes."""
        for node_id in self.plan if self.cache is not None else ():
            node = self.nodes[node_id]
            if node["kind"] == LOOP_INPUT:
                self.before[node_id] = self.entering[node_id].key, self.entering[node_id].known
                continue
            if (node["kind"] in ("output", COLLECTION) or self.branches.left_out(node_id) is not None
                    or any(origin not in self.before for _, origin in self.origins(node))):
                continue
            if self.given_up():
                return
            if node["kind"] == FOR_EACH:
                self._foresee_loop(node)
                continue
            if node["kind"] in PASSING_KINDS and not node["config"].get(EXPECTED):
                self._foresee(node)
                continue
            if node["kind"] == SELECT and len(self.tables_into(node)) != 1:
                continue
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

    def _foresee(self, node: Dict[str, Any]) -> None:
        """The same, for a node that gives the table it gets."""
        node_id, tables = node["id"], self.tables_into(node)
        if node["kind"] == SELECT:
            if len(tables) == 1:
                self.before[node_id] = self.before[tables[0][1]]
            return
        if self.policies[node_id] in (MEMORY, OFF):
            key = self._identified(node, self.before, although_off=True)[1]
            if key is not None:
                self.cache._unsave(key)
        key = self._identified(node, self.before)[1]
        known = None if key is None else self.cache._known(key)
        if known is None:
            return
        if node["kind"] == SHOW:
            self.foreseen.add(node_id)
            return
        origin = tables[0][1]
        if node["kind"] == ASSERT:
            if self.lenient or checks.stops(known.value["checks"]) is None:
                self.before[node_id] = self.before[origin]
                self.before[node_id + _REPORT] = self._report(key, known.value["checks"], self.before[origin][1])[:2]
        elif known.value["port"] != OTHER or (node_id, OTHER) in self.connected:
            self.before[node_id] = self.before[origin]
            self.branches.decided(node_id, known.value["port"])

    def _foresee_loop(self, node: Dict[str, Any]) -> None:
        """The same, for a loop."""
        node_id = node["id"]
        if self.look is not None and self.look.node_id == node_id:
            return
        try:
            if self.policies[node_id] in (MEMORY, OFF):
                key = self._identified(node, self.before, although_off=True)[1]
                for port in loops.given_types(node) if key is not None else ():
                    self.cache._unsave(_key_by(key, port))
            told = self._loop_told(node, self.before)
        except Exception:  # its node says so at its turn
            return
        if told is not None:
            record, found = told
            self.before.update({_named(node_id, port): given for port, given in found.items()})
            self.foreseen.add(node_id)
            if record["rounds"]["left_out"]:
                self.branches.gave_nothing(node_id, record["rounds"]["left_out"])

    def _look_for_tables(self) -> None:
        """Which tables have to be there, from the last ones back."""
        for node_id in reversed(self.plan):
            if self.branches.left_out(node_id) is not None or self.nodes[node_id]["kind"] == LOOP_INPUT:
                continue
            if node_id in self.foreseen and self._all_there(node_id):
                continue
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

    def _all_there(self, node_id: str) -> bool:
        """Whether the tables that are needed of a node known from other runs can be had without running it."""
        for name in self.names(node_id) if self.nodes[node_id]["kind"] == FOR_EACH else ():
            if name not in self.needed or name not in self.before or name in self.value_types:
                continue
            key = self.before[name][0]
            where = self.cache._where(key)
            if where is None:
                return False
            found = self.cache._get(key) if where == MEMORY else None
            if found is not None:
                self.tables[name] = found[0]
        return True

    def let_go(self, node_id: str, seen: bool) -> None:
        """A node is done: the tables that nothing else needs go, but what it was given stays when it has to be
        ``seen``: it failed, or some of its rules did."""
        self.working.discard(node_id)
        for origin in self.reads[node_id]:
            self.users[origin] -= 1
            if seen:
                self.retained.add(origin)
            if not self.users[origin] and origin not in self.retained:
                for name in self.names(origin):
                    self.tables.pop(name, None)

    def fits(self, node_id: str) -> bool:
        """Whether there is memory for one more node besides those that are running."""
        free = memory.available_memory()
        if free is None:
            return True
        if self.nodes[node_id]["kind"] == "source":
            size = sum(item["bytes"] or 0 for item in self.described[node_id]["files"]) if not self.sample_rows else 0
        else:
            size = sum(self.made[name][1].bytes for origin in self.reads[node_id] for name in self.names(origin)
                       if name in self.made)
        return free >= RESERVE_BYTES + 2 * size  # what it reads, and as much for what it makes

    @property
    def lenient(self) -> bool:
        """Whether the rules that are not met stop nothing: in a preview, and when there is no data."""
        return self.sample_rows is not None or self.trial

    # -- one node ----------------------------------------------------------------------------------
    def node(self, node: Dict[str, Any]) -> NodeRun:
        node_id, rule = node["id"], node.get("on_error") or {}
        self.working.add(node_id)
        started = time.perf_counter()
        failures: List[Dict[str, Any]] = []
        fallback, error = None, None

        def ended(status: str, **found: Any) -> NodeRun:
            return NodeRun(node_id, status, conversions=self.conversions.get(node_id, []), failures=failures,
                           **self.notes.get(node_id, {}), **found)

        while True:
            tried = time.perf_counter()
            try:
                self.values[node_id] = {target: self.made[origin][1].value for target, origin in self.bound(node)}
                self.notes[node_id] = {"branches": self._arrived(node)} if joins_branches(node) else {}
                made = (self._output(node) if node["kind"] == "output" else
                        self._decided(node) if node["kind"] in DECISION_KINDS else
                        self._checked(node) if node["kind"] == ASSERT else
                        self._selected(node) if node["kind"] == SELECT else
                        self._shown(node) if node["kind"] == SHOW else
                        self._collected(node) if node["kind"] == COLLECTION else
                        self._entered(node) if node["kind"] == LOOP_INPUT else
                        self._looped(node) if node["kind"] == FOR_EACH else
                        self._valued(node_id, self._computed(node)))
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
            return ended(FAILED, seconds=time.perf_counter() - started, message=message, error=error,
                         code=CHECKS_FAILED if isinstance(error, checks.ChecksFailed) else "execution_failed")
        known = made.known
        self.approximate[node_id] = (self.approximate[fallback["node"]] if fallback
                                     else known.sample and self._approximate(node))
        if made.table is not None:
            self.tables[node_id] = made.table
        if node["kind"] in (SHOW, COLLECTION):  # there is no table to speak of
            return ended(SUCCESS, sample=known.sample, approximate=self.approximate[node_id], cached=made.cached,
                         seconds=time.perf_counter() - started, value=known.value)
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
        found = inputs if kind == "input" else self._inputs(node, [FALLBACK])
        if not found or found[0][1] not in self.made:
            raise ValueError(f"'{_node_of(found[0][1])}' has no result" if found else "a decision chose another branch")
        port, origin = found[0]
        table, engine = self.table(origin), self._engine(node_id)
        key, known = self.made[origin]
        if engine == eng.AUTO:
            first = inputs[0][1] if inputs else origin
            engine = self.made[first][1].engine if first in self.made else known.engine
        if kind == "connection" and engine != known.engine:
            self.conversions.setdefault(node_id, []).append(
                {"port": port, "node": _node_of(origin), "from": known.engine, "to": engine, "rows": known.rows})
        if engine != known.engine:
            table = eng.convert(table, engine)
            key = None if key is None else digest({"table": key, "engine": engine})
            known = Known.of(table, known.sample, size=known.bytes, seconds=known.seconds, cost=known.cost)
        self.made[node_id] = key, known
        self.replaced[node_id] = origin
        if node["kind"] == ASSERT and node_id + _REPORT not in self.made:  # it could not even look at its rules
            self._keep_report(node_id, None, [], known)
        return _Made(known, table), {"kind": kind, "node": _node_of(origin)}

    def origins(self, node: Dict[str, Any]) -> List[Tuple[str, str]]:
        """``(port, result)`` of all a node depends on, without its alternative: tables, and then values. A result is
        named by its node, but for the report of an ``assert``."""
        return self.tables_into(node) + [(f"binding:{target}", origin) for target, origin in self.bound(node)]

    def tables_into(self, node: Dict[str, Any]) -> List[Tuple[str, str]]:
        """``(port, result)`` of the tables a node works on, without its alternative nor those of the branches left
        out."""
        return self._inputs(node, [port.name for port in ports_of(node)[0] if port.name != FALLBACK])

    def bound(self, node: Dict[str, Any]) -> List[Tuple[str, str]]:
        """``(where it goes, result)`` of the values a node is given by others."""
        return [(target, _result_of(source, self.nodes[source["node"]]))
                for target, source in (node.get("bindings") or {}).items() if "node" in source]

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
        """``(port, result)`` of every connection into the node that brings something, in the order they are used."""
        edges = self.edges[node["id"]]
        return [(port, _result_of(edge["from"], self.nodes[edge["from"]["node"]]))
                for port in ports for edge in edges.get(port, []) if self.branches.arrives(edge)]

    def _places(self, node: Dict[str, Any]) -> List[int]:
        """Which of its connections bring something to a node that goes on without the branches left out."""
        return [place for place, edge in enumerate(self.edges[node["id"]].get("inputs", []))
                if self.branches.arrives(edge)]

    def _arrived(self, node: Dict[str, Any]) -> Dict[str, List[str]]:
        names = [edge["from"]["node"] for edge in self.edges[node["id"]].get("inputs", [])]
        places = self._places(node)
        return {"used": [names[place] for place in places],
                "missing": [name for place, name in enumerate(names) if place not in places]}

    def _engine(self, node_id: str) -> str:
        """The engine set for a node. One that gives the table it gets has none."""
        return self.engines[node_id].engine if node_id in self.engines else eng.AUTO

    def _note(self, node_id: str, given: Sequence[Tuple[str, Optional[str], str, int]], engine: str) -> None:
        """Keep which of ``(port, result, engine, rows)`` are in the other engine than ``engine``."""
        self.conversions[node_id] = [
            {"port": port, "node": None if origin is None else _node_of(origin), "from": own, "to": engine,
             "rows": rows} for port, origin, own, rows in given if own != engine]

    def _approximate(self, node: Dict[str, Any]) -> bool:
        """For a node made from a sample."""
        if node["kind"] == LOOP_INPUT:
            return self.entering[node["id"]].approximate
        if any(self.approximate[origin] for _, origin in (
                self.tables_into(node) if node["kind"] in PASSING_KINDS else self.origins(node))):
            return True
        return _looks_at_other_rows(self._with_values(node), self.sources.get(node["id"]))

    def _output(self, node: Dict[str, Any]) -> _Made:
        origin = self._inputs(node, ["input"])[0][1]
        return _Made(self.made[origin][1], self.table(origin))

    # -- nodes that choose a branch or check a table: they give the one they get ----------------------
    def _passed(self, node_id: str, origin: str, cached: bool = False) -> _Made:
        """The table of ``origin``, which is what identifies the result too: what is made from it does not depend on
        the node that let it go by."""
        self.tables.pop(node_id, None)
        self.made[node_id], self.replaced[node_id] = self.made[origin], origin
        return _Made(self.made[origin][1], self.table(origin) if node_id in self.needed else None, cached)

    def _told(self, node: Dict[str, Any], look: Callable[[], Dict[str, Any]]) -> Tuple[Dict[str, Any], Optional[str],
                                                                                      bool]:
        """What a node says of the table it gets, what identifies that and whether another run had said it."""
        key = self._identified(node, self.made)[1]
        known = None if key is None else self.cache._known(key)
        if known is not None:
            return known.value, key, True
        started, found = time.perf_counter(), look()
        if key is not None:
            seconds, tables = time.perf_counter() - started, self.tables_into(node)
            self.cache._tell(key, Known(0, [], self.made[tables[0][1]][1].engine if tables else eng.PANDAS,
                                        self._from_sample(node), seconds=seconds, cost=seconds, value=found),
                             self.policies[node["id"]])
        return found, key, False

    def _measured(self, node: Dict[str, Any], name: str) -> Tuple[str, Any]:
        """The type and the value of a measure of the table a node gets."""
        source, origin = node["bindings"][name], self.tables_into(node)[0][1]
        if self.trial:
            return source["type"], SAMPLES[source["type"]]
        return source["type"], measure(self.table(origin), source, self.made[origin][1].sample)

    def _guessed(self, node: Dict[str, Any]) -> bool:
        """Whether what a node says of a table comes from only the first rows."""
        measures = any("measure" in source for source in (node.get("bindings") or {}).values())
        return (any(self.made[origin][1].sample for _, origin in self.bound(node))
                or measures and self.made[self.tables_into(node)[0][1]][1].sample)

    def _from_sample(self, node: Dict[str, Any]) -> bool:
        return any(self.made[origin][1].sample for _, origin in self.origins(node))

    def _values_of(self, node: Dict[str, Any]) -> Dict[str, Tuple[Optional[str], Any]]:
        """The type and the value of each name that a node uses, also the measures of its table."""
        values = constants(self._with_values(node))
        for name, source in (node.get("bindings") or {}).items():
            if "measure" in source:
                values[name] = self._measured(node, name)
                self.values[node["id"]][name] = values[name][1]
        return values

    def _shown(self, node: Dict[str, Any]) -> _Made:
        def look() -> Dict[str, Any]:
            values = {name: value for name, (_, value) in self._values_of(node).items()}
            text, rows = node["config"].get("text"), node["config"].get("rows")
            table = first_rows(self.table(self.tables_into(node)[0][1]), rows) if rows else None
            return {"shown": {"text": text_of(text, values) if text else None, "table": table}, "values": values}

        found, _, cached = self._told(node, look)
        self.values[node["id"]].update(found["values"])
        self.notes[node["id"]]["shown"] = copy.deepcopy(found["shown"])
        return _Made(Known(0, [], eng.PANDAS, self._from_sample(node)), None, cached)

    def _collected(self, node: Dict[str, Any]) -> _Made:
        """The value of a round that goes to a collection."""
        value = constants(self._with_values(node))[COLLECTED][1]
        problem = collected.value_problem(node["config"]["type"], value)
        if problem is not None:
            raise ValueError(problem[0].upper() + problem[1:])
        value = float(value) if node["config"]["type"] == "float" and value is not None else value
        return _Made(Known(0, [], eng.PANDAS, self._from_sample(node), value=value))

    def _entered(self, node: Dict[str, Any]) -> _Made:
        """The data that a round gets."""
        given = self.entering[node["id"]]
        self.made[node["id"]] = given.key, given.known
        return _Made(given.known, given.table)

    def _decided(self, node: Dict[str, Any]) -> _Made:
        node_id, origin = node["id"], self.tables_into(node)[0][1]

        def look() -> Dict[str, Any]:
            values = self._values_of(node)
            if self.trial:  # each output is tried with its branch chosen
                ports = [port.name for port in ports_of(node)[1] if (node_id, port.name) in self.connected]
                return {"port": ports[0], "also": [], "values": {}}
            return {**decide(node, values), "values": {name: value for name, (_, value) in values.items()}}

        found, _, cached = self._told(node, look)
        self.values[node_id].update(found["values"])
        if found["port"] == OTHER and (node_id, OTHER) not in self.connected:
            raise ValueError("Nothing is connected to 'other', and " + (
                f"no case has {found['values'][DATUM]!r}" if DATUM in found["values"]
                and node["config"]["mode"] == DATUM else "no condition is met"))
        self.notes[node_id]["decision"] = {"port": found["port"], "also": list(found["also"])}
        if self._guessed(node):
            self.notes[node_id]["warnings"] = [{"code": "decided_on_sample", "message": (
                f"It chose {_output_name(node, found['port'])} looking only at the first rows: with all of them it "
                "could choose another")}]
        return self._passed(node_id, origin, cached)

    def _checked(self, node: Dict[str, Any]) -> _Made:
        node_id, inputs = node["id"], self.tables_into(node)
        origin = inputs[0][1]
        given = self.made[origin][1]
        self._note(node_id, [(port, name, self.made[name][1].engine, self.made[name][1].rows)
                             for port, name in inputs[1:]], given.engine)

        def look() -> Dict[str, Any]:
            def ask(name: str) -> Tuple[str, Any]:
                found = self._measured(node, name)
                self.values[node_id][name] = found[1]
                return found

            ready = self._with_values(node)
            values = constants(ready)
            results = checks.run_checks(self.table(origin), ready, values, ask, {
                port[len("ref:"):]: eng.convert(self.table(name), given.engine) for port, name in inputs[1:]})
            return {"checks": results, "values": {**{name: value for name, (_, value) in values.items()},
                                                  **self.values[node_id]}}

        found, key, cached = self._told(node, look)
        self.values[node_id].update(found["values"])
        results, problem = copy.deepcopy(found["checks"]), checks.stops(found["checks"])
        self._keep_report(node_id, key, results, given)
        noted = [{"code": "check_warning", "message": checks.said(item)} for item in results
                 if item["severity"] == checks.WARNING]
        if problem is not None and self.lenient:
            noted.insert(0, {"code": CHECKS_FAILED, "message": f"{problem}. A full run would stop here"})
        self.notes[node_id].update(checks=results, warnings=noted)
        if problem is not None and not self.lenient:
            raise checks.ChecksFailed(problem)
        return self._passed(node_id, origin, cached)

    @staticmethod
    def _report(key: Optional[str], results: Sequence[Mapping[str, Any]],
                given: Known) -> Tuple[Optional[str], Known, Any]:
        """What identifies the report of the rules, what is known of it and its table."""
        table = checks.report_table(results, given.engine)
        size = sum(memory.frame_buffers(table).values())
        return None if key is None else digest({"report": key}), Known.of(table, given.sample, size=size), table

    def _keep_report(self, node_id: str, key: Optional[str], results: Sequence[Mapping[str, Any]],
                     given: Known) -> None:
        name = node_id + _REPORT
        key, known, self.tables[name] = self._report(key, results, given)
        self.made[name], self.approximate[name] = (key, known), given.sample

    def _selected(self, node: Dict[str, Any]) -> _Made:
        found = self.tables_into(node)
        if len(found) > 1:
            raise ValueError("It got the tables of several branches at once ("
                             + ", ".join(f"'{_node_of(origin)}'" for _, origin in found)
                             + "), and it gives the only one that ran: to join them use a concat with "
                             "'allow_skipped'")
        if not found:
            raise ValueError("None of its branches ran. If that can happen, say that it is 'optional'")
        return self._computed(node) if node["config"].get(EXPECTED) else self._passed(node["id"], found[0][1])

    # -- loops ---------------------------------------------------------------------------------------
    def _table_names(self, node: Dict[str, Any]) -> List[str]:
        """What each table that a loop goes over is called; nothing when it goes over something else."""
        if not loops.is_loop_over_tables(node):
            return []
        return loops.table_names(node, self.branches.nodes, self.edges[node["id"]].get("inputs", []))

    def _loop_told(self, node: Dict[str, Any], made: Mapping[str, Tuple[Optional[str], Known]]) -> Optional[
            Tuple[Dict[str, Any], Dict[str, Tuple[Optional[str], Known]]]]:
        """What another run said of a loop with the same inputs, and what is known of each thing that it gave."""
        key = self._identified(node, made)[1]
        told = None if key is None else self.cache._known(key)
        if told is None:
            return None
        record, found = told.value, {}
        if self.sample_rows is None and rounds.too_many(node["config"], record["rounds"]["total"]):
            return None  # its limit is lower now
        for port in loops.given_types(node):
            if port not in record["rounds"]["left_out"]:
                known = self.cache._known(_key_by(key, port))
                if known is None:
                    return None
                found[port] = _key_by(key, port), known
        return record, found

    def _loop_had(self, node: Dict[str, Any]) -> Optional[_Loop]:
        """What a loop gave in another run, when all that is needed of it can be had."""
        told = self._loop_told(node, self.made)
        if told is None:
            return None
        found = _Loop(*told, tables={})
        for port, (key, _) in found.made.items():
            name = _named(node["id"], port)
            held = self.tables.pop(name, None)
            if name not in self.needed or name in self.value_types:
                continue
            if held is not None and self.before.get(name, (None,))[0] == key:
                found.tables[port], where = held, MEMORY
            else:
                where = self.cache._where(key)
                had = None if where is None else self.cache._get(key)
                if had is None:
                    return None
                found.tables[port] = had[0]
            found.cached_in = DISK if DISK in (where, found.cached_in) else where
        return found

    def _looped(self, node: Dict[str, Any]) -> _Made:
        """A loop: from the cache when nothing changed, or its rounds and what they give together."""
        node_id = node["id"]
        engine, key = self._identified(node, self.made)
        self._note(node_id, [(port, origin, self.made[origin][1].engine, self.made[origin][1].rows)
                             for port, origin in self.tables_into(node)], engine)
        looked = self.look is not None and self.look.node_id == node_id
        found = None if looked else self._loop_had(node)
        cached = found is not None
        if found is None:
            found = self._gathered(node, engine, key)
        record, types = found.record, loops.given_types(node)
        names = {OUT + inner["id"]: inner["config"]["name"] for inner in loops.outputs_inside(node)}
        for port, (own, known) in found.made.items():
            name = _named(node_id, port)
            self.made[name], self.approximate[name] = (own, known), known.sample
            if port in found.tables:
                self.tables[name] = found.tables[port]
        self.notes[node_id].update(
            rounds=copy.deepcopy(record["rounds"]), warnings=copy.deepcopy(record["warnings"]),
            outputs={port: {"name": names.get(port, port), "type": types[port],
                            "rows": known.rows if types[port] == "dataset" else None,
                            "columns": [dict(column) for column in known.columns] if types[port] == "dataset" else None,
                            "value": copy.deepcopy(known.value)} for port, (_, known) in found.made.items()})
        seen = next(port for port in (*types, SUMMARY) if port in found.made and types[port] == "dataset")
        return _Made(found.made[seen][1], None, cached, found.cached_in)

    def _enters(self, node: Dict[str, Any], engine: str) -> Tuple[List[_Entering], Dict[str, _Entering]]:
        """``(the tables that a loop goes over, those that every round gets)``, in the engine it works in."""
        each, every = [], {}
        for port, origin in self.tables_into(node):
            key, known = self.made[origin]
            table = eng.convert(self.table(origin), engine)
            if known.engine != engine:
                key = None if key is None else digest({"table": key, "engine": engine})
                known = Known.of(table, known.sample, size=known.bytes, cost=known.cost)
            item = _Entering(key, known, table, self.approximate[origin])
            if port.startswith(TABLE):
                every[port] = item
            else:
                each.append(item)
        return each, every

    def _gathered(self, node: Dict[str, Any], engine: str, key: Optional[str], aside: bool = False) -> _Loop:
        """Run the rounds of a loop, and keep what they give together. ``aside``: one by one and by itself, because
        another node is waiting for it."""
        node_id, config = node["id"], node["config"]
        over, stops = config["over"], config.get("on_round_error", loops.STOP) == loops.STOP
        started = time.perf_counter()
        each, every = self._enters(node, engine)
        there = rounds.find_rounds(over, [item.table for item in each], self._table_names(node))
        total = len(there.values)
        looked = self.look is not None and self.look.node_id == node_id
        numbers = list(range(total))
        notes: List[Dict[str, Any]] = []
        if self.sample_rows is not None or looked:
            numbers, notes = self._chosen(node_id, there)
        elif rounds.too_many(config, total):
            raise ValueError(rounds.too_many(config, total))

        def entering(number: int) -> Dict[str, _Entering]:
            item = each[number if len(each) > 1 else 0]
            if over["kind"] == loops.GROUPS:
                table = there.table(number)
                own = None if item.key is None else digest(
                    {"group": [item.key, over["column"]], "value": there.values[number]})
                item = _Entering(own, Known.of(table, item.known.sample, size=sum(
                    memory.frame_buffers(table).values()), cost=item.known.cost), table, item.approximate)
            return {ROUND: item, **every}

        if looked:
            self._look_at(node, there, numbers[0], entering(numbers[0]))
        outcomes: Dict[int, _Outcome] = {}
        failed: List[int] = []
        halted = threading.Event()

        def gone(number: int) -> bool:
            """Whether a round before it failed, and the loop stops there."""
            return halted.is_set() or self.stopped() or stops and bool(failed) and number > min(failed)

        def work(name: str) -> _Outcome:
            number = int(name)
            return self._round(node, number, there.values[number], entering(number), lambda: gone(number), aside)

        def finish(name: str, outcome: _Outcome) -> None:
            number = int(name)
            outcomes[number] = outcome
            if outcome.record["status"] == FAILED:
                failed.append(number)
            if self.on_round is not None and not aside:
                with self._telling:
                    self.on_round(node_id, len(outcomes), len(numbers))

        own_code = runs_own_code(node)
        size = sum(item.known.bytes for item in each) // max(total if over["kind"] == loops.GROUPS else len(each), 1)
        free = memory.available_memory
        run_plan([str(number) for number in numbers] if not looked else [],
                 {str(number): frozenset() for number in numbers}, parallel=1 if aside or own_code else self.parallel,
                 settle=lambda name: gone(int(name)), work=work, done=finish, halt=halted.set,
                 room=lambda name: (free() or RESERVE_BYTES + 2 * size) >= RESERVE_BYTES + 2 * size)
        if self.stopped():
            raise RunCancelled
        ran = [outcomes[number] for number in sorted(outcomes)]
        record: Dict[str, Any] = {"total": total, "values": there.values[:MAX_LISTED], "left_out": [], "ran": [
            outcome.record for outcome in ran]}
        self.notes[node_id]["rounds"] = record
        good = [outcome for outcome in ran if outcome.record["status"] == SUCCESS]
        if failed and (stops or not good):
            first = outcomes[min(failed)]
            raise ValueError(f"{'Its round' if stops else 'All its rounds failed. The round'} "
                             f"{first.record['number']} of {total} ('{said(first.record['value'])}') failed"
                             + (f" in '{first.record['node']}'" if first.record["node"] else "")
                             + f": {first.record['message']}") from first.error
        given = self._together(node, engine, ran, good, each, every, record)
        outputs = loops.outputs_inside(node)
        if numbers and outputs and len(record["left_out"]) == len(outputs) and not any(
                outcome.record["shown"] for outcome in good):
            raise ValueError("It gives nothing: every output was left out in all the rounds")
        sample = any(item.known.sample for item in (*each, *every.values())) or len(numbers) < total
        seconds = time.perf_counter() - started
        return self._keep_loop(node, None if failed else key, engine, sample, seconds, given,
                               {"rounds": record, "warnings": notes + _in_rounds(good, total)})

    def _chosen(self, node_id: str, there: rounds.Rounds) -> Tuple[List[int], List[Dict[str, Any]]]:
        """The only round that a preview runs, and what to say about it."""
        looked = self.look is not None and self.look.node_id == node_id
        if not there.values:
            if looked:
                raise WorkflowError("no_rounds", f"The loop '{node_id}' has no rounds: the table it gets is empty",
                                    node_id)
            return [], []
        if node_id not in self.chosen_rounds:
            return [0], []
        value = self.chosen_rounds[node_id]
        at = there.at(value)
        if at is not None:
            return [at], []
        message = f"There is no round '{said(value)}'" + (
            "" if self.sample_rows is None else " in the first rows, which are what a preview reads")
        if looked:
            raise WorkflowError("unknown_round", f"The loop '{node_id}': {message[0].lower()}{message[1:]}", node_id)
        return [0], [{"code": "round_not_found", "message": f"{message}: this is '{said(there.values[0])}'"}]

    def _child(self, node: Dict[str, Any], body: _Body, value: Any, given: Mapping[str, _Entering],
               cancel: Callable[[], bool], aside: bool = False) -> "_Run":
        """The run of a round: the body with the value of the round in its nodes, and its data in the inputs."""
        flow = loops.body_of(self.flow, node, (value,))
        flow, values, wrong = put_values(flow, parameter_values(flow))
        problem = next((item for item in wrong if item.node_id in body.plan), None)
        if problem is not None:
            raise problem
        nodes = {inner["id"]: inner for inner in flow.nodes}
        child = _Run(flow, body.plan, {}, body.pinned, resolve_engines(flow, engine=self._engine(node["id"])),
                     self.sample_rows, self.cache, cancel, None, _value_types(flow, body.plan),
                     Branches(nodes, whole_order(flow), edges_into(flow), body.plan, body.giving))
        child.entering = {inner_id: given[nodes[inner_id]["config"].get("input", ROUND)] for inner_id in body.plan
                          if nodes[inner_id]["kind"] == LOOP_INPUT}
        child.given_values = values
        if not aside:  # what a round is computing, another one or the rest of the run can wait for
            child.making, child._starting, child.slots = self.making, self._starting, self.slots
        return child

    def _round(self, node: Dict[str, Any], number: int, value: Any, given: Mapping[str, _Entering],
               cancel: Callable[[], bool], aside: bool) -> _Outcome:
        """One round of a loop. If something in it fails, the whole round does."""
        body = self.bodies[node["id"]]
        record: Dict[str, Any] = {"number": number + 1, "value": value, "status": SUCCESS, "message": None,
                                  "node": None, "checks": None, "rows": {}, "shown": [], "left_out": []}
        try:
            child = self._child(node, body, value, given, cancel, aside)
            child.survey(body.giving, KEEP_RESULTS)
            results, status = _carry_out(child, policy=ERROR_POLICIES[0], parallel=1, controls=body.controls,
                                         waits=body.waits)
        except RunCancelled:
            return _Outcome({**record, "status": NOT_RUN})
        except WorkflowError as exc:  # its value does not fit where it goes
            return _Outcome({**record, "status": FAILED, "message": exc.message, "node": exc.node_id}, error=exc)
        wrong = next((result for result in results.values() if result.status == FAILED), None)
        if wrong is not None:
            unmet = [item for item in wrong.checks or [] if not item["passed"] and item["severity"] == checks.CRITICAL]
            return _Outcome({**record, "status": FAILED, "message": wrong.message, "node": wrong.node_id,
                             "checks": unmet or None}, error=wrong.error)
        if status != SUCCESS:
            return _Outcome({**record, "status": NOT_RUN})
        outcome = _Outcome(record)
        for inner in loops.outputs_inside(node):
            result, port = results[inner["id"]], OUT + inner["id"]
            if result.status == SKIPPED:
                record["left_out"].append(port)
            elif inner["kind"] == COLLECTION:
                outcome.given[port] = result.value
            else:
                outcome.given[port] = child.table(inner["id"])
                record["rows"][port] = result.rows
        record["shown"] = [{"node": inner_id, **result.shown} for inner_id, result in results.items()
                           if result.shown is not None]
        outcome.warnings = [(inner_id, item["code"], item["message"]) for inner_id, result in results.items()
                            for item in result.warnings]
        return outcome

    def _look_at(self, node: Dict[str, Any], there: rounds.Rounds, number: int, given: Mapping[str, _Entering]) -> None:
        """Run a round to see all that is inside, instead of the loop."""
        look, body = self.look, self.bodies[node["id"]]
        child = self._child(node, body, there.values[number], given, self.stopped)
        child.progress = look.progress
        if self.sample_rows is not None and len(look.targets) == 1:
            child.branches = Branches(child.nodes, whole_order(child.flow), edges_into(child.flow), body.plan,
                                      look.targets, look.targets[0])
        child.survey(look.targets, KEEP_ALL)
        results, status = _carry_out(child, policy=ERROR_POLICIES[1], parallel=1, controls=body.controls,
                                     waits=body.waits)
        look.found = child, results, status, {
            "node": node["id"], "number": number + 1, "value": there.values[number], "total": len(there.values),
            "values": there.values[:MAX_LISTED]}

    def _without_rounds(self, node: Dict[str, Any], every: Mapping[str, _Entering],
                        table: _Entering) -> Dict[str, Any]:
        """The table of each output when there is nothing to go over: what its nodes give without data, each output with
        its branch chosen. Their rules stop nothing, and their values are those of :data:`SAMPLES`."""
        found, pinned = {}, self.bodies[node["id"]].pinned
        given = {ROUND: replace(table, key=None), **{port: replace(item, key=None) for port, item in every.items()}}
        for inner in loops.outputs_inside(node):
            if inner["kind"] != "output":
                continue
            node_id = inner["id"]
            body = _body(self.flow, node, pinned, (node_id,))
            child = self._child(node, body, SAMPLES[loops.variable_type(node)], given, self.stopped, aside=True)
            child.trial = True
            child.branches = Branches(child.nodes, whole_order(child.flow), edges_into(child.flow), body.plan,
                                      body.giving, node_id)
            child.survey(body.giving, KEEP_RESULTS)
            results, _ = _carry_out(child, policy=ERROR_POLICIES[0], parallel=1, controls=body.controls,
                                    waits=body.waits)
            if self.stopped():
                raise RunCancelled
            wrong = next((result for result in results.values() if result.status == FAILED), None)
            if wrong is not None:
                raise ValueError("The table is empty, so there are no rounds, and the columns of what it gives cannot "
                                 f"be told, because '{wrong.node_id}' fails without data: {wrong.message}"
                                 ) from wrong.error
            found[OUT + node_id] = child.table(node_id)
        return found

    def _together(self, node: Dict[str, Any], engine: str, ran: Sequence[_Outcome], good: Sequence[_Outcome],
                  each: Sequence[_Entering], every: Mapping[str, _Entering], record: Dict[str, Any]) -> Dict[str, Any]:
        """Each thing that a loop gives, by its output: tables, and collections as JSON has them. The outputs that no
        round gave anything for are noted in ``record``."""
        over, kind = node["config"]["over"], loops.variable_type(node)
        found: Dict[str, Any] = {}
        empty = self._without_rounds(node, every, each[0]) if not record["total"] else {}
        for inner in loops.outputs_inside(node):
            port, config = OUT + inner["id"], inner["config"]
            given = [(outcome.record["value"], outcome.given[port]) for outcome in good if port in outcome.given]
            if not given and (record["total"] or inner["kind"] == "output" and port not in empty):
                record["left_out"].append(port)
            elif inner["kind"] == COLLECTION:
                found[port] = collected.gathered(config, kind, given)
            else:
                try:
                    found[port] = (rounds.together(config, over, kind, given) if given else
                                   rounds.without_rounds(config, over, kind, empty[port]))
                except Exception as exc:  # engines and operations raise many types
                    raise ValueError(f"The output '{config['name']}' cannot join what the rounds gave: {exc}") from exc
        names = {OUT + inner["id"]: inner["config"]["name"] for inner in loops.outputs_inside(node)
                 if inner["kind"] == "output"}
        found[SUMMARY] = rounds.summary_table([outcome.record for outcome in ran], names, kind, engine)
        return found

    def _keep_loop(self, node: Dict[str, Any], key: Optional[str], engine: str, sample: bool, seconds: float,
                   given: Mapping[str, Any], record: Dict[str, Any]) -> _Loop:
        """What a loop gives, kept for other runs when ``key`` says what it is: all of it, and never a part."""
        policy, found = self.policies[node["id"]], _Loop(record, {}, {})
        cost = seconds + sum(self._cost(origin) for origin in {origin for _, origin in self.tables_into(node)})
        types = loops.given_types(node)
        for port, item in given.items():
            own = None if key is None else _key_by(key, port)
            if types[port] != "dataset":
                known = Known(len(item["items"]), [], engine, sample, seconds=seconds, cost=cost, value=item)
                if own is not None:
                    self.cache._tell(own, known, policy)
            else:
                found.tables[port] = item
                known = (Known.of(item, sample, size=sum(memory.frame_buffers(item).values()), seconds=seconds,
                                  cost=cost) if own is None else
                         self.cache._put(own, item, sample, seconds=seconds, cost=cost, policy=policy))
            found.made[port] = own, known
        if key is not None:
            self.cache._tell(key, Known(0, [], engine, sample, seconds=seconds, cost=cost,
                                        value=copy.deepcopy(record)), policy)
        return found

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
        if node_id in self.entering:
            return self.entering[node_id].table
        if self.nodes[_node_of(node_id)]["kind"] == FOR_EACH:
            node = self.nodes[_node_of(node_id)]
            self.tables.update({_named(node["id"], port): table for port, table in
                                self._gathered(node, *self._identified(node, self.made), aside=True).tables.items()})
            return self.tables[node_id]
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
        engine = self._engine(node_id)
        kept = self.cache is not None and (although_off or self.policies[node_id] != OFF)
        if node["kind"] == "source":
            key = self._source_key(node_id, engine) if self.cache is not None else None
            return engine, key if kept else None
        tables = self.tables_into(node)
        engine = working_engine(engine, [made[origin][1].engine for _, origin in tables]) if tables else eng.PANDAS
        made_from = [[port, made[origin][0]] for port, origin in self.origins(node)]
        if not kept or any(item[1] is None for item in made_from):
            return engine, None
        identity = _identity(node, self.pinned.get(node_id, {}))
        if identity is not None and node["kind"] == "combine" and joins_branches(node):
            identity["places"] = self._places(node)
        if identity is not None and node["kind"] == FOR_EACH:
            identity.update(names=self._table_names(node), engine_set=self._engine(node_id), preview=(
                None if self.sample_rows is None else [self.chosen_rounds[node_id]] if node_id in self.chosen_rounds
                else []))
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
        elif node["kind"] == VALUE and self.trial:
            sample, value = False, SAMPLES[node["config"]["type"]]
            table = value_table(value, node["config"]["type"], engine)
        elif node["kind"] == VALUE:
            table, sample, value = _run_value(node, inputs, engine)
        elif node["kind"] == SELECT:
            table, sample = inputs[0][1], inputs[0][2]
        elif joins_branches(node) and len(inputs) < len(self.edges[node_id]["inputs"]):
            table, sample = _join_present(node, inputs, self._places(node))
        else:
            table, sample = _run_operation(node, inputs)
        if joins_branches(node) and node["config"].get(EXPECTED):
            table = with_expected(table, node["config"][EXPECTED])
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
