"""What identifies a result, and the results kept between runs.

A node is identified by what makes it: its own configuration and the identity of every input, down to the contents of
the files read. So a change gives new identities to the nodes that depend on it, and only to them.

A result that no longer fits leaves the memory, but it is as good as before: what is known of it stays (:class:`Known`),
so nothing is computed just to find out what it was. Only what a run needs is read from the disk or computed again.
"""

import hashlib
import json
import threading
from collections import OrderedDict
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Dict, Hashable, List, Mapping, Optional, Sequence, Tuple

from databroom.core import engine as eng
from databroom.core import memory
from databroom.core.memory import frame_buffers
from databroom.workflow.bindings import links
from databroom.workflow.limits import AUTO, DISK, MB, MEMORY, RunLimits
from databroom.workflow.model import FOR_EACH, WorkflowDefinition
from databroom.workflow.parameters import own_values

if TYPE_CHECKING:
    from databroom.workflow.disk import DiskCache

DEFAULT_CACHE_BYTES = 512 * MB
RESERVE_BYTES = 1024 * MB        # what the cache leaves free for the rest of the computer
SMALL_BYTES = 64 * MB            # taking less than this away would not help it
MAX_KNOWN = 10_000               # results known without having them
DISK_SECONDS = 2.0               # what would take less to have again is not worth writing,
DISK_GAIN = 3.0                  # nor what would not take this many times longer than being written
WRITE_BYTES_PER_SECOND = 200e6   # an estimate on the low side, of tables in memory (docs/benchmarks.md)


def digest(value: Any) -> str:
    """SHA-256 of ``value`` as canonical JSON. A value JSON cannot say counts by its text."""
    text = json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False, default=str)
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def _alternative(node: Dict[str, Any]) -> Dict[str, Any]:
    """What a node gives when it fails is part of what it computes; how many times it is tried is not."""
    fallback = (node.get("on_error") or {}).get("fallback")
    return {"fallback": fallback} if fallback else {}


def _followed(node: Dict[str, Any]) -> Dict[str, Any]:
    """A node that follows the latest version of a component is told by it: its configuration has no content. What a
    pinned one was made from says nothing of what it computes."""
    component = node.get("component") or {}
    return {"component": component["id"]} if component.get("mode") == "live" else {}


def _nodes(nodes: Sequence[Dict[str, Any]]) -> List[List[Any]]:
    """What the nodes of a graph do, in the order of their ids."""
    return sorted(([node["id"], node["kind"], config_of(node), node.get("bindings") or {},
                    *_alternative(node).values(),
                    *([{"snapshot": node["snapshot"]["sha256"]}] if "snapshot" in node else []),
                    *([_followed(node)] if _followed(node) else [])]
                   for node in nodes), key=lambda item: item[0])


def config_of(node: Mapping[str, Any]) -> Dict[str, Any]:
    """What the configuration of a node says that it does: of a loop, what is inside too, without how many times each
    node is tried, where its result is kept or the order in which they are written."""
    config = node["config"]
    if node["kind"] != FOR_EACH or not isinstance(config.get("body"), dict):
        return config
    body = config["body"]
    edges = sorted(body["edges"], key=lambda edge: (edge["to"]["node"], edge["to"]["port"], edge.get("order", 0),
                                                    edge["id"]))
    return {**config, "body": {"nodes": _nodes(body["nodes"]), "edges": [
        [edge["from"]["node"], edge["from"]["port"], edge["to"]["node"], edge["to"]["port"]] for edge in edges]}}


def semantic_digest(workflow: WorkflowDefinition) -> str:
    """Identity of what a workflow computes: its nodes, connections, parameters and engine, and the content of its
    snapshots. Names, positions, notes, groups and export preferences are not part of it."""
    nodes = _nodes(workflow.nodes)
    edges = sorted([edge["from"]["node"], edge["from"]["port"], edge["to"]["node"], edge["to"]["port"],
                    edge.get("order", 0)] for edge in workflow.edges)
    parameters = [{key: value for key, value in parameter.items() if key not in ("description", "locked")}
                  for parameter in workflow.parameters]
    engine = workflow.document.get("execution", {}).get("engine") or "inherit"
    return digest({"nodes": nodes, "edges": edges, "parameters": parameters, "engine": engine})


def node_digests(workflow: WorkflowDefinition) -> Dict[str, str]:
    """Identity of what each node computes, by node id: its configuration, its engine and the identity of all it
    depends on. After a change, the nodes with another one (or a new one) are those whose results are old: the changed
    ones and what depends on them. A node with a snapshot is what the snapshot holds, so a change before it reaches
    nothing after it. A parameter counts by its value, in the nodes that use it. The contents of the files are not
    looked at."""
    workflow = own_values(workflow)[0]
    nodes = {node["id"]: node for node in workflow.nodes}
    into: Dict[str, List[Dict[str, Any]]] = {node_id: [] for node_id in nodes}
    for edge in workflow.edges + links(workflow.nodes):
        if edge["to"]["node"] in into and "snapshot" not in nodes[edge["to"]["node"]]:
            into[edge["to"]["node"]].append(edge)
    shared = workflow.document.get("execution", {}).get("engine") or "inherit"
    found: Dict[str, str] = {}
    waiting = list(nodes)
    while waiting:
        ready = [node_id for node_id in waiting
                 if all(edge["from"]["node"] in found or edge["from"]["node"] not in nodes for edge in into[node_id])]
        # the nodes of a cycle, and after one, cannot run: each counts by itself
        for node_id in ready or waiting:
            node = nodes[node_id]
            own = node["config"].get("engine") or "inherit"
            engine = shared if own == "inherit" else own
            if "snapshot" in node:
                found[node_id] = digest({"id": node_id, "snapshot": node["snapshot"]["sha256"], "engine": engine})
                continue
            inputs = sorted([edge["to"]["port"], edge.get("order", 0), edge["id"] if edge.get("order") is None else "",
                             edge["from"]["port"], found.get(edge["from"]["node"], edge["from"]["node"])]
                            for edge in into[node_id])
            found[node_id] = digest({"id": node_id, "kind": node["kind"], "config": config_of(node),
                                     "bindings": node.get("bindings") or {}, "inputs": inputs,
                                     "engine": engine, **_alternative(node), **_followed(node)})
        waiting = [node_id for node_id in waiting if node_id not in found]
    return found


@dataclass(frozen=True)
class Known:
    """What is known of a result without having its rows. ``seconds``: what it took to compute; ``cost``: with what it
    would take to have its inputs again, when they are not on disk. ``value``: the one a ``value`` node gives."""

    rows: int
    columns: List[Dict[str, str]]
    engine: str
    sample: bool
    bytes: int = 0
    seconds: float = 0.0
    cost: float = 0.0
    value: Any = None

    @classmethod
    def of(cls, data: Any, sample: bool, *, size: int = 0, seconds: float = 0.0, cost: float = 0.0,
           value: Any = None) -> "Known":
        return cls(eng.shape(data)[0], columns_of(data), eng.detect_backend(data), sample, size, seconds, cost, value)


def columns_of(data: Any) -> List[Dict[str, str]]:
    return [{"name": str(name), "dtype": str(dtype)} for name, dtype in zip(eng.columns(data), eng.column_dtypes(data))]


@dataclass
class _Entry:
    data: Any
    known: Known
    blocks: Dict[Hashable, int]
    priority: float = 0.0


class MemoryCache:
    """Results of nodes, up to ``max_bytes`` of tables in memory and, with a :class:`DiskCache`, on disk. Pass the same
    one to several runs: a node whose inputs and configuration did not change is not computed again. When there is no
    room, or the computer runs short of memory, the results that go first are those that take the least time to have
    again for the memory they use; what is not used any more goes too, in the end."""

    def __init__(self, max_bytes: int = DEFAULT_CACHE_BYTES, disk: "Optional[DiskCache]" = None):
        self.max_bytes = max_bytes
        self.disk = disk
        self._entries: "OrderedDict[str, _Entry]" = OrderedDict()  # the least recently used first
        self._known_results: "OrderedDict[str, Known]" = OrderedDict()
        self._blocks: Dict[Hashable, List[int]] = {}  # address -> [bytes, how many tables use it]
        self._size = 0
        self._clock = 0.0
        self._limit: Optional[int] = None  # of the run under way, in place of max_bytes
        self._disk_off = False
        self._lock = threading.RLock()

    @property
    def size_bytes(self) -> int:
        """Memory of the tables it holds (columns that several tables share are counted once)."""
        return self._size

    def clear(self) -> None:
        """Forget what is in memory. What is on disk stays (``disk.clear()``)."""
        with self._lock:
            self._entries.clear()
            self._known_results.clear()
            self._blocks.clear()
            self._size = 0
            self._clock = 0.0

    def shrink(self) -> None:
        """Let go now of what is over ``max_bytes``, in memory and on disk: after lowering them."""
        self._make_room(self.max_bytes)
        if self.disk is not None:
            self.disk.shrink()

    def _work_within(self, limits: RunLimits) -> None:
        """The limits of a run, in place of the ones the cache was made with, until the next run."""
        with self._lock:
            self._limit = None if limits.memory_mb is None else int(limits.memory_mb * MB)
            self._disk_off = limits.disk_mb == 0
            if self.disk is not None:
                self.disk._limit = None if limits.disk_mb is None else int(limits.disk_mb * MB)
            self._make_room()

    def _on_disk(self) -> "Optional[DiskCache]":
        return None if self._disk_off else self.disk

    def _where(self, key: str) -> Optional[str]:
        """``memory``, ``disk`` or ``None``: where the rows are."""
        with self._lock:
            if key in self._entries:
                return MEMORY
        return DISK if self._saved(key) else None

    def _known(self, key: str) -> Optional[Known]:
        """What is known of the result, also when its rows are nowhere."""
        with self._lock:
            entry = self._entries.get(key)
            if entry is not None:
                return entry.known
            if key in self._known_results:
                self._known_results.move_to_end(key)
                return self._known_results[key]
        disk = self._on_disk()
        known = None if disk is None else disk._known(key)
        if known is not None:
            self._remember(key, known)
        return known

    def _get(self, key: str) -> Optional[Tuple[Any, bool]]:
        """``(table, is a sample)`` kept under ``key``, or ``None``. The table must not be changed."""
        with self._lock:
            entry = self._entries.get(key)
            if entry is not None:
                self._entries.move_to_end(key)
                self._value(key, entry)
                return entry.data, entry.known.sample
        disk, known = self._on_disk(), self._known(key)
        data = None if disk is None or known is None else disk._get(key)
        if data is None or known is None:
            return None
        self._hold(key, data, known)
        return data, known.sample

    def _saved(self, key: str) -> bool:
        """Whether the table is on disk."""
        disk = self._on_disk()
        return disk is not None and disk._has(key)

    def _unsave(self, key: str) -> None:
        """Take a result off the disk: it must not be there any more."""
        disk = self._on_disk()
        if disk is not None:
            disk._drop(key)

    def _put(self, key: str, data: Any, sample: bool, *, seconds: float = 0.0, cost: Optional[float] = None,
             policy: str = AUTO, value: Any = None) -> Known:
        """Keep a table, where ``policy`` lets it be; one that does not fit is only remembered."""
        blocks = frame_buffers(data)
        size = sum(blocks.values())
        known = Known.of(data, sample, size=size, seconds=seconds, cost=seconds if cost is None else cost,
                         value=value)
        disk = self._on_disk()
        if disk is not None and not sample:
            if policy == MEMORY:
                self._unsave(key)
            elif policy == DISK or _worth_writing(known):
                disk._put(key, data, known)
            else:
                disk._note(key, known)
        self._hold(key, data, known, blocks)
        return known

    def _tell(self, key: str, known: Known, policy: str = AUTO) -> None:
        """Keep something that is known and has no table: what a node chose, or what it said of the one it got."""
        self._remember(key, known)
        disk = self._on_disk()
        if disk is not None and policy != MEMORY and not known.sample:
            disk._note(key, known)

    def _hold(self, key: str, data: Any, known: Known, blocks: Optional[Dict[Hashable, int]] = None) -> None:
        blocks = frame_buffers(data) if blocks is None else blocks
        with self._lock:
            self._drop(key)
            self._remember(key, known)
            if sum(blocks.values()) > self._allowed():
                return
            entry = _Entry(data, known, blocks)
            self._entries[key] = entry
            for address, size in blocks.items():
                held = self._blocks.setdefault(address, [0, 0])
                self._size += max(size - held[0], 0)
                held[0], held[1] = max(size, held[0]), held[1] + 1
            self._value(key, entry)
            self._make_room()

    def _remember(self, key: str, known: Known) -> None:
        with self._lock:
            self._known_results[key] = known
            self._known_results.move_to_end(key)
            while len(self._known_results) > MAX_KNOWN:
                self._known_results.popitem(last=False)

    def _value(self, key: str, entry: _Entry) -> None:
        """What having it again would take, for the room it takes; the clock lets what is not used any more grow old
        (GreedyDual-Size). Counting the uses too made it worse: docs/benchmarks.md."""
        entry.priority = self._clock + entry.known.cost / max(entry.known.bytes, 1)

    def _allowed(self) -> int:
        return self.max_bytes if self._limit is None else self._limit

    def _make_room(self, limit: Optional[int] = None) -> None:
        with self._lock:
            limit = self._allowed() if limit is None else limit
            free = memory.available_memory() if self._size > SMALL_BYTES else None
            if free is not None and free < RESERVE_BYTES:
                limit = min(limit, max(self._size + free - RESERVE_BYTES, SMALL_BYTES))
            while self._size > limit and self._entries:
                key = min(self._entries, key=lambda item: self._entries[item].priority)  # the oldest of the same value
                self._clock = self._entries[key].priority
                self._drop(key)

    def _drop(self, key: str) -> None:
        """Take a table out of memory. What is known of it stays."""
        with self._lock:
            entry = self._entries.pop(key, None)
            for address in () if entry is None else entry.blocks:
                held = self._blocks[address]
                held[1] -= 1
                if not held[1]:
                    self._size -= held[0]
                    del self._blocks[address]


def _worth_writing(known: Known) -> bool:
    return known.cost >= max(DISK_SECONDS, DISK_GAIN * known.bytes / WRITE_BYTES_PER_SECOND)
