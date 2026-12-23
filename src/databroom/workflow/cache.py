"""What identifies a result, and the results kept in memory between runs.

A node is identified by what makes it: its own configuration and the identity of every input, down to the contents of
the files read. So a change gives new identities to the nodes that depend on it, and only to them.
"""

import hashlib
import json
import threading
from collections import OrderedDict
from typing import Any, Dict, List, Optional, Tuple

from databroom.core.memory import frame_buffers
from databroom.workflow.model import WorkflowDefinition

DEFAULT_CACHE_BYTES = 512 * 1024 * 1024


def digest(value: Any) -> str:
    """SHA-256 of ``value`` as canonical JSON. A value JSON cannot say counts by its text."""
    text = json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False, default=str)
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def _alternative(node: Dict[str, Any]) -> Dict[str, Any]:
    """What a node gives when it fails is part of what it computes; how many times it is tried is not."""
    fallback = (node.get("on_error") or {}).get("fallback")
    return {"fallback": fallback} if fallback else {}


def semantic_digest(workflow: WorkflowDefinition) -> str:
    """Identity of what a workflow computes: its nodes, connections, parameters and engine. Names, positions, notes,
    groups and export preferences are not part of it."""
    nodes = sorted(([node["id"], node["kind"], node["config"], node.get("bindings") or {}, *_alternative(node).values()]
                    for node in workflow.nodes), key=lambda item: item[0])
    edges = sorted([edge["from"]["node"], edge["from"]["port"], edge["to"]["node"], edge["to"]["port"],
                    edge.get("order", 0)] for edge in workflow.edges)
    engine = workflow.document.get("execution", {}).get("engine") or "inherit"
    return digest({"nodes": nodes, "edges": edges, "parameters": workflow.parameters, "engine": engine})


def node_digests(workflow: WorkflowDefinition) -> Dict[str, str]:
    """Identity of what each node computes, by node id: its configuration, its engine and the identity of all it
    depends on. After a change, the nodes with another one (or a new one) are those whose results are old: the changed
    ones and what depends on them. The contents of the files are not looked at."""
    nodes = {node["id"]: node for node in workflow.nodes}
    into: Dict[str, List[Dict[str, Any]]] = {node_id: [] for node_id in nodes}
    for edge in workflow.edges:
        if edge["to"]["node"] in into:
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
            inputs = sorted([edge["to"]["port"], edge.get("order", 0), edge["id"] if edge.get("order") is None else "",
                             edge["from"]["port"], found.get(edge["from"]["node"], edge["from"]["node"])]
                            for edge in into[node_id])
            found[node_id] = digest({"id": node_id, "kind": node["kind"], "config": node["config"],
                                     "bindings": node.get("bindings") or {}, "inputs": inputs,
                                     "engine": shared if own == "inherit" else own, **_alternative(node)})
        waiting = [node_id for node_id in waiting if node_id not in found]
    return found


class MemoryCache:
    """Results of nodes, up to ``max_bytes`` of tables; the least recently used go first. Pass the same one to
    several runs: a node whose inputs and configuration did not change is not computed again."""

    def __init__(self, max_bytes: int = DEFAULT_CACHE_BYTES):
        self.max_bytes = max_bytes
        self._entries: "OrderedDict[str, Tuple[Any, bool, int]]" = OrderedDict()
        self._size = 0
        self._lock = threading.Lock()

    @property
    def size_bytes(self) -> int:
        """Memory of the tables it holds (tables that share columns are counted each time)."""
        return self._size

    def _get(self, key: str) -> Optional[Tuple[Any, bool]]:
        """``(table, is a sample)`` kept under ``key``, or ``None``. The table must not be changed."""
        with self._lock:
            entry = self._entries.get(key)
            if entry is None:
                return None
            self._entries.move_to_end(key)
            return entry[0], entry[1]

    def _put(self, key: str, data: Any, sample: bool) -> None:
        """Keep a table. One that does not fit is not kept."""
        size = sum(frame_buffers(data).values())
        with self._lock:
            old = self._entries.pop(key, None)
            if old is not None:
                self._size -= old[2]
            if size > self.max_bytes:
                return
            self._entries[key] = (data, sample, size)
            self._size += size
            while self._size > self.max_bytes:
                self._size -= self._entries.popitem(last=False)[1][2]

    def clear(self) -> None:
        with self._lock:
            self._entries.clear()
            self._size = 0
