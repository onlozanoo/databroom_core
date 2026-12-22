"""Short ways to write workflow documents in the tests."""

from databroom import workflow as wf


def source(node_id, name=None):
    return {"id": node_id, "kind": "source", "config": {"source": name or node_id}}


def operation(node_id, name="drop_duplicates", kind="operation", /, **kwargs):  # parameters may be called "name"
    return {"id": node_id, "kind": kind, "config": {"operation": name, "kwargs": kwargs}}


def join(node_id, **kwargs):
    return operation(node_id, "join", "combine", **{"on": ["key"], **kwargs})


def concat(node_id, **kwargs):
    return operation(node_id, "concat", "combine", **kwargs)


def output(node_id):
    return {"id": node_id, "kind": "output", "config": {"name": node_id}}


def edge(source_node, target, port="input", source_port=None, order=None, edge_id=None, sources=("source",)):
    """``source_node`` -> ``target``.``port``. ``source_port`` defaults to what that node gives: a source gives
    "dataset" (its ids start with "s"), every other node "result"."""
    default_port = "dataset" if source_node.startswith("s") else "result"
    item = {"id": edge_id or f"{source_node}>{target}.{port}{'' if order is None else order}",
            "from": {"node": source_node, "port": source_port or default_port},
            "to": {"node": target, "port": port}}
    if order is not None:
        item["order"] = order
    return item


def flow(nodes, edges, parameters=()):
    return wf.parse_workflow({"format": "databroom-workflow", "version": 1, "id": "w", "name": "w",
                              "definition": {"parameters": list(parameters), "nodes": nodes, "edges": edges}})


def diamond():
    """A→C, B→D, C+D→J, J→E, J→F, A→P (the fixture of the MVP plan; A and B are the sources sA and sB)."""
    return flow(
        [source("sA"), source("sB"), operation("C"), operation("D"), join("J"), operation("E"), output("F"),
         output("P")],
        [edge("sA", "C"), edge("sB", "D"), edge("C", "J", "left"), edge("D", "J", "right"), edge("J", "E"),
         edge("J", "F"), edge("sA", "P")],
    )


def codes(workflow, **options):
    """``(code, node_id)`` of every problem, in order."""
    return [(problem.code, problem.node_id) for problem in wf.check_graph(workflow, **options)]
