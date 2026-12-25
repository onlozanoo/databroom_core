"""Short ways to write workflows whose nodes choose a branch in the tests."""

from databroom import workflow as wf
from tests.workflow.graphs import edge

ROWS = {"measure": "size", "type": "integer"}


def measured(measure, column=None, kind="float"):
    return {"measure": measure, "type": kind, **({} if column is None else {"column": column})}


def if_(node_id, condition="n_rows > 0", **bindings):
    return {"id": node_id, "kind": "if", "config": {"condition": condition}, "bindings": bindings or {"n_rows": ROWS}}


def by_value(node_id, value, **cases):
    """A case for each ``id=[values]``."""
    return {"id": node_id, "kind": "switch", "bindings": {"value": value}, "config": {
        "mode": "value", "cases": [{"id": name, "values": values} for name, values in cases.items()]}}


def by_conditions(node_id, bindings, **cases):
    """A case for each ``id="condition"``."""
    return {"id": node_id, "kind": "switch", "bindings": bindings, "config": {
        "mode": "conditions", "cases": [{"id": name, "condition": condition} for name, condition in cases.items()]}}


def select(node_id, **config):
    return {"id": node_id, "kind": "select", "config": config}


def assert_(node_id, *checks, **bindings):
    return {"id": node_id, "kind": "assert", "config": {"checks": list(checks)}, "bindings": bindings}


def branch(node_id, port, target, into="input", order=None):
    """The connection from an output of a node that decides."""
    return edge(node_id, target, into, port, order)


def ran(result):
    """The nodes by status."""
    found = {}
    for node_id, node in result.nodes.items():
        found.setdefault(node.status, set()).add(node_id)
    return found


def failed(result, node_id):
    assert result.nodes[node_id].status == "failed", {name: node.status for name, node in result.nodes.items()}
    return result.nodes[node_id].message


def run(workflow, inputs, **options):
    return wf.run_workflow(workflow, inputs=inputs, **options)
