"""Short ways to write workflows with parameters in the tests."""

from databroom import workflow as wf
from tests.workflow.graphs import edge, flow, operation, output, source
from tests.workflow.runs import chain, loans, records


def declared(name, kind="float", **more):
    return {"id": name, "type": kind, **more}


def param(name):
    return {"parameter": name}


def bound(node, **bindings):
    return {**node, "bindings": bindings}


def with_parameters(workflow, *parameters):
    document = workflow.document
    document["definition"]["parameters"] = list(parameters)
    return wf.parse_workflow(document)


def over(where="balance > min_balance", **bindings):
    """The loans, filtered by a node "n"."""
    return bound(operation("n", "filter_rows", where=where), **(bindings or {"min_balance": param("min_balance")}))


def filtered(*parameters, node=None):
    return with_parameters(chain(node or over()), *parameters)


def value(node_id, measure="max", kind="float", column="balance"):
    config = {"measure": measure, "type": kind}
    return {"id": node_id, "kind": "value", "config": config if column is None else {**config, "column": column}}


def of(node_id):
    return {"node": node_id, "port": "value"}


def beside(consumer, *values, parameters=()):
    """The loans go into ``values`` and into ``consumer``, whose result is the output."""
    return flow([source("s", "loans"), *values, consumer, output("out")],
                [*[edge("s", item["id"]) for item in values], edge("s", consumer["id"]), edge(consumer["id"], "out")],
                parameters)


def given(tmp_path, workflow, column="loan_id", **options):
    """The values of a column of the output."""
    result = wf.run_workflow(workflow, inputs=loans(tmp_path), **options)
    assert result.status == "success", {node.node_id: node.message for node in result.nodes.values()}
    return [row[0] for row in records(result.data("out"), column)]


def node_of(workflow, node_id="n"):
    return next(node for node in workflow.nodes if node["id"] == node_id)
