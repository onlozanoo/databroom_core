"""Short ways to write workflows with loops in the tests."""

import pandas as pd
import polars as pl

from databroom.workflow.loops import SUMMARY
from tests.workflow.bound import bound, of, param, value
from tests.workflow.branching import run
from tests.workflow.graphs import edge, flow, operation, output, source

LOANS = {"loan_id": [1, 2, 3, 4, 5], "segment": ["Retail", "SME", "Retail", "Corp", "SME"],
         "balance": [100.0, 200.0, 300.0, 400.0, 500.0]}
GROUPS = {"kind": "groups", "column": "segment", "type": "string"}
SEGMENT = param("segment")
ENGINES = ["pandas", "polars"]


def table(engine="pandas", **columns):
    return pd.DataFrame(columns) if engine == "pandas" else pl.DataFrame(columns, strict=False)


def loans(engine="pandas", **columns):
    return table(engine, **{**LOANS, **columns})


def values_of(kind, *values):
    return {"kind": "values", "type": kind, "values": list(values)}


def entry(node_id="i", name=None):
    """The data of the round, or one of the tables that are the same in all of them."""
    return {"id": node_id, "kind": "loop_input", "config": {} if name is None else {"input": f"table:{name}"}}


def gives(node_id="o", name=None, **config):
    return {"id": node_id, "kind": "output", "config": {"name": name or node_id, **config}}


def gathers(node_id, form, kind, given, name=None):
    return {"id": node_id, "kind": "collection", "config": {"name": name or node_id, "as": form, "type": kind},
            "bindings": {"value": given}}


def shows(node_id, text=None, rows=None, **bindings):
    config = {name: given for name, given in (("text", text), ("rows", rows)) if given is not None}
    return {"id": node_id, "kind": "show", "config": config, "bindings": bindings}


def inside(first, second, port="input", source_port=None):
    """A connection of a body: its inputs give a "dataset", and are called with an "i"."""
    return edge(first, second, port, source_port or ("dataset" if first.startswith("i") else None))


def row(*nodes):
    """The nodes and connections of a body whose nodes go one after the other."""
    return list(nodes), [inside(one["id"], other["id"]) for one, other in zip(nodes, nodes[1:])]


def loop(node_id, nodes, edges, over=None, variable="segment", **config):
    return {"id": node_id, "kind": "for_each", "config": {
        "over": over or GROUPS, "variable": variable, "body": {"nodes": nodes, "edges": edges}, **config}}


def derived(node_id, **expressions):
    return operation(node_id, "derive", expressions=expressions)


def tagged(node_id="t", **more):
    """A node that writes the value of the round in a column."""
    return bound(derived(node_id, tag="concat(who, '!')"), who=SEGMENT, **more)


def alone(node, port="out:o", ends=(), parameters=()):
    """The loans go into a loop "f", and one of the things it gives is the output "out"."""
    return flow([source("s", "loans"), node, output("out"), *ends],
                [edge("s", node["id"]), edge(node["id"], "out", source_port=port)], parameters)


def each(*nodes, over=None, **config):
    """A workflow with a loop "f" whose body is a row of nodes from the data of the round to the output "o"."""
    return alone(loop("f", *row(entry(), *nodes, gives()), over=over, **config))


def cells(found, *columns):
    """The rows of a table as they come, with the missing ones as ``None``."""
    data = found.to_pandas() if hasattr(found, "to_pandas") else found
    return [tuple(None if pd.isna(item) else item for item in line)
            for line in data[list(columns)].itertuples(index=False, name=None)]


def done(workflow, inputs, **options):
    result = run(workflow, inputs, **options)
    assert result.status == "success", {node.node_id: (node.status, node.message) for node in result.nodes.values()}
    return result


__all__ = ["SUMMARY", "of", "value"]
