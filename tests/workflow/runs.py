"""The Loans / Clients case and helpers to run workflows in the tests."""

from tests.workflow.graphs import edge, flow, join, operation, output, source

LOANS = "loan_id,client_id,balance\n1,10,100\n2,20,200\n3,10,300\n"
CLIENTS = "client_id,segment\n10,Retail\n20,Commercial\n"

SUM_BY_SEGMENT = {"group_by": ["segment"], "aggs": [{"column": "balance", "func": "sum", "alias": "total"}]}


def files(tmp_path, loans=LOANS, clients=CLIENTS):
    """The two CSV files and the inputs that give them to a workflow."""
    (tmp_path / "loans.csv").write_text(loans, encoding="utf-8")
    (tmp_path / "clients.csv").write_text(clients, encoding="utf-8")
    return {"loans": str(tmp_path / "loans.csv"), "clients": str(tmp_path / "clients.csv")}


def loans(tmp_path):
    """The input of a workflow that only reads the loans."""
    return {"loans": files(tmp_path)["loans"]}


def totals():
    """Loans and Clients, each cleaned on its own, joined and added up by segment; the joined rows are also an
    output."""
    nodes = [
        source("sLoans", "loans"), source("sClients", "clients"),
        operation("positive", "filter_rows", where="balance > 0"),
        operation("unique", "drop_duplicates"),
        join("joined", on=["client_id"]),
        operation("by_segment", "aggregate", **SUM_BY_SEGMENT),
        output("out_totals"), output("out_joined"),
    ]
    edges = [
        edge("sLoans", "positive"), edge("sClients", "unique"),
        edge("positive", "joined", "left"), edge("unique", "joined", "right"),
        edge("joined", "by_segment"), edge("by_segment", "out_totals"), edge("joined", "out_joined"),
    ]
    return flow(nodes, edges)


def chain(*nodes):
    """A source "s" and ``nodes`` one after the other, ending in the output "out"."""
    all_nodes = [source("s", "loans"), *nodes, output("out")]
    return flow(all_nodes, [edge(first["id"], second["id"]) for first, second in zip(all_nodes, all_nodes[1:])])


def records(table, *columns):
    """The rows of a table (pandas or polars) as tuples of ``columns``, sorted."""
    data = table.to_pandas() if hasattr(table, "to_pandas") else table
    return sorted(tuple(row) for row in data[list(columns)].itertuples(index=False, name=None))


def statuses(result):
    return {node_id: node.status for node_id, node in result.nodes.items()}


BIG_CLIENTS = "client_id,segment\n10,Private\n20,Public\n"
