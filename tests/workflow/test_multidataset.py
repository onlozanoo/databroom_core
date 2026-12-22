"""The multidataset acceptance case: two sources, a join and two results."""

import pytest

from databroom import workflow as wf
from tests.workflow.runs import files, records, statuses, totals

TOTALS = [("Commercial", 200), ("Retail", 400)]


@pytest.mark.parametrize("engine", ["pandas", "polars"])
def test_loans_and_clients_give_the_totals_by_segment(tmp_path, engine):
    result = wf.run_workflow(totals(), inputs=files(tmp_path), engine=engine)
    assert result.status == "success"
    assert result.outputs == {"out_joined": "out_joined", "out_totals": "out_totals"}
    assert records(result.data("out_totals"), "segment", "total") == TOTALS
    assert records(result.data("out_joined"), "loan_id", "segment") == [(1, "Retail"), (2, "Commercial"),
                                                                        (3, "Retail")]


def test_running_until_a_node_computes_nothing_else(tmp_path):
    result = wf.run_workflow(totals(), inputs=files(tmp_path), scope="until", targets=["joined"])
    assert statuses(result) == dict.fromkeys(["sClients", "sLoans", "positive", "unique", "joined"], "success")
    assert result.outputs == {}


def test_a_selection_of_two_outputs_shares_the_join(tmp_path):
    result = wf.run_workflow(totals(), inputs=files(tmp_path), scope="selection",
                             targets=["out_totals", "out_joined"])
    assert list(result.nodes).count("joined") == 1 and set(result.outputs) == {"out_totals", "out_joined"}


def test_the_two_engines_can_be_mixed(tmp_path):
    import pandas as pd
    import polars as pl

    inputs = {"loans": pl.DataFrame({"loan_id": [1, 2, 3], "client_id": [10, 20, 10], "balance": [100, 200, 300]}),
              "clients": pd.DataFrame({"client_id": [10, 20], "segment": ["Retail", "Commercial"]})}
    result = wf.run_workflow(totals(), inputs=inputs)
    assert records(result.data("out_totals"), "segment", "total") == TOTALS
    assert result.nodes["joined"].engine == "polars"  # the engine of its left input


def test_a_branch_is_the_node_what_follows_it_and_what_all_that_needs(tmp_path):
    result = wf.run_workflow(totals(), inputs=files(tmp_path), scope="branch", targets=["unique"])
    assert result.status == "success" and len(result.nodes) == 8
