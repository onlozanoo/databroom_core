"""The multidataset acceptance case: two sources, a join and two results."""

import io

import pandas as pd
import pytest

from databroom import workflow as wf
from databroom.core import custom as functions
from databroom.core.pipeline_io import load_pipeline_document, save_pipeline
from databroom.core.snapshots import write_snapshot
from tests.workflow.graphs import codes, edge, flow, operation, output, source
from tests.workflow.graphs_own import DOUBLE, custom, macro, pipeline, subpipeline
from tests.workflow.runs import CLIENTS, SUM_BY_SEGMENT, chain, files, loans, records, statuses, totals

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
    import polars as pl

    inputs = {"loans": pl.DataFrame({"loan_id": [1, 2, 3], "client_id": [10, 20, 10], "balance": [100, 200, 300]}),
              "clients": pd.DataFrame({"client_id": [10, 20], "segment": ["Retail", "Commercial"]})}
    result = wf.run_workflow(totals(), inputs=inputs)
    assert records(result.data("out_totals"), "segment", "total") == TOTALS
    assert result.nodes["joined"].engine == "polars"  # the engine of its left input


def test_a_branch_is_the_node_what_follows_it_and_what_all_that_needs(tmp_path):
    result = wf.run_workflow(totals(), inputs=files(tmp_path), scope="branch", targets=["unique"])
    assert result.status == "success" and len(result.nodes) == 8


# ---------------------------------------------------------------------------
# Validation nodes
# ---------------------------------------------------------------------------

def loans_and_clients(node, *ports):
    """The two files into ``node`` (its ports in that order) and the node into the output "out"."""
    sources = [source("sLoans", "loans"), source("sClients", "clients")][:len(ports)]
    edges = [edge(item["id"], node["id"], port) for item, port in zip(sources, ports)]
    return flow([*sources, node, output("out")], [*edges, edge(node["id"], "out")])


@pytest.mark.parametrize("engine", ["pandas", "polars"])
def test_a_validation_node_flags_the_rows(tmp_path, engine):
    check = operation("check", "validate", "validation", checks=[{"type": "rule", "expr": "balance > 150"}])
    result = wf.run_workflow(loans_and_clients(check, "input"), inputs=loans(tmp_path), engine=engine)
    assert result.status == "success"
    table = result.data("out")
    flag = [name for name in table.columns if name not in ("loan_id", "client_id", "balance")]
    assert len(flag) == 1 and records(table, "loan_id", flag[0]) == [(1, False), (2, True), (3, True)]


def test_a_referential_check_reads_the_dataset_connected_to_it(tmp_path):
    checks = [{"type": "referential", "columns": ["client_id"], "other": "clients"}]
    check = operation("check", "validate", "validation", checks=checks, mode="failures")
    inputs = files(tmp_path, clients="client_id,segment\n10,Retail\n")
    result = wf.run_workflow(loans_and_clients(check, "input", "ref:clients"), inputs=inputs)
    assert result.status == "success", result.nodes["check"].message
    assert records(result.data("out"), "loan_id") == [(2,)]


def test_reconcile_compares_two_sources(tmp_path):
    check = operation("check", "reconcile", "validation", keys=["loan_id"])
    inputs = files(tmp_path, clients="loan_id,balance\n1,100\n2,250\n3,300\n")
    result = wf.run_workflow(loans_and_clients(check, "left", "right"), inputs=inputs)
    assert result.status == "success", result.nodes["check"].message
    assert result.nodes["out"].rows > 0


# ---------------------------------------------------------------------------
# Custom and macro nodes
# ---------------------------------------------------------------------------

def test_a_custom_function_runs_only_when_it_is_allowed(tmp_path):
    workflow = chain(custom("mine", factor=3))
    refused = wf.run_workflow(workflow, inputs=loans(tmp_path))
    assert refused.status == "failed" and refused.nodes["mine"].code == "execution_failed"
    assert isinstance(refused.nodes["mine"].error.__cause__, functions.CodeNotAllowedError)
    with functions.trusted():
        allowed = wf.run_workflow(workflow, inputs=loans(tmp_path))
    assert records(allowed.data("out"), "balance") == [(300,), (600,), (900,)]


def test_code_that_is_no_longer_allowed_does_not_come_back_from_the_cache(tmp_path):
    cache, inputs = wf.MemoryCache(), loans(tmp_path)
    workflow = chain(custom("mine"), operation("unique", "drop_duplicates"))
    with functions.trusted():
        assert wf.run_workflow(workflow, inputs=inputs, cache=cache).status == "success"
        again = wf.run_workflow(workflow, inputs=inputs, cache=cache)
    assert again.nodes["s"].cached and not again.nodes["mine"].cached and not again.nodes["unique"].cached
    refused = wf.run_workflow(workflow, inputs=inputs, cache=cache)
    assert refused.status == "failed" and refused.nodes["mine"].status == "failed"


def test_a_custom_function_does_not_change_what_its_sibling_reads(tmp_path):
    workflow = flow([source("s", "loans"), custom("mine"), operation("unique", "drop_duplicates"), output("a"),
                     output("b")],
                    [edge("s", "mine"), edge("s", "unique"), edge("mine", "a"), edge("unique", "b")])
    with functions.trusted():
        result = wf.run_workflow(workflow, inputs=loans(tmp_path))
    assert records(result.data("b"), "balance") == [(100,), (200,), (300,)]


def test_a_macro_needs_no_permission_and_is_cached(tmp_path):
    cache, inputs = wf.MemoryCache(), loans(tmp_path)
    workflow = chain(macro("tidy", condition="balance > 100"))
    first = wf.run_workflow(workflow, inputs=inputs, cache=cache)
    assert records(first.data("out"), "loan_id") == [(2,), (3,)]
    assert wf.run_workflow(workflow, inputs=inputs, cache=cache).nodes["tidy"].cached


# ---------------------------------------------------------------------------
# Subpipeline nodes
# ---------------------------------------------------------------------------

def test_a_subpipeline_keeps_its_own_copy_of_the_pipeline(tmp_path):
    path = tmp_path / "saved.json"
    save_pipeline([{"function": "filter_rows", "kwargs": {"where": "balance > 150"}}], str(path))
    workflow = chain(subpipeline("part", load_pipeline_document(str(path))))
    save_pipeline([{"function": "filter_rows", "kwargs": {"where": "balance > 1000"}}], str(path))
    result = wf.run_workflow(workflow, inputs=loans(tmp_path))
    assert records(result.data("out"), "loan_id") == [(2,), (3,)]


@pytest.mark.parametrize("engine", ["pandas", "polars"])
def test_a_subpipeline_reads_the_datasets_connected_to_it(tmp_path, engine):
    document = pipeline(("join", {"other": "people", "on": ["client_id"]}), ("aggregate", SUM_BY_SEGMENT))
    node = subpipeline("part", document)
    workflow = loans_and_clients(node, "input", "ref:people")
    result = wf.run_workflow(workflow, inputs=files(tmp_path), engine=engine)
    assert result.status == "success", result.nodes["part"].message
    assert records(result.data("out"), "segment", "total") == TOTALS


def test_a_dependency_that_is_not_connected_stops_before_anything_runs(tmp_path):
    node = subpipeline("part", pipeline(("join", {"other": "people", "on": ["client_id"]})))
    workflow = loans_and_clients(node, "input")
    assert codes(workflow) == [("missing_input", "part")]
    with pytest.raises(wf.WorkflowError) as caught:
        wf.run_workflow(workflow, inputs=loans(tmp_path))
    assert (caught.value.code, caught.value.node_id) == ("missing_input", "part")


def pinned(tmp_path, text=CLIENTS):
    """A subpipeline that joins a snapshot it carries, with its path relative to the workflow's folder."""
    (tmp_path / "kept").mkdir()
    info = write_snapshot(pd.read_csv(io.StringIO(text)), str(tmp_path / "kept" / "people.parquet"))
    snapshot = {"path": "kept/people.parquet", "file_type": "parquet", "sha256": info.sha256}
    document = pipeline(("join", {"other": "people", "on": ["client_id"]}), ("aggregate", SUM_BY_SEGMENT),
                        people=snapshot)
    return chain(subpipeline("part", document))


def test_a_snapshot_of_a_subpipeline_is_read_from_the_workflow_folder(tmp_path):
    pytest.importorskip("pyarrow")
    workflow, inputs, cache = pinned(tmp_path), loans(tmp_path), wf.MemoryCache()
    result = wf.run_workflow(workflow, inputs=inputs, base_dir=tmp_path, cache=cache)
    assert records(result.data("out"), "segment", "total") == TOTALS
    assert str((tmp_path / "kept" / "people.parquet").resolve()) in result.source_files
    assert wf.run_workflow(workflow, inputs=inputs, base_dir=tmp_path, cache=cache).nodes["part"].cached


def test_a_snapshot_that_changed_or_is_gone_is_refused(tmp_path):
    pytest.importorskip("pyarrow")
    workflow, inputs, cache = pinned(tmp_path), loans(tmp_path), wf.MemoryCache()
    wf.run_workflow(workflow, inputs=inputs, base_dir=tmp_path, cache=cache)
    kept = tmp_path / "kept" / "people.parquet"
    write_snapshot(pd.DataFrame({"client_id": [10], "segment": ["Other"]}), str(kept))
    changed = wf.run_workflow(workflow, inputs=inputs, base_dir=tmp_path, cache=cache)
    assert changed.status == "failed" and changed.nodes["part"].status == "failed"
    kept.unlink()
    with pytest.raises(wf.WorkflowError) as caught:
        wf.run_workflow(workflow, inputs=inputs, base_dir=tmp_path)
    assert (caught.value.code, caught.value.node_id) == ("unresolved_source", "part")


def test_the_user_code_of_a_subpipeline_needs_permission_every_time(tmp_path):
    step = {"name": "double", "source": DOUBLE, "params": {}}
    workflow = chain(subpipeline("part", pipeline(("custom_function", step))))
    cache, inputs = wf.MemoryCache(), loans(tmp_path)
    with functions.trusted():
        allowed = wf.run_workflow(workflow, inputs=inputs, cache=cache)
    assert records(allowed.data("out"), "balance") == [(200,), (400,), (600,)]
    refused = wf.run_workflow(workflow, inputs=inputs, cache=cache)
    assert refused.status == "failed" and not refused.nodes["part"].cached
    assert refused.nodes["part"].message.startswith("Step 1 (custom_function)")


def test_a_preview_runs_a_subpipeline_on_the_sample(tmp_path):
    workflow = chain(subpipeline("part", pipeline(("filter_rows", {"where": "balance > 0"}))))
    result = wf.run_workflow(workflow, inputs=loans(tmp_path), mode="preview", sample_rows=2)
    assert result.nodes["part"].rows == 2 and result.nodes["part"].sample
