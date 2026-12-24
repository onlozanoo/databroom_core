"""Tables of a run kept to be used as data outside the workflow, and how to tell later that they are old."""

import os

import pandas as pd
import pytest

from databroom import workflow as wf
from tests.workflow.graphs import edge, flow, operation, output, source
from tests.workflow.runs import BIG_CLIENTS, LOANS, chain, files, loans, records, totals

ENGINES = ("pandas", "polars")


def changed(workflow, node_id, **config):
    document = workflow.document
    next(node for node in document["definition"]["nodes"] if node["id"] == node_id)["config"].update(config)
    return wf.parse_workflow(document)


def on_node(workflow, node_id, **keys):
    document = workflow.document
    next(node for node in document["definition"]["nodes"] if node["id"] == node_id).update(keys)
    return wf.parse_workflow(document)


def gives(workflow, node_id, inputs, tmp_path, **options):
    return wf.node_fingerprint(workflow, node_id, inputs=inputs, base_dir=tmp_path, live=False, **options)


def frozen(workflow, node_id, inputs, tmp_path):
    result = wf.run_workflow(workflow, inputs=inputs, scope="until", targets=[node_id])
    return wf.set_snapshot(workflow, node_id, wf.take_snapshot(result, node_id, tmp_path / "s", base_dir=tmp_path))


@pytest.mark.parametrize("engine", ENGINES)
@pytest.mark.parametrize("node_id", ["out_joined", "joined"])
def test_the_table_of_an_output_or_of_a_node_is_a_file_named_by_its_content(tmp_path, engine, node_id):
    inputs = files(tmp_path)
    result = wf.run_workflow(totals(), inputs=inputs, engine=engine)
    kept = wf.publish_table(result, node_id, tmp_path / "data")
    assert kept["path"] == str(tmp_path / "data" / f"{kept['sha256']}.parquet")
    assert os.listdir(tmp_path / "data") == [f"{kept['sha256']}.parquet"]
    assert (kept["rows"], kept["columns"], kept["engine"], kept["file_type"]) == (3, 4, engine, "parquet")
    assert kept["origin"]["run_id"] == result.run_id
    columns = ("loan_id", "segment")
    assert records(pd.read_parquet(kept["path"]), *columns) == records(result.data(node_id), *columns)
    assert result.artifacts == []  # it is up to who keeps it to say what it is for


def test_an_output_is_what_reaches_it(tmp_path):
    inputs = files(tmp_path)
    result = wf.run_workflow(totals(), inputs=inputs)
    of_output, of_node = (wf.publish_table(result, node_id, tmp_path / "data") for node_id in ("out_joined", "joined"))
    assert of_output["sha256"] == of_node["sha256"]
    assert of_output["origin"]["fingerprint"] == of_node["origin"]["fingerprint"] is not None
    assert gives(totals(), "out_joined", inputs, tmp_path) == of_output["origin"]["fingerprint"]


def test_its_fingerprint_changes_with_what_it_is_made_from_and_with_nothing_else(tmp_path):
    inputs = files(tmp_path)
    workflow = totals()
    taken = wf.publish_table(wf.run_workflow(workflow, inputs=inputs), "out_totals", tmp_path / "data")
    fingerprint = taken["origin"]["fingerprint"]
    assert gives(changed(workflow, "out_totals", name="another"), "out_totals", inputs, tmp_path) == fingerprint
    assert gives(on_node(workflow, "joined", label="With clients"), "out_totals", inputs, tmp_path) == fingerprint
    other = changed(workflow, "positive", kwargs={"where": "balance > 150"})
    assert gives(other, "out_totals", inputs, tmp_path) != fingerprint
    files(tmp_path, clients=BIG_CLIENTS)
    assert gives(workflow, "out_totals", inputs, tmp_path) not in (None, fingerprint)
    os.unlink(inputs["clients"])
    assert gives(workflow, "out_totals", inputs, tmp_path) is None


def test_a_frozen_node_gives_its_snapshot_or_what_it_would_give_live(tmp_path):
    inputs = files(tmp_path)
    live = totals()
    kept = frozen(live, "joined", inputs, tmp_path)
    result = wf.run_workflow(kept, inputs=inputs, base_dir=tmp_path)
    taken = wf.publish_table(result, "joined", tmp_path / "data")
    assert taken["sha256"] == kept.nodes[4]["snapshot"]["sha256"]
    files(tmp_path, loans=LOANS + "4,20,1000\n")  # it does not reach a frozen node
    assert gives(kept, "joined", inputs, tmp_path) == taken["origin"]["fingerprint"]
    after = wf.publish_table(result, "out_joined", tmp_path / "data")["origin"]["fingerprint"]
    assert gives(kept, "out_joined", inputs, tmp_path) == after
    # what it would give live is another thing, and is what node_fingerprint says unless it is told
    assert wf.node_fingerprint(kept, "joined", inputs=inputs, base_dir=tmp_path) \
        == wf.node_fingerprint(live, "joined", inputs=inputs, base_dir=tmp_path) != after


def test_only_a_complete_run_is_kept(tmp_path):
    inputs = files(tmp_path)
    preview = wf.run_workflow(totals(), inputs=inputs, mode="preview", sample_rows=2)
    with pytest.raises(wf.WorkflowError) as refused:
        wf.publish_table(preview, "out_totals", tmp_path / "data")
    assert refused.value.code == "not_publishable" and not (tmp_path / "data").exists()
    failed = wf.run_workflow(changed(totals(), "joined", kwargs={"on": ["nothing"]}), inputs=inputs)
    with pytest.raises(wf.WorkflowError) as refused:
        wf.publish_table(failed, "positive", tmp_path / "data")
    assert refused.value.code == "not_publishable"
    result = wf.run_workflow(totals(), inputs=inputs, scope="until", targets=["joined"])
    with pytest.raises(wf.WorkflowError) as refused:
        wf.publish_table(result, "out_totals", tmp_path / "data")
    assert refused.value.code == "no_data"


def test_a_partial_run_is_kept_when_asked(tmp_path):
    nodes = [source("s", "loans"), operation("wrong", "filter_rows", where="nothing > 1"),
             operation("right", "filter_rows", where="balance > 150"), output("out_wrong"), output("out_right")]
    edges = [edge("s", "wrong"), edge("s", "right"), edge("wrong", "out_wrong"), edge("right", "out_right")]
    document = flow(nodes, edges).document
    document["execution"] = {"error_policy": "fail_branch"}
    result = wf.run_workflow(wf.parse_workflow(document), inputs=loans(tmp_path))
    assert result.status == "partial"
    with pytest.raises(wf.WorkflowError) as refused:
        wf.publish_table(result, "out_right", tmp_path / "data")
    assert refused.value.code == "not_publishable"
    assert wf.publish_table(result, "out_right", tmp_path / "data", allow_partial=True)["rows"] == 2
    with pytest.raises(wf.WorkflowError) as refused:
        wf.publish_table(result, "out_wrong", tmp_path / "data", allow_partial=True)
    assert refused.value.code == "no_data"


def test_what_was_not_made_as_the_workflow_says_has_no_fingerprint(tmp_path):
    inputs = loans(tmp_path)
    workflow = on_node(chain(operation("wrong", "filter_rows", where="nothing > 1"),
                             operation("last", "filter_rows", where="balance > 150")),
                       "wrong", on_error={"fallback": "input"})
    result = wf.run_workflow(workflow, inputs=inputs)
    kept = wf.publish_table(result, "out", tmp_path / "data")  # it is kept, but nobody can say when it is old
    assert kept["rows"] == 2 and kept["origin"] == {"fingerprint": None, "run_id": result.run_id}

    whole = wf.run_workflow(chain(operation("last", "filter_rows", where="balance > 150")), inputs=inputs)
    files(tmp_path, loans=LOANS + "4,20,1000\n")  # after the run
    assert wf.publish_table(whole, "out", tmp_path / "data")["origin"]["fingerprint"] is None


def test_a_table_that_cannot_be_written_says_so(tmp_path):
    (tmp_path / "taken").write_text("a file", encoding="utf-8")
    result = wf.run_workflow(totals(), inputs=files(tmp_path))
    with pytest.raises(wf.WorkflowError) as refused:
        wf.publish_table(result, "out_totals", tmp_path / "taken")
    assert refused.value.code == "snapshot_failed" and refused.value.node_id == "out_totals"
