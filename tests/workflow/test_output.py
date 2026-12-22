"""Writing the results of a run: only complete and successful ones, and never over what they were made from."""

import os

import pandas as pd
import pytest

from databroom import workflow as wf
from tests.workflow.graphs import operation
from tests.workflow.runs import chain, files, records, totals, loans

OLD = "old\n"


@pytest.fixture
def result(tmp_path):
    return wf.run_workflow(totals(), inputs=files(tmp_path))


def refused(result, targets, **options):
    with pytest.raises(wf.WorkflowError) as caught:
        wf.publish_outputs(result, targets, **options)
    return caught.value


def left_over(folder):
    return sorted(path.name for path in folder.iterdir() if path.name.startswith("."))


def test_outputs_are_written_in_the_format_of_their_extension(tmp_path, result):
    targets = {"out_totals": tmp_path / "totals.csv", "out_joined": tmp_path / "joined.parquet"}
    written = wf.publish_outputs(result, targets)
    assert written == {key: str(path) for key, path in targets.items()}
    assert records(pd.read_csv(targets["out_totals"]), "segment", "total") == [("Commercial", 200), ("Retail", 400)]
    assert len(pd.read_parquet(targets["out_joined"])) == 3
    assert left_over(tmp_path) == []


def test_an_existing_file_needs_overwrite(tmp_path, result):
    target = tmp_path / "totals.csv"
    target.write_text(OLD, encoding="utf-8")
    assert refused(result, {"out_totals": target}).code == "file_exists"
    assert target.read_text(encoding="utf-8") == OLD
    wf.publish_outputs(result, {"out_totals": target}, overwrite=True)
    assert "Retail" in target.read_text(encoding="utf-8")


def test_the_files_read_and_the_protected_ones_are_never_replaced(tmp_path, result):
    for target in (tmp_path / "loans.csv", str(tmp_path / "CLIENTS.csv" if os.name == "nt" else
                                               tmp_path / "clients.csv")):
        assert refused(result, {"out_totals": target}, overwrite=True).code == "protected_path"
    keep = tmp_path / "keep.csv"
    assert refused(result, {"out_totals": keep}, protected_paths=[keep]).code == "protected_path"
    assert not keep.exists()


@pytest.mark.parametrize("targets, code", [
    ({"nope": "a.csv"}, "unknown_output"),
    ({"joined": "a.csv"}, "unknown_output"),  # not an output node
    ({"out_totals": "a.txt"}, "invalid_target"),
    ({"out_totals": "missing/a.csv"}, "invalid_target"),
    ({"out_totals": "a.csv", "out_joined": "a.csv"}, "invalid_target"),
    ({}, "invalid_request"),
])
def test_wrong_targets_write_nothing(tmp_path, result, targets, code):
    given = {key: tmp_path / name for key, name in targets.items()}
    assert refused(result, given).code == code
    assert not (tmp_path / "a.csv").exists()


def test_a_preview_a_failure_and_a_cancelled_run_are_not_published(tmp_path):
    inputs = loans(tmp_path)
    target = {"out": tmp_path / "out.csv"}
    preview = wf.run_workflow(chain(), inputs=inputs, mode="preview")
    failed = wf.run_workflow(chain(operation("bad", "filter_rows", where="nope > 1")), inputs=inputs)
    cancelled = wf.run_workflow(chain(), inputs=inputs, cancel=lambda: True)
    for result in (preview, failed, cancelled):
        assert refused(result, target).code == "not_publishable"
    assert not target["out"].exists()


def test_cancelling_while_writing_leaves_the_files_as_they_were(tmp_path, result):
    target = tmp_path / "totals.csv"
    target.write_text(OLD, encoding="utf-8")
    error = refused(result, {"out_totals": target}, overwrite=True, cancel=lambda: True)
    assert error.code == "cancelled" and target.read_text(encoding="utf-8") == OLD
    assert left_over(tmp_path) == []


def test_a_failed_replace_says_which_files_were_written(tmp_path, result, monkeypatch):
    replace = os.replace

    def failing(source, target):
        if str(target).endswith("second.csv"):
            raise PermissionError("in use")
        replace(source, target)

    monkeypatch.setattr(os, "replace", failing)
    error = refused(result, {"out_totals": tmp_path / "first.csv", "out_joined": tmp_path / "second.csv"})
    assert error.code == "partial_publish" and error.published == {"out_totals": str(tmp_path / "first.csv")}
    assert (tmp_path / "first.csv").exists() and left_over(tmp_path) == []


def test_a_name_shared_by_two_outputs_is_not_a_target(tmp_path):
    document = totals().document
    for node in document["definition"]["nodes"]:
        if node["kind"] == "output":
            node["config"]["name"] = "report"
    result = wf.run_workflow(wf.parse_workflow(document), inputs=files(tmp_path))
    assert refused(result, {"report": tmp_path / "r.csv"}).code == "unknown_output"
    assert wf.publish_outputs(result, {"out_totals": tmp_path / "r.csv"})
