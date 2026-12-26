"""Workflows that come with something written wrong are refused with an error of the workflow, and a file of a computer
that does not answer is one that is not there."""

import json
import os

import pytest

from databroom import workflow as wf
from databroom.core import pipeline_io
from tests.workflow.graphs import edge, flow, operation, output, source
from tests.workflow.runs import loans

AWAY = os.path.join("//nohost", "share", "loans.csv")


@pytest.fixture
def away(monkeypatch):
    """A computer of the network that does not answer, as Python says it on Windows before 3.12."""
    real = os.path.realpath

    def realpath(path, **options):
        if os.fspath(path).replace("\\", "/").startswith("//nohost"):
            raise FileNotFoundError(2, "The network path was not found", os.fspath(path))
        return real(path, **options)

    monkeypatch.setattr(os.path, "realpath", realpath)


def reading(**config):
    """A workflow whose source has that in its config."""
    return wf.parse_workflow(changed({"source": "loans", **config}))


def changed(config, **node):
    document = flow([source("s", "loans"), operation("n", "drop_duplicates"), output("out")],
                    [edge("s", "n"), edge("n", "out")]).document
    document["definition"]["nodes"][0].update(node, config=config)
    return document


def refused(call, *args, **options):
    with pytest.raises(wf.WorkflowError) as raised:
        call(*args, **options)
    return raised.value.code


@pytest.mark.parametrize("name", [None, 3, {}, ["loans"], ""], ids=["none", "number", "object", "list", "empty"])
def test_a_source_without_a_name(tmp_path, name):
    workflow, inputs = wf.parse_workflow(changed({"source": name})), loans(tmp_path)
    assert refused(wf.run_workflow, workflow) == "invalid_config"
    assert refused(wf.run_workflow, workflow, inputs=inputs) in ("invalid_config", "invalid_request")
    assert refused(wf.bundle_workflow, workflow, tmp_path / "x.broomflow", inputs=inputs) == "invalid_request"
    assert wf.workflow_files(workflow) == []


@pytest.mark.parametrize("about", [{"read_options": "sep"}, {"read_options": [[]]}, {"steps": 3}, {"datasets": []},
                                   {"steps": [], "datasets": {"b": {"path": "loans.csv", "read_options": 3}}}],
                         ids=["options", "list", "steps", "datasets", "inner"])
def test_a_definition_of_another_kind(tmp_path, about):
    path = loans(tmp_path)["loans"]
    workflow = reading(definition={"path": path, **about})
    if about != {"datasets": []}:  # which is none
        assert refused(wf.run_workflow, workflow) == "invalid_config"
        assert refused(wf.run_workflow, reading(), inputs={"loans": {"path": path, **about}}) == "invalid_request"
    wf.bundle_workflow(workflow, tmp_path / "x.broomflow", data=True)  # what is wrong is still there, to put it right
    assert wf.bundled_workflow(wf.read_bundle(tmp_path / "x.broomflow")).nodes[0]["config"]["definition"]


def test_the_options_of_a_snapshot_that_a_pipeline_carries(tmp_path):
    document = changed({"source": "loans"})
    document["definition"]["nodes"][1].update(kind="subpipeline", config={"pipeline": {
        "format": "databroom-pipeline", "version": 2, "steps": [{"function": "concat", "kwargs": {"others": ["b"]}}],
        "datasets": {"b": {"path": "b.parquet", "sha256": "0" * 64, "read_options": "sep"}}}})
    assert refused(wf.run_workflow, wf.parse_workflow(document), inputs=loans(tmp_path)) == "invalid_config"


def test_the_steps_of_a_pipeline_are_a_list():
    for steps in (3, True, "drop_duplicates", {"function": "drop_duplicates"}):
        with pytest.raises(pipeline_io.PipelineFormatError, match="'steps' must be a list"):
            pipeline_io.migrate({"format": "databroom-pipeline", "version": 2, "steps": steps})


def test_an_id_has_no_null_character():
    document = changed({"source": "loans"}, id="s\0")
    assert refused(wf.parse_workflow, document) == "invalid_format"


def test_a_file_of_a_computer_that_does_not_answer_is_not_there(tmp_path, away):
    workflow = reading(definition={"path": AWAY})
    assert refused(wf.run_workflow, workflow) == "unresolved_source"
    assert [file["refused"] for file in wf.workflow_files(workflow)] == ["missing"]
    sent = wf.bundle_workflow(workflow, tmp_path / "x.broomflow", data=True)
    assert [item["kind"] for item in sent.requires] == ["data"] and "nohost" not in json.dumps(sent.to_dict())


def test_only_what_needs_it_fails(tmp_path, away):
    document = changed({"source": "loans", "definition": {"path": AWAY}})
    document["definition"]["nodes"] += [source("s2", "near"), output("out2")]
    document["definition"]["edges"].append(edge("s2", "out2"))
    result = wf.run_workflow(wf.parse_workflow(document), inputs={"near": loans(tmp_path)["loans"]},
                             error_policy="fail_branch")
    assert result.status == "partial" and result.nodes["s"].status == "failed"
    assert result.nodes["out2"].status == "success"


def test_a_result_is_written_with_a_file_that_cannot_be_reached_to_protect(tmp_path, away):
    result = wf.run_workflow(reading(), inputs=loans(tmp_path))
    written = wf.publish_outputs(result, {"out": str(tmp_path / "new.csv")}, protected_paths=[AWAY])
    assert written and (tmp_path / "new.csv").is_file()


def test_a_component_can_name_a_file_that_cannot_be_reached(tmp_path, away):
    file = tmp_path / "saved.json"
    file.write_text(json.dumps({"format": "databroom-pipeline", "version": 2, "datasets": {"b": {"path": AWAY}},
                                "steps": [{"function": "drop_duplicates"}]}), encoding="utf-8")
    assert "nohost" in wf.read_component(file)["pipeline"]["datasets"]["b"]["path"]
