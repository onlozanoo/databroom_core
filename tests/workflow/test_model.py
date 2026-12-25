"""The workflow file (format databroom-workflow v1): validation, round trip and atomic writes."""

import copy
import json
from pathlib import Path

import jsonschema
import pytest

from databroom import workflow as wf
from databroom.core import pipeline_io

FIXTURE = Path(__file__).resolve().parents[1] / "fixtures" / "workflows" / "minimal.json"


@pytest.fixture
def document():
    return json.loads(FIXTURE.read_text(encoding="utf-8"))


def changed(document, change):
    result = copy.deepcopy(document)
    change(result)
    return result


def test_round_trip_keeps_everything(tmp_path, document):
    path = tmp_path / "flow.json"
    wf.save_workflow(wf.parse_workflow(document), path)
    assert wf.load_workflow(path).document == document
    assert "Préstamos" in path.read_text(encoding="utf-8")


def test_the_document_is_copied_on_the_way_in_and_out(document):
    workflow = wf.parse_workflow(document)
    document["definition"]["nodes"].clear()
    workflow.document["name"] = "changed"
    assert len(workflow.nodes) == 2 and workflow.name == "Monthly consolidation"
    workflow.nodes[0]["id"] = "other"
    assert workflow.nodes[0]["id"] == "n_loans"


def test_reading_its_parts(document):
    workflow = wf.parse_workflow(document)
    assert workflow.id == "wf_minimal"
    assert [node["id"] for node in workflow.nodes] == ["n_loans", "n_output"]
    assert workflow.edges[0]["to"] == {"node": "n_output", "port": "input"}
    assert workflow.parameters[0]["type"] == "float"


def test_a_new_workflow_is_valid_and_empty():
    workflow = wf.new_workflow("Sales")
    assert workflow.name == "Sales" and workflow.id.startswith("wf_") and workflow.nodes == []
    assert wf.parse_workflow(workflow.document).document == workflow.document
    assert wf.new_workflow("Sales").id != workflow.id


def test_only_the_definition_is_required():
    document = {"format": "databroom-workflow", "version": 1, "id": "w", "name": "n",
                "definition": {"nodes": [], "edges": []}}
    assert wf.parse_workflow(document).document == document


@pytest.mark.parametrize("change", [
    lambda d: d.pop("format"),
    lambda d: d.update(format="databroom-pipeline"),
    lambda d: d.update(version="1"),
    lambda d: d.update(version=True),
    lambda d: d.update(version=0),
    lambda d: d.update(id=""),
    lambda d: d.update(name="  "),
    lambda d: d.pop("definition"),
    lambda d: d["definition"].update(nodes={}),
    lambda d: d["definition"].pop("edges"),
    lambda d: d["definition"]["nodes"].append("n"),
    lambda d: d["definition"]["nodes"][0].pop("kind"),
    lambda d: d["definition"]["nodes"][0].update(config=[]),
    lambda d: d["definition"]["edges"][0].pop("to"),
    lambda d: d["definition"]["edges"][0]["from"].update(port=3),
    lambda d: d["definition"]["edges"][0].update(order=-1),
    lambda d: d["execution"].update(mode="sometimes"),
    lambda d: d["execution"].update(engine="dask"),
    lambda d: d["presentation"].update(positions=[]),
    lambda d: d["presentation"]["positions"].update(n_loans={"x": "0", "y": 0}),
    lambda d: d["presentation"]["viewport"].update(zoom=0),
])
def test_invalid_documents(document, change):
    with pytest.raises(wf.WorkflowError) as error:
        wf.parse_workflow(changed(document, change))
    assert error.value.code == "invalid_format"


@pytest.mark.parametrize("change", [
    lambda d: d["definition"]["nodes"][1].update(id="n_loans"),
    lambda d: d["definition"]["edges"].append(dict(d["definition"]["edges"][0])),
    lambda d: d["definition"]["parameters"].append(dict(d["definition"]["parameters"][0])),
])
def test_duplicate_ids(document, change):
    with pytest.raises(wf.WorkflowError) as error:
        wf.parse_workflow(changed(document, change))
    assert error.value.code == "duplicate_id"


@pytest.mark.parametrize("parameter", [
    {"id": "p", "type": "float", "default": "1000"},
    {"id": "p", "type": "float", "default": True},
    {"id": "p", "type": "integer", "default": 1.5},
    {"id": "p", "type": "string", "default": 1},
    {"id": "p", "type": "bool", "default": 0},
    {"id": "p", "type": "date", "default": "2026-02-30"},
    {"id": "p", "type": "date", "default": "20260101"},
    {"id": "p", "type": "float", "default": None},
])
def test_a_parameter_default_is_never_coerced(document, parameter):
    with pytest.raises(wf.WorkflowError) as error:
        wf.parse_workflow(changed(document, lambda d: d["definition"].update(parameters=[parameter])))
    assert error.value.code == "incompatible_type"


@pytest.mark.parametrize("parameter", [
    {"id": "p", "type": "float", "default": 1},
    {"id": "p", "type": "integer", "default": 3},
    {"id": "p", "type": "date", "default": "2026-12-22"},
    {"id": "p", "type": "string", "default": None, "nullable": True},
    {"id": "p", "type": "bool"},
])
def test_valid_parameters(document, parameter):
    wf.parse_workflow(changed(document, lambda d: d["definition"].update(parameters=[parameter])))


def test_an_unknown_parameter_type(document):
    with pytest.raises(wf.WorkflowError) as error:
        wf.parse_workflow(changed(document, lambda d: d["definition"]["parameters"][0].update(type="object")))
    assert error.value.code == "incompatible_type"


def test_values_that_are_not_json(document):
    for value in (float("nan"), float("inf"), object()):
        with pytest.raises(wf.WorkflowError) as error:
            wf.parse_workflow(changed(document, lambda d: d["metadata"].update(extra=value)))
        assert error.value.code == "invalid_format"


def nested(levels):
    value = []
    for _ in range(levels - 1):
        value = [value]
    return value


def test_a_document_that_goes_too_deep_is_refused(tmp_path, document):
    wf.parse_workflow(changed(document, lambda d: d["metadata"].update(extra=nested(90))))
    for levels in (100, 700, 50_000):  # the last ones would exhaust what reads them
        with pytest.raises(wf.WorkflowError) as error:
            wf.parse_workflow({**document, "metadata": {"extra": nested(levels)}})
        assert error.value.code == "invalid_format"
    path = tmp_path / "deep.json"
    path.write_text("[" * 100_000, encoding="utf-8")
    with pytest.raises(wf.WorkflowError) as error:
        wf.load_workflow(path)
    assert error.value.code == "invalid_format"
    with pytest.raises(wf.WorkflowError) as error:
        wf.parse_parameters([{"id": "a", "type": "string", "default": nested(50_000)}])
    assert error.value.code == "invalid_format"


def test_a_newer_version_is_refused_and_the_file_left_alone(tmp_path, document):
    path = tmp_path / "newer.json"
    path.write_text(json.dumps({**document, "version": 999}), encoding="utf-8")
    before = path.read_bytes()
    with pytest.raises(wf.WorkflowError) as error:
        wf.load_workflow(path)
    assert error.value.code == "unsupported_version" and path.read_bytes() == before


def test_a_file_that_is_not_json(tmp_path):
    path = tmp_path / "broken.json"
    path.write_text("{", encoding="utf-8")
    with pytest.raises(wf.WorkflowError) as error:
        wf.load_workflow(path)
    assert error.value.code == "invalid_format"


def test_a_missing_file(tmp_path):
    with pytest.raises(FileNotFoundError):
        wf.load_workflow(tmp_path / "none.json")


def test_a_write_that_fails_leaves_the_previous_file(tmp_path, document, monkeypatch):
    path = tmp_path / "flow.json"
    wf.save_workflow(wf.parse_workflow(document), path)
    before = path.read_bytes()

    def fail(*_):
        raise OSError("disk full")

    monkeypatch.setattr("os.replace", fail)
    with pytest.raises(OSError):
        wf.save_workflow(wf.new_workflow("Other"), path)
    assert path.read_bytes() == before and list(tmp_path.iterdir()) == [path]


def test_a_byte_order_mark_is_accepted(tmp_path, document):
    path = tmp_path / "bom.json"
    path.write_text(json.dumps(document), encoding="utf-8-sig")
    assert wf.load_workflow(path).document == document


def test_workflows_and_pipelines_are_not_each_other(tmp_path, document):
    pipeline = pipeline_io.build_document([{"function": "drop_duplicates"}])
    with pytest.raises(wf.WorkflowError):
        wf.parse_workflow(pipeline)
    with pytest.raises(pipeline_io.PipelineFormatError):
        pipeline_io.migrate(document)
    assert pipeline_io.FORMAT_VERSION == 2


def test_the_schema_accepts_what_core_writes(document):
    schema = wf.workflow_schema()
    jsonschema.Draft202012Validator.check_schema(schema)
    jsonschema.validate(document, schema)
    jsonschema.validate(wf.new_workflow("Empty").document, schema)


@pytest.mark.parametrize("change", [
    lambda d: d.update(format="x"),
    lambda d: d.update(version=2),
    lambda d: d["definition"].pop("nodes"),
    lambda d: d["execution"].update(mode="sometimes"),
    lambda d: d["definition"]["nodes"][0].pop("id"),
    lambda d: d["definition"]["parameters"][0].update(type="object"),
])
def test_the_schema_refuses_what_core_refuses(document, change):
    with pytest.raises(jsonschema.ValidationError):
        jsonschema.validate(changed(document, change), wf.workflow_schema())


# -- groups and annotations of the canvas ----------------------------------------------------------------------
BOX = {"position": {"x": 0, "y": 0}, "size": {"width": 320, "height": 200}}


def test_groups_and_annotations_keep_everything(document):
    document["presentation"]["groups"] = [
        {"id": "g_1", "label": "Load", "color": "blue", "collapsed": True, "nodes": ["n_loans"], "annotations": ["a_1"],
         "later": 1, **BOX}]
    document["presentation"]["annotations"] = [
        {"id": "a_1", "type": "note", "text": "Monthly", "color": "amber", **BOX},
        {"id": "a_2", "type": "markdown", "text": "# Sources", **BOX},
        {"id": "a_3", "type": "comment", "node": "n_loans", "text": "Check"},
        {"id": "a_4", "type": "from_a_later_release", "shape": [1]},
    ]
    assert wf.parse_workflow(document).document == document
    jsonschema.validate(document, wf.workflow_schema())


@pytest.mark.parametrize("section, item", [
    ("groups", "g"),
    ("groups", {"label": "no id"}),
    ("groups", {"id": "g", "label": 1}),
    ("groups", {"id": "g", "color": 1}),
    ("groups", {"id": "g", "collapsed": "yes"}),
    ("groups", {"id": "g", "nodes": "n_loans"}),
    ("groups", {"id": "g", "nodes": [1]}),
    ("groups", {"id": "g", "annotations": [None]}),
    ("groups", {"id": "g", "position": {"x": 1}}),
    ("groups", {"id": "g", "size": {"width": 0, "height": 10}}),
    ("annotations", ["a"]),
    ("annotations", {"type": "note"}),
    ("annotations", {"id": "a"}),
    ("annotations", {"id": "a", "type": "note", "text": 5}),
    ("annotations", {"id": "a", "type": "note", "position": [0, 0]}),
    ("annotations", {"id": "a", "type": "note", "size": {"width": 10}}),
    ("annotations", {"id": "a", "type": "comment", "node": 1}),
])
def test_invalid_groups_and_annotations(document, section, item):
    document["presentation"][section] = [item]
    with pytest.raises(wf.WorkflowError) as error:
        wf.parse_workflow(document)
    assert error.value.code == "invalid_format"
    with pytest.raises(jsonschema.ValidationError):
        jsonschema.validate(document, wf.workflow_schema())


@pytest.mark.parametrize("section", ["groups", "annotations"])
def test_two_groups_or_two_annotations_with_one_id(document, section):
    document["presentation"][section] = [{"id": "same", "type": "note"}, {"id": "same", "type": "note"}]
    with pytest.raises(wf.WorkflowError) as error:
        wf.parse_workflow(document)
    assert error.value.code == "duplicate_id"


def test_groups_and_annotations_compute_nothing(document):
    before = wf.semantic_digest(wf.parse_workflow(document))
    document["presentation"]["groups"].append({"id": "g_2", "nodes": ["n_output", "n_loans"], **BOX})
    document["presentation"]["annotations"].append({"id": "a_9", "type": "comment", "node": "n_loans", "text": "x"})
    workflow = wf.parse_workflow(document)
    assert wf.semantic_digest(workflow) == before
    assert wf.check_graph(workflow) == []
