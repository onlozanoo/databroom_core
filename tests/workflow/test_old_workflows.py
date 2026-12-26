"""Workflows and bundles saved by every version from 1.0.2 on are still read, and give what they gave
(docs/compatibility.md).

Each folder of tests/fixtures/workflows/ was written by that version (tools/workflow_fixtures.py): its workflows, a
bundle and, in ``expected/``, the tables and the rest of what each run gave with pandas and with polars.
"""

import json
from pathlib import Path

import pandas as pd
import pytest

from databroom import workflow as wf
from databroom.core import custom
from databroom.workflow import registry
from tests.old_files import comparable, through_parquet

FIXTURES = Path(__file__).resolve().parents[1] / "fixtures" / "workflows"
VERSIONS = ["1.0.2"]
ENGINES = ["pandas", "polars"]


def _reports():
    for info in sorted(FIXTURES.glob("*/info.json")):
        yield info.parent, json.loads(info.read_text(encoding="utf-8"))


def _runs():
    for folder, report in _reports():
        for name, item in report["workflows"].items():
            for run, parameters in item["runs"].items():
                yield pytest.param(folder, name, run, parameters, item["components"], id=f"{folder.name}-{run}")


def _bundles():
    for folder, report in _reports():
        for file, name in report["bundles"].items():
            yield pytest.param(folder, file, name, id=f"{folder.name}-{file}")


def _said(result, wanted):
    """What a run says besides its tables, for what the older version said of it."""
    nodes = result.nodes
    collections = {}
    for place in wanted["collections"]:
        node_id, port = place.split(".", 1)
        found = result.collection(node_id, port)
        collections[place] = {"as": type(found).__name__, "items": [list(pair) for pair in found.items()]
                              if isinstance(found, dict) else list(found)}
    return {"status": result.status, "nodes": {node_id: nodes[node_id].status for node_id in wanted["nodes"]},
            "decisions": {node_id: nodes[node_id].decision for node_id in wanted["decisions"]},
            "values": {node_id: nodes[node_id].value for node_id in wanted["values"]},
            "shown": {node_id: [turn["shown"][0]["text"] for turn in nodes[node_id].rounds["ran"] if turn.get("shown")]
                      for node_id in wanted["shown"]},
            "collections": collections}


def _gives_the_same(result, folder, run, engine):
    wanted = json.loads((folder / "expected" / f"{run}.{engine}.json").read_text(encoding="utf-8"))
    assert _said(result, wanted) == wanted
    tables = {path.name.split(".")[2]: path for path in (folder / "expected").glob(f"{run}.{engine}.*.parquet")}
    assert tables and set(result.outputs) == set(tables)
    for node_id, path in tables.items():
        found = result.data(node_id)
        found = through_parquet(found if isinstance(found, pd.DataFrame) else found.to_pandas())
        pd.testing.assert_frame_equal(comparable(found), comparable(pd.read_parquet(path)))


def test_every_version_left_its_workflows():
    reports = dict(_reports())
    assert sorted(folder.name for folder in reports) == VERSIONS
    for folder, report in reports.items():
        assert report["databroom"] == folder.name
        assert set(report["workflows"]) >= {"monthly", "decisions", "loops", "reuse"} and report["bundles"]


def test_the_workflows_have_every_kind_of_node():
    """One that is added goes in tools/workflow_fixtures.py, so that the next versions keep reading it."""
    kinds = set()
    for folder, report in _reports():
        for name in report["workflows"]:
            nodes = json.loads((folder / f"{name}.json").read_text(encoding="utf-8"))["definition"]["nodes"]
            kinds |= {node["kind"] for node in nodes}
            kinds |= {inner["kind"] for node in nodes for inner in node["config"].get("body", {}).get("nodes", [])}
    assert kinds == set(registry.NODE_TYPES)


@pytest.mark.parametrize("engine", ENGINES)
@pytest.mark.parametrize("folder,name,run,parameters,components", list(_runs()))
def test_an_old_workflow_gives_the_same(folder, name, run, parameters, components, engine):
    with custom.trusted():
        result = wf.run_workflow(wf.load_workflow(folder / f"{name}.json"), base_dir=folder, engine=engine,
                                 components={key: wf.read_component(folder / path) for key, path in components.items()},
                                 parameters=parameters)
    _gives_the_same(result, folder, run, engine)


@pytest.mark.parametrize("folder,name", sorted({(case.values[0], case.values[1]) for case in _runs()}),
                         ids=lambda value: getattr(value, "name", value))
def test_an_old_workflow_is_written_again_as_it_was(tmp_path, folder, name):
    """With what is drawn, its preferences and what this version does not know."""
    wf.save_workflow(wf.load_workflow(folder / f"{name}.json"), tmp_path / "again.json")
    again, before = (json.loads(path.read_text(encoding="utf-8")) for path in (tmp_path / "again.json",
                                                                              folder / f"{name}.json"))
    assert again == before and before["of_someone_else"] == {"kept": True}


@pytest.mark.parametrize("engine", ENGINES)
@pytest.mark.parametrize("folder,file,name", list(_bundles()))
def test_an_old_bundle_is_opened_and_gives_the_same(tmp_path, folder, file, name, engine):
    bundle = wf.extract_bundle(folder / file, tmp_path / "opened")
    assert not bundle.requires and [item["name"] for item in bundle.functions] == ["times"]
    with custom.trusted():
        result = wf.run_workflow(wf.load_workflow(tmp_path / "opened" / bundle.main), base_dir=tmp_path / "opened",
                                 engine=engine)
    _gives_the_same(result, folder, name, engine)
