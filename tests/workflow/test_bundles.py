"""A workflow in one file: what goes in it, what stays out and that it gives the same somewhere else."""

import json
import os
import shutil
import zipfile
from pathlib import Path

import pandas as pd
import pytest
from typer.testing import CliRunner

from databroom import workflow as wf
from databroom.cli.main import app
from databroom.core import custom
from databroom.core.snapshots import write_snapshot
from tests.workflow.graphs import edge, flow, operation, output, source
from tests.workflow.graphs_own import DOUBLE, macro, pipeline, subpipeline
from tests.workflow.graphs_own import custom as own
from tests.workflow.runs import chain, files, records, totals

runner = CliRunner()
LARGE = {"function": "filter_rows", "kwargs": {"where": "balance > 100"}}
WITH_CLIENTS = {"function": "join", "kwargs": {"other": "clients", "on": ["client_id"]}}


@pytest.fixture
def here(tmp_path):
    """The folder of who sends the bundle."""
    folder = tmp_path / "home of the sender"
    folder.mkdir()
    return folder


@pytest.fixture
def there(tmp_path):
    """The folder of who gets it. It is made by who takes the bundle out."""
    return tmp_path / "somewhere else" / "loans"


def carried(folder, name, frame):
    """A snapshot in ``folder``, as a pipeline or a history carries it."""
    info = write_snapshot(frame, str(folder / f"{name}.parquet"))
    return {"path": f"{name}.parquet", "file_type": "parquet", "read_options": {}, "sha256": info.sha256}


def clients():
    return pd.DataFrame({"client_id": [10, 20], "segment": ["Retail", "Commercial"]})


def whole(folder):
    """A workflow that reads a file with options and a history that joins a snapshot, runs a pipeline that carries
    another one, a macro and a function, and has a frozen node."""
    (folder / "loans of may.csv").write_text("loan_id;client_id;balance\n1;10;100\n2;20;200\n3;10;300\n",
                                             encoding="utf-8")
    loans = source("s", "loans")
    loans["config"]["definition"] = {"path": "loans of may.csv", "read_options": {"sep": ";"}, "steps": [WITH_CLIENTS],
                                     "datasets": {"clients": carried(folder, "clients", clients())}}
    regions = carried(folder, "regions", pd.DataFrame({"segment": ["Retail", "Commercial"], "region": ["N", "S"]}))
    joined = subpipeline("regions", pipeline(("join", {"other": "regions", "on": ["segment"]}), regions=regions))
    frozen = operation("kept", "drop_duplicates")
    frozen["snapshot"] = {**carried(folder, "kept", clients().assign(note="frozen")), "rows": 2, "columns": 3}
    nodes = [loans, joined, macro("tidy"), own("twice", factor=3), output("out"), frozen, output("out_kept")]
    path = [node["id"] for node in nodes[:5]]
    return flow(nodes, [*(edge(one, other) for one, other in zip(path, path[1:])), edge("s", "kept"),
                        edge("kept", "out_kept")])


def results(workflow, folder):
    with custom.trusted():
        result = wf.run_workflow(workflow, base_dir=folder)
    assert result.status == "success", [node.message for node in result.nodes.values()]
    return {name: records(result.data(name), *result.data(name).columns) for name in result.outputs}


def bundled(workflow, folder, **options):
    return wf.bundle_workflow(workflow, folder / "sent.broomflow", base_dir=folder, **options)


# -- there and back ----------------------------------------------------------------------------------------------

def test_a_workflow_with_all_it_needs_gives_the_same_in_another_folder(here, there):
    workflow = whole(here)
    before = results(workflow, here)
    sent = bundled(workflow, here, data=True, snapshots=True)
    assert not sent.requires
    received = there.parent.parent / "received.broomflow"
    shutil.move(here / "sent.broomflow", received)
    shutil.rmtree(here)  # nothing of the sender is there
    got = wf.extract_bundle(received, there)
    assert results(wf.load_workflow(there / got.main), there) == before
    assert sorted(before) == ["out", "out_kept"] and before["out"][0][2] == 300


def test_the_workflow_that_is_bundled_is_not_changed(here):
    workflow = whole(here)
    before = workflow.document
    bundled(workflow, here, data=True)
    assert workflow.document == before


def test_a_bundle_says_what_it_holds(here):
    sent = bundled(whole(here), here, data=True, snapshots=True, written_by={"databroom_gui": "1.0.2"})
    assert sent == wf.read_bundle(here / "sent.broomflow")
    assert (sent.kind, sent.name, sent.main) == ("workflow", "w", "workflow.json")
    assert sorted((file.role, Path(file.path).parent.as_posix()) for file in sent.files) == [
        ("data", "data"), ("snapshot", "snapshots"), ("snapshot", "snapshots"), ("snapshot", "snapshots"),
        ("workflow", ".")]
    assert "data/loans of may.csv" in [file.path for file in sent.files]
    assert sent.size_bytes == sum(file.bytes for file in sent.files) > 0
    assert sent.written_by["databroom_gui"] == "1.0.2" and sent.created_at
    assert [(item["name"], item["sha256"]) for item in sent.functions] == [("double", custom.digest(DOUBLE))]
    assert [item["name"] for item in sent.packages] == ["databroom", "pandas", "polars"] and sent.python
    assert json.loads(json.dumps(sent.to_dict()))["files"][0]["path"] == "workflow.json"


def test_data_and_snapshots_only_go_when_they_are_asked(here):
    workflow = whole(here)
    assert [file.role for file in bundled(workflow, here).files] == ["workflow"]
    one = bundled(workflow, here, data=True, overwrite=True)
    assert sorted(file.role for file in one.files) == ["data", "workflow"]
    other = bundled(workflow, here, snapshots=True, overwrite=True)
    assert sorted(file.role for file in other.files) == ["snapshot"] * 3 + ["workflow"]


def test_what_stays_out_is_said_without_the_folder_it_was_in(here, there):
    workflow = whole(here)
    sent = bundled(workflow, here)
    assert sorted((item["kind"], item["name"], item["nodes"]) for item in sent.requires) == [
        ("data", "loans", ["s"]), ("snapshot", "clients", ["s"]), ("snapshot", "kept", ["kept"]),
        ("snapshot", "regions", ["regions"])]
    with zipfile.ZipFile(here / "sent.broomflow") as archive:
        text = "".join(archive.read(name).decode("utf-8") for name in archive.namelist())
    assert here.name not in text and os.environ.get("USERNAME", "home of the sender") + "\\" not in text
    # put where it says, the workflow finds it
    before = results(workflow, here)
    wf.extract_bundle(here / "sent.broomflow", there)
    with pytest.raises(wf.WorkflowError):
        wf.run_workflow(wf.load_workflow(there / "workflow.json"), base_dir=there)
    by_hash = {json.loads(json.dumps(item))["sha256"]: item["path"] for item in (
        workflow.nodes[0]["config"]["definition"]["datasets"]["clients"],
        workflow.nodes[1]["config"]["pipeline"]["datasets"]["regions"], workflow.nodes[5]["snapshot"])}
    for item in sent.requires:
        place = there / item["file"]
        place.parent.mkdir(exist_ok=True)
        shutil.copy(here / (by_hash.get(place.stem) or "loans of may.csv"), place)
    assert results(wf.load_workflow(there / "workflow.json"), there) == before


def test_the_files_to_choose_from_are_known_before_writing(here):
    found = wf.workflow_files(whole(here), base_dir=here)
    assert [(item["role"], item["name"], item["nodes"], item["needed"], item["refused"]) for item in found] == [
        ("data", "loans", ["s"], True, None), ("snapshot", "clients", ["s"], True, None),
        ("snapshot", "regions", ["regions"], True, None), ("snapshot", "kept", ["kept"], True, None)]
    assert found[0]["bytes"] == (here / "loans of may.csv").stat().st_size
    assert Path(found[0]["path"]) == Path(os.path.realpath(here / "loans of may.csv"))


# -- its data ----------------------------------------------------------------------------------------------------

def test_the_inputs_of_a_run_can_go_in_it(here, there):
    inputs = files(here)
    before = wf.run_workflow(totals(), inputs=inputs)
    sent = bundled(totals(), here, inputs=inputs, data=True)
    assert not sent.requires
    wf.extract_bundle(sent.source, there)
    after = wf.run_workflow(wf.load_workflow(there / "workflow.json"), base_dir=there)
    assert records(after.data("out_totals"), "segment", "total") == records(
        before.data("out_totals"), "segment", "total")


def test_an_input_keeps_the_history_of_its_source_as_far_as_it_goes(here, there):
    workflow = whole(here).document
    node = workflow["definition"]["nodes"][0]
    node["config"]["definition"]["steps"] = [{**WITH_CLIENTS, "id": "one"}, {**LARGE, "id": "two"}]
    node["config"]["state"] = {"step": "one"}
    (here / "june.csv").write_text("loan_id,client_id,balance\n9,10,50\n", encoding="utf-8")
    sent = bundled(wf.parse_workflow(workflow), here, inputs={"loans": here / "june.csv"}, data=True, snapshots=True)
    wf.extract_bundle(sent.source, there)
    assert results(wf.load_workflow(there / "workflow.json"), there)["out"] == [(9, 10, 150, "Retail", "N")]


@pytest.mark.parametrize("inputs", [{"nope": "loans.csv"}, {"loans": pd.DataFrame({"a": [1]})}])
def test_an_input_that_cannot_go_in_it_is_refused(here, inputs):
    files(here)
    with pytest.raises(wf.WorkflowError) as error:
        bundled(chain(), here, inputs=inputs, data=True)
    assert error.value.code == "invalid_request" and not (here / "sent.broomflow").exists()


def test_two_files_with_the_same_name_both_go_and_one_file_goes_once(here, there):
    nodes = []
    for number, folder in enumerate(["a", "b", "a"]):
        (here / folder).mkdir(exist_ok=True)
        (here / folder / "Data.csv").write_text(f"x\n{folder}\n", encoding="utf-8")
        nodes.append(source(f"s{number}"))
        nodes[-1]["config"]["definition"] = f"{folder}/{'Data' if folder == 'a' else 'data'}.csv"
    (here / "b" / "Data.csv").rename(here / "b" / "data.csv")
    workflow = flow([*nodes, *(output(f"o{number}") for number in range(3))],
                    [edge(f"s{number}", f"o{number}") for number in range(3)])
    sent = bundled(workflow, here, data=True)
    assert [file.path for file in sent.files] == ["workflow.json", "data/Data.csv", "data/data (2).csv"]
    wf.extract_bundle(sent.source, there)
    assert results(wf.load_workflow(there / "workflow.json"), there) == {
        "o0": [("a",)], "o1": [("b",)], "o2": [("a",)]}


def test_a_file_that_is_not_there_is_asked_to_who_opens_it(here):
    workflow = whole(here)
    (here / "loans of may.csv").unlink()
    sent = bundled(workflow, here, data=True, snapshots=True)
    assert sent.requires == ({"kind": "data", "name": "loans", "file": "data/loans of may.csv", "nodes": ["s"]},)
    assert wf.workflow_files(workflow, base_dir=here)[0]["refused"] == "missing"


def test_a_pickle_never_goes_in_one(here):
    pd.DataFrame({"a": [1]}).to_pickle(here / "table.pkl")
    workflow = chain().document
    workflow["definition"]["nodes"][0]["config"]["definition"] = {"path": "table.pkl"}
    workflow = wf.parse_workflow(workflow)
    sent = bundled(workflow, here, data=True)
    assert [file.role for file in sent.files] == ["workflow"]
    assert [item["file"] for item in sent.requires] == ["data/table.pkl"]
    assert wf.workflow_files(workflow, base_dir=here)[0]["refused"] == "pickle"


def test_a_snapshot_that_was_changed_is_not_sent_as_if_it_were_the_same(here):
    workflow = whole(here)
    write_snapshot(clients().head(1), str(here / "kept.parquet"))
    with pytest.raises(wf.WorkflowError) as error:
        bundled(workflow, here, snapshots=True)
    assert error.value.code == "changed" and sorted(path.name for path in here.iterdir()) == [
        "clients.parquet", "kept.parquet", "loans of may.csv", "regions.parquet"]


def test_a_frozen_node_does_not_need_what_it_was_made_from(here):
    document = chain().document
    node = document["definition"]["nodes"][0]
    node["config"]["definition"] = {"path": "gone.csv"}
    node["snapshot"] = {**carried(here, "kept", clients()), "rows": 2, "columns": 2}
    sent = bundled(wf.parse_workflow(document), here, data=True, snapshots=True)
    assert not sent.requires


# -- what it follows and asks for ----------------------------------------------------------------------------------

def test_a_live_component_is_pinned_when_its_version_is_given_and_asked_for_when_it_is_not(here, there):
    version = {"pipeline": pipeline(("filter_rows", {"where": "balance > 100"}))}
    workflow = wf.use_component(chain(subpipeline("n", version["pipeline"])), "n", version, component_id="pl_1",
                                mode="live", name="Large loans")
    inputs = files(here)
    sent = bundled(workflow, here, inputs={"loans": inputs["loans"]}, data=True)
    assert sent.requires == ({"kind": "component", "name": "Large loans", "id": "pl_1", "nodes": ["n"]},)
    sent = bundled(workflow, here, inputs={"loans": inputs["loans"]}, data=True, components={"pl_1": version},
                   overwrite=True)
    assert not sent.requires
    wf.extract_bundle(sent.source, there)
    got = wf.load_workflow(there / "workflow.json")
    assert got.nodes[1]["component"] == {"id": "pl_1", "name": "Large loans", "mode": "pinned",
                                         "digest": wf.component_digest(version)}
    assert len(results(got, there)["out"]) == 2


def test_a_parameter_without_a_value_is_asked_for(here):
    node = operation("n", "remove_n_rows", n=1)
    node["bindings"] = {"n": {"parameter": "rows"}}
    document = chain(node).document
    document["definition"]["parameters"] = [{"id": "rows", "type": "integer"}]
    sent = bundled(wf.parse_workflow(document), here)
    assert {"kind": "parameter", "name": "rows", "type": "integer", "nodes": []} in sent.requires
    # the source says nothing of its data either
    assert {"kind": "data", "name": "loans", "file": None, "nodes": ["s"]} in sent.requires


def test_the_packages_that_code_imports_are_listed_without_running_it():
    code = "import os, numpy as np\nfrom scipy.stats import norm\nimport not_a_package.inner\nraise SystemExit(3)\n"
    found = {item["module"]: item for item in wf.used_packages([code, "def broken(:"])}
    assert sorted(found) == ["databroom", "not_a_package", "numpy", "pandas", "polars", "scipy"]
    assert found["not_a_package"]["version"] is None and found["numpy"]["version"]


def test_a_bundle_says_which_packages_are_not_here(here):
    text = "import pandas as pd\nimport not_a_package\n\ndef f(df: pd.DataFrame) -> pd.DataFrame:\n    return df\n"
    sent = bundled(chain(own("n", text, "f")), here)
    assert [item["name"] for item in sent.missing_packages()] == ["not_a_package"]


def test_functions_are_found_wherever_a_workflow_keeps_them(here):
    def called(name):
        return f"import pandas as pd\n\ndef {name}(df: pd.DataFrame) -> pd.DataFrame:\n    return df\n"

    def step(name):
        return {"function": "custom_function", "kwargs": {"name": name, "source": called(name)}}

    first = source("s", "loans")
    first["config"]["definition"] = {"path": "loans.csv", "steps": [step("in_history")]}
    inside = {"format": "databroom-pipeline", "version": 2, "datasets": {}, "steps": [step("in_pipeline")]}
    workflow = flow([first, subpipeline("p", inside), own("n", called("in_node"), "in_node"), output("out")],
                    [edge("s", "p"), edge("p", "n"), edge("n", "out")])
    assert [item["name"] for item in bundled(workflow, here).functions] == ["in_history", "in_pipeline", "in_node"]


# -- files ---------------------------------------------------------------------------------------------------------

def test_a_bundle_only_takes_the_place_of_another_one_when_it_is_asked(here):
    bundled(chain(), here)
    before = (here / "sent.broomflow").read_bytes()
    with pytest.raises(wf.WorkflowError) as error:
        bundled(totals(), here)
    assert error.value.code == "file_exists" and (here / "sent.broomflow").read_bytes() == before
    assert len(bundled(totals(), here, overwrite=True).requires) == 2


@pytest.mark.parametrize("name", ["flow.zip", "no folder/flow.broomflow"])
def test_a_bundle_goes_to_a_file_of_its_type_in_a_folder_that_exists(here, name):
    with pytest.raises(wf.WorkflowError) as error:
        wf.bundle_workflow(chain(), here / name)
    assert error.value.code == "invalid_target"


def test_a_bundle_never_takes_the_place_of_what_goes_in_it(here):
    (here / "flow.broomflow").write_text("a,b\n1,2\n", encoding="utf-8")
    with pytest.raises(wf.WorkflowError) as error:
        wf.bundle_workflow(chain(), here / "flow.broomflow", overwrite=True, data=True, inputs={
            "loans": {"path": str(here / "flow.broomflow"), "file_type": "csv"}})
    assert error.value.code == "protected_path"


def test_it_is_only_taken_out_to_a_new_folder_or_an_empty_one(here, there):
    sent = bundled(chain(), here)
    there.mkdir(parents=True)
    wf.extract_bundle(sent.source, there)
    (there / "workflow.json").write_text("mine", encoding="utf-8")
    with pytest.raises(wf.WorkflowError) as error:
        wf.extract_bundle(sent.source, there)
    assert error.value.code == "file_exists" and (there / "workflow.json").read_text(encoding="utf-8") == "mine"


@pytest.mark.parametrize("stage", ["writing", "taking out"])
def test_giving_it_up_leaves_nothing(here, there, stage):
    inputs = files(here)
    asked = []

    def cancel():
        asked.append(1)
        return len(asked) > 1

    options = {"inputs": {"loans": inputs["loans"]}, "data": True}
    if stage == "taking out":
        bundled(chain(), here, **options)
    with pytest.raises(wf.WorkflowError) as error:
        if stage == "writing":
            bundled(chain(), here, cancel=cancel, **options)
        else:
            wf.extract_bundle(here / "sent.broomflow", there, cancel=cancel)
    assert error.value.code == "cancelled" and not there.parent.exists()
    assert sorted(path.name for path in here.iterdir()) == sorted(
        ["clients.csv", "loans.csv", *(["sent.broomflow"] if stage == "taking out" else [])])


def test_data_that_would_look_like_a_trap_is_sent_without_compressing_it(here, there, monkeypatch):
    monkeypatch.setattr("databroom.workflow.archive.SMALL_BYTES", 1000)
    monkeypatch.setattr("databroom.workflow.archive.MAX_RATIO", 50)
    (here / "zeros.csv").write_text("a\n" + "0\n" * 500_000, encoding="utf-8")
    sent = bundled(chain(), here, inputs={"loans": here / "zeros.csv"}, data=True)
    assert (here / "sent.broomflow").stat().st_size > 1_000_000
    wf.extract_bundle(sent.source, there)
    assert (there / "data" / "zeros.csv").read_bytes() == (here / "zeros.csv").read_bytes()


@pytest.mark.parametrize("name, inside", [
    ("loans.csv", "data/loans.csv"), ("CON.csv", "data/_CON.csv"), ("a:b?.csv", "data/a_b_.csv"),
    (".hidden", "data/hidden"), ("  x .csv", "data/x.csv"), ("...", "data/file"), ("Ñandú 日本.csv", "data/Ñandú 日本.csv"),
    ("y" * 300 + ".csv", f"data/{'y' * 100}.csv"), ("Taken.CSV", "data/Taken (2).CSV"), ("a/b.csv", "data/a_b.csv"),
])
def test_a_file_gets_a_name_that_is_right_on_every_system(here, name, inside):
    assert wf.bundle_path("data", name, ["data/taken.csv"]) == inside
    item = wf.BundleItem(inside, "data", b"x")
    assert wf.write_bundle(here / "x.broomflow", [item], kind="other", name="x", main=inside).files[0].path == inside


def test_a_bundle_of_something_else_can_be_written_and_read(here, there):
    items = [wf.BundleItem("project.json", "project", b"{}"), wf.BundleItem("data/a.csv", "data", b"a\n1\n")]
    wf.write_bundle(here / "p.broomflow", items, kind="project", name="Mine", main="project.json",
                    requires=[{"kind": "data", "name": "b"}])
    got = wf.extract_bundle(here / "p.broomflow", there)
    assert got.requires == ({"kind": "data", "name": "b"},) and got.read("data/a.csv") == b"a\n1\n"
    assert (there / "data" / "a.csv").read_bytes() == b"a\n1\n"
    with pytest.raises(wf.WorkflowError) as error:
        wf.bundled_workflow(got)
    assert error.value.code == "invalid_request"


# -- the command line --------------------------------------------------------------------------------------------

def command(*args, code=0):
    done = runner.invoke(app, ["workflow", *map(str, args)])
    assert done.exit_code == code, done.output
    return " ".join(done.output.split())


def test_from_the_command_line(here, there):
    inputs = files(here)
    wf.save_workflow(chain(own("n")), here / "flow.json")
    sent = here / "flow.broomflow"
    text = command("bundle", here / "flow.json", "-o", sent)
    assert "the data 'loans' (--input loans=PATH)" in text
    text = command("bundle", here / "flow.json", "-o", sent, "-i", f"loans={inputs['loans']}", "--data", "--overwrite")
    assert "data/loans.csv" in text and "It does not have" not in text
    assert "--trust-code: double" in command("inspect", sent)
    assert "workflow.json" in command("extract", sent, there)
    command("run", there / "workflow.json", "-o", f"out={there / 'out.csv'}", code=1)  # its code was not allowed
    command("run", there / "workflow.json", "-o", f"out={there / 'out.csv'}", "--trust-code")
    assert pd.read_csv(there / "out.csv")["balance"].tolist() == [200, 400, 600]
    assert "file_exists" in command("extract", sent, there, code=1)
    assert "databroom workflow extract" in command("run", sent, code=1)
    assert "not_a_bundle" in command("inspect", inputs["loans"], code=1)
    assert command("inspect", here / "nothing.broomflow", code=1).startswith("Error")


def test_a_project_is_not_taken_out_from_the_command_line(here, there):
    wf.write_bundle(here / "p.broomflow", [wf.BundleItem("project.json", "project", b"{}")], kind="project",
                    name="Mine", main="project.json")
    assert "Mine (project)" in command("inspect", here / "p.broomflow")
    command("extract", here / "p.broomflow", there, code=1)
    assert not there.exists()


# -- the files a workflow names ----------------------------------------------------------------------------------

def test_every_file_a_workflow_names_can_be_checked_and_changed(here):
    document = whole(here).document
    found = wf.named_files(document)
    assert [(item.role, item.name, item.node, item.needed) for item in found] == [
        ("data", "loans", "s", True), ("snapshot", "clients", "s", True), ("snapshot", "regions", "regions", True),
        ("snapshot", "kept", "kept", True)]
    for item in found:
        item.entry["path"] = f"moved/{item.entry['path']}"
    assert {item.entry["path"].split("/")[0] for item in wf.named_files(wf.parse_workflow(document).document)} == {
        "moved"}


def test_a_file_named_by_a_text_alone_is_found_too(here):
    loans = source("s", "loans")
    loans["config"]["definition"] = "loans.csv"
    document = flow([loans, output("out")], [edge("s", "out")]).document
    [found] = wf.named_files(document)
    found.entry["path"] = "other.csv"
    assert document["definition"]["nodes"][0]["config"]["definition"] == {"path": "other.csv"}


def test_what_a_frozen_node_would_read_is_not_needed(here):
    loans = source("s", "loans")
    loans["config"]["definition"] = {"path": "loans.csv"}
    loans["snapshot"] = {"path": "kept.parquet", "sha256": "0" * 64}
    found = wf.named_files(flow([loans, output("out")], [edge("s", "out")]).document)
    assert [(item.role, item.needed) for item in found] == [("snapshot", True), ("data", False)]


@pytest.mark.parametrize("name", ["../x.csv", "/x.csv", "C:/x.csv", "a\\b.csv", "//server/x.csv", ".hidden/x.csv",
                                  "nul", ""])
def test_a_name_that_leads_out_of_a_folder_has_a_problem(name):
    assert wf.name_problem(name) and wf.name_problem("data/loans.csv") is None
