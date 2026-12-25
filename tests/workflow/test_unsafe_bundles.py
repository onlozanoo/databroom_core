"""Bundles that are damaged, or made to do harm: refused whole, without writing anything."""

import hashlib
import json
import random
import stat
import struct
import zipfile

import pytest

from databroom import workflow as wf
from databroom.workflow import archive
from tests.workflow.graphs import operation
from tests.workflow.graphs_own import pipeline, subpipeline
from tests.workflow.runs import chain, files

DATA = b"loan_id,client_id,balance\n1,10,100\n"


def reading(path=None, **definition):
    """A workflow whose source says that it reads ``path``."""
    document = chain().document
    if path is not None:
        document["definition"]["nodes"][0]["config"]["definition"] = {"path": path, **definition}
    return document


def text(document):
    return json.dumps(document).encode("utf-8")


def entry(name, **about):
    found = zipfile.ZipInfo("placeholder")
    found.filename = name  # as it is, without what zipfile does to it
    for key, value in about.items():
        setattr(found, key, value)
    return found


def craft(path, extra=(), document=None, listed=None, **manifest):
    """A bundle written by hand: a workflow and ``extra``, ``(name or ZipInfo, content)``. ``listed``: the files of its
    manifest, in place of those there are."""
    contents = [("workflow.json", text(document or reading())), *extra]
    names = [(name if isinstance(name, str) else name.filename, content) for name, content in contents]
    about = {"format": "databroom-bundle", "version": 1, "kind": "workflow", "name": "w", "main": "workflow.json",
             "files": [{"path": name, "role": "data", "bytes": len(content),
                        "sha256": hashlib.sha256(content).hexdigest()} for name, content in names]
             if listed is None else listed, **manifest}
    with zipfile.ZipFile(path, "w", zipfile.ZIP_DEFLATED) as made:
        for name, content in [*contents, ("manifest.json", text(about))]:
            made.writestr(name, content)
    return path


def refused(path, code, tmp_path):
    """It is refused when it is looked at and when it is taken out, and nothing is written."""
    before = sorted(tmp_path.rglob("*"))
    for use in (wf.read_bundle, lambda file: wf.extract_bundle(file, tmp_path / "out" / "bundle")):
        with pytest.raises(wf.WorkflowError) as error:
            use(path)
        assert error.value.code == code, error.value
    assert sorted(tmp_path.rglob("*")) == before
    return str(error.value)


@pytest.mark.parametrize("name", [
    "../evil.csv", "data/../../evil.csv", "/evil.csv", "//server/share/evil.csv", "C:/evil.csv", "C:evil.csv",
    "..\\evil.csv", "data\\evil.csv", "\\\\server\\share\\evil.csv", "data/./evil.csv", "data//evil.csv",
    ".databroom/recovery.json", "data/.hidden", "NUL", "data/aux.csv", "data/COM1", "data/evil.csv ", "data/evil.csv.",
    " /evil.csv", "data/evil.csv:stream", "data/ev\x01il.csv", "data/what?.csv", "x" * 300, "data/evil\x00.csv",
])
def test_a_name_that_could_end_up_somewhere_else_is_refused(tmp_path, name):
    refused(craft(tmp_path / "x.broomflow", [(entry(name), DATA)]), "unsafe_bundle", tmp_path)


@pytest.mark.parametrize("names", [("data/a.csv", "DATA/A.csv"), ("data/\u00e9.csv", "data/e\u0301.csv"),
                                   ("data/a", "data/a/b.csv"), ("Workflow.JSON",), ("MANIFEST.json",)])
def test_names_that_are_the_same_on_a_disk_are_refused(tmp_path, names):
    refused(craft(tmp_path / "x.broomflow", [(name, DATA) for name in names]), "unsafe_bundle", tmp_path)


@pytest.mark.filterwarnings("ignore:Duplicate name")
def test_two_files_with_one_name_are_refused(tmp_path):
    twice = [("data/a.csv", DATA), ("data/a.csv", b"other")]
    refused(craft(tmp_path / "x.broomflow", twice), "unsafe_bundle", tmp_path)
    once = [{"path": name, "role": "data", "bytes": len(content), "sha256": hashlib.sha256(content).hexdigest()}
            for name, content in (("workflow.json", text(reading())), twice[1])]
    refused(craft(tmp_path / "x.broomflow", twice, listed=once), "unsafe_bundle", tmp_path)


@pytest.mark.parametrize("found", [
    entry("data/link", external_attr=(stat.S_IFLNK | 0o777) << 16),
    entry("data/pipe", external_attr=(stat.S_IFIFO | 0o666) << 16),
    entry("data/folder/"),
    entry("data/other.csv", compress_type=zipfile.ZIP_BZIP2),
])
def test_what_is_not_a_plain_file_is_refused(tmp_path, found):
    refused(craft(tmp_path / "x.broomflow", [(found, b"/etc/passwd")]), "unsafe_bundle", tmp_path)


def patched(path, name, offset, form, value):
    """The bundle with a field of the central directory of the ZIP changed, for the file ``name``."""
    content = bytearray(path.read_bytes())
    at = content.rindex(name.encode("utf-8")) - 46
    assert content[at:at + 4] == b"PK\x01\x02"
    struct.pack_into(form, content, at + offset, value)
    path.write_bytes(content)
    return path


def test_an_encrypted_file_is_refused(tmp_path):
    path = craft(tmp_path / "x.broomflow", [("data/a.csv", DATA)])
    refused(patched(path, "data/a.csv", 8, "<H", 1), "unsafe_bundle", tmp_path)


def test_a_file_that_nobody_listed_is_refused(tmp_path):
    good = {"path": "workflow.json", "role": "workflow", "bytes": len(text(reading())),
            "sha256": hashlib.sha256(text(reading())).hexdigest()}
    path = craft(tmp_path / "x.broomflow", [("data/a.csv", DATA)], listed=[good])
    assert "data/a.csv" in refused(path, "unsafe_bundle", tmp_path)
    path = craft(tmp_path / "y.broomflow", listed=[good, {**good, "path": "data/lost.csv"}])
    assert "data/lost.csv" in refused(path, "invalid_bundle", tmp_path)


# -- bombs ---------------------------------------------------------------------------------------------------------

def test_a_file_that_unpacks_to_far_more_than_it_takes_is_refused(tmp_path, monkeypatch):
    monkeypatch.setattr(archive, "SMALL_BYTES", 1_000_000)
    path = craft(tmp_path / "x.broomflow", [("data/zeros.csv", b"0" * 5_000_000)])
    assert path.stat().st_size < 10_000
    assert "5,000" in refused(path, "unsafe_bundle", tmp_path)


def test_a_size_that_is_not_true_does_not_get_more_written(tmp_path):
    big = b"0" * 5_000_000
    lie = [{"path": name, "role": "data", "bytes": size, "sha256": hashlib.sha256(content).hexdigest()}
           for name, size, content in (("workflow.json", len(text(reading())), text(reading())),
                                       ("data/zeros.csv", 100, big))]
    path = craft(tmp_path / "x.broomflow", [("data/zeros.csv", big)], listed=lie)
    refused(path, "invalid_bundle", tmp_path)  # the ZIP says another size than the manifest
    patched(path, "data/zeros.csv", 24, "<I", 100)  # now both lie
    wf.read_bundle(path)
    with pytest.raises(wf.WorkflowError) as error:
        wf.extract_bundle(path, tmp_path / "out")
    assert error.value.code == "invalid_bundle" and not (tmp_path / "out").exists()


def test_too_many_files_or_a_huge_manifest_are_refused(tmp_path, monkeypatch):
    path = craft(tmp_path / "x.broomflow", [(f"data/{number}.csv", b"") for number in range(20)])
    monkeypatch.setattr(archive, "MAX_FILES", 10)
    refused(path, "unsafe_bundle", tmp_path)
    monkeypatch.setattr(archive, "MAX_FILES", 100)
    monkeypatch.setattr(archive, "MAX_MANIFEST_BYTES", 100)
    refused(path, "unsafe_bundle", tmp_path)


def test_one_that_does_not_fit_in_the_disk_is_not_begun(tmp_path, monkeypatch):
    path = craft(tmp_path / "x.broomflow", [("data/a.csv", DATA)])
    monkeypatch.setattr(archive.shutil, "disk_usage", lambda folder: type("Usage", (), {"free": 10}))
    with pytest.raises(OSError, match="no room"):
        wf.extract_bundle(path, tmp_path / "out")
    assert not (tmp_path / "out").exists()


# -- damage --------------------------------------------------------------------------------------------------------

def test_a_file_that_is_not_the_one_listed_is_refused_and_leaves_nothing(tmp_path):
    good, bad = (hashlib.sha256(content).hexdigest() for content in (text(reading()), b"another"))
    listed = [{"path": "workflow.json", "role": "workflow", "bytes": len(text(reading())), "sha256": good},
              {"path": "data/a.csv", "role": "data", "bytes": len(DATA), "sha256": bad}]
    path = craft(tmp_path / "x.broomflow", [("data/a.csv", DATA)], listed=listed)
    (tmp_path / "out").mkdir()  # it stays, empty
    with pytest.raises(wf.WorkflowError) as error:
        wf.extract_bundle(path, tmp_path / "out")
    assert error.value.code == "invalid_bundle" and list((tmp_path / "out").iterdir()) == []


def test_any_damage_is_told_or_changes_nothing(tmp_path):
    inputs = files(tmp_path)
    sent = wf.bundle_workflow(chain(operation("n")), tmp_path / "x.broomflow", inputs={"loans": inputs["loans"]},
                              data=True)
    content = (tmp_path / "x.broomflow").read_bytes()
    chance, outcomes = random.Random(17), set()
    for number in range(400):
        changed = bytearray(content)
        if number % 4 == 0:
            del changed[chance.randrange(len(changed)):]
        else:
            for _ in range(chance.choice([1, 1, 3])):
                changed[chance.randrange(len(changed))] = chance.randrange(256)
        path, out = tmp_path / "y.broomflow", tmp_path / f"out{number}"
        path.write_bytes(changed)
        try:
            wf.extract_bundle(path, out)
        except wf.WorkflowError as exc:
            outcomes.add(exc.code)
            assert not out.exists()
        else:  # it was in something that says nothing, such as the time of a file
            assert (out / "data" / "loans.csv").read_text(encoding="utf-8") == (tmp_path / "loans.csv").read_text(
                encoding="utf-8")
            assert hashlib.sha256((out / "workflow.json").read_bytes()).hexdigest() == sent.files[0].sha256
    assert {"not_a_bundle", "invalid_bundle"} <= outcomes


@pytest.mark.parametrize("manifest, code", [
    ({"version": 2}, "unsupported_version"), ({"version": "1"}, "invalid_bundle"), ({"version": 0}, "invalid_bundle"),
    ({"version": True}, "invalid_bundle"), ({"format": "databroom-workflow"}, "not_a_bundle"),
    ({"kind": ""}, "invalid_bundle"), ({"name": 3}, "invalid_bundle"), ({"main": "nope.json"}, "invalid_bundle"),
    ({"main": None}, "invalid_bundle"), ({"files": {}}, "invalid_bundle"), ({"files": [1]}, "invalid_bundle"),
    ({"files": [{"path": "workflow.json", "role": "x", "bytes": -1, "sha256": "0" * 64}]}, "invalid_bundle"),
    ({"files": [{"path": "workflow.json", "role": "x", "bytes": 1, "sha256": "zz"}]}, "invalid_bundle"),
    ({"requires": "clients"}, "invalid_bundle"), ({"functions": [{"sha256": "x"}]}, "invalid_bundle"),
])
def test_a_wrong_manifest_is_told(tmp_path, manifest, code):
    refused(craft(tmp_path / "x.broomflow", **manifest), code, tmp_path)


@pytest.mark.parametrize("content", [b"", b"a,b\n1,2\n", b"PK\x03\x04 and nothing else", b"PK\x05\x06" + b"\0" * 18],
                         ids=["empty", "a table", "cut", "an empty ZIP"])
def test_what_is_not_a_bundle_is_told(tmp_path, content):
    (tmp_path / "x.broomflow").write_bytes(content)
    refused(tmp_path / "x.broomflow", "not_a_bundle", tmp_path)


@pytest.mark.parametrize("content, code", [(b"\xff\xfe", "invalid_bundle"), (b"[1]", "not_a_bundle"),
                                           (b"[" * 100_000, "invalid_bundle"), (b"{", "invalid_bundle")],
                         ids=["no text", "a list", "too deep", "cut"])
def test_a_manifest_that_cannot_be_read_is_told(tmp_path, content, code):
    with zipfile.ZipFile(tmp_path / "x.broomflow", "w") as made:
        made.writestr("manifest.json", content)
    refused(tmp_path / "x.broomflow", code, tmp_path)


# -- the workflow inside -------------------------------------------------------------------------------------------

@pytest.mark.parametrize("path", [
    "/etc/passwd", "C:\\Users\\someone\\secret.csv", "C:/Users/someone/secret.csv", "\\\\server\\share\\x.csv",
    "//server/share/x.csv", "../secret.csv", "data/../../secret.csv", "file:///etc/passwd", "~/.ssh/config",
    "https://example.com/x.csv", "",
])
def test_a_workflow_that_reads_what_is_not_its_own_is_refused(tmp_path, path):
    refused(craft(tmp_path / "x.broomflow", document=reading(path)), "unsafe_bundle", tmp_path)
    document = chain().document
    document["definition"]["nodes"][0]["config"]["definition"] = path or "."
    refused(craft(tmp_path / "x.broomflow", document=document), "unsafe_bundle", tmp_path)
    refused(craft(tmp_path / "x.broomflow", document=reading("data/a.csv", datasets={"b": {"path": path}})),
            "unsafe_bundle", tmp_path)
    document = chain(operation("n")).document
    document["definition"]["nodes"][1]["snapshot"] = {"path": path or "..", "sha256": "0" * 64}
    refused(craft(tmp_path / "x.broomflow", document=document), "unsafe_bundle", tmp_path)
    document = chain(subpipeline("p", pipeline(b={"path": path, "sha256": "0" * 64}))).document
    refused(craft(tmp_path / "x.broomflow", document=document), "unsafe_bundle", tmp_path)


@pytest.mark.parametrize("document, code", [
    ({"format": "databroom-pipeline", "version": 2}, "invalid_format"), ([1], "invalid_format"),
    ({**reading(), "version": 999}, "unsupported_version"),
])
def test_a_workflow_that_cannot_be_read_is_told(tmp_path, document, code):
    refused(craft(tmp_path / "x.broomflow", document=document), code, tmp_path)


def test_the_code_and_the_needs_are_read_from_the_workflow_and_not_from_the_manifest(tmp_path):
    """The manifest says that there is no code and that nothing is missing."""
    code = "import pandas as pd\nraise SystemExit(3)\n\ndef f(df: pd.DataFrame) -> pd.DataFrame:\n    return df\n"
    node = {"id": "n", "kind": "custom", "config": {"operation": "custom_function",
                                                    "kwargs": {"name": "f", "source": code, "params": {}}}}
    path = craft(tmp_path / "x.broomflow", document=chain(node).document, requires=[], functions=[],
                 packages=[{"name": "../../evil"}, {"name": "numpy", "module": 3, "version": [1]}])
    found = wf.read_bundle(path)
    assert [item["name"] for item in found.functions] == ["f"]
    assert [item["name"] for item in found.requires] == ["loans"]
    assert found.packages == ({"name": "numpy", "module": None, "version": None},)
    wf.extract_bundle(path, tmp_path / "out")  # and nothing of it ran
