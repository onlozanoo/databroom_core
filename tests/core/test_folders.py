"""Finding the data files of a folder (``scan_folder``) and reading them together (``read_folder``)."""

import os
import sys
from pathlib import Path

import pandas as pd
import pytest

from databroom.core import engine as eng
from databroom.core.file_io import UntrustedPickleError
from databroom.core.folders import DataFile, read_folder, scan_folder

DATA = pd.DataFrame({"id": [1, 2, 3], "city": ["Cali", "Bogotá", "Pasto"]})


@pytest.fixture
def folder(tmp_path):
    root = tmp_path / "sales"
    (root / "2025" / "old").mkdir(parents=True)
    (root / "Archive").mkdir()
    (root / ".cache").mkdir()
    DATA.to_csv(root / "b.csv", index=False, sep=";")
    DATA.to_csv(root / "A.CSV", index=False, sep=";")
    DATA.to_csv(root / "2025" / "march.csv", index=False)
    DATA.head(1).to_csv(root / "2025" / "old" / "march.csv", index=False, sep=";")
    DATA.to_parquet(root / "Archive" / "all.parquet", index=False)
    with pd.ExcelWriter(root / "book.xlsx") as book:
        DATA.to_excel(book, sheet_name="First", index=False)
        DATA.head(2).to_excel(book, sheet_name="Second", index=False)
    DATA.to_pickle(root / "model.pkl")
    (root / "notes.docx").write_bytes(b"x")
    (root / "~$book.xlsx").write_bytes(b"lock of an open workbook")
    (root / ".hidden.csv").write_text("a\n1\n")
    (root / ".cache" / "c.csv").write_text("a\n1\n")
    return root


def names(scan):
    return [file.relative_path for file in scan.files]


def test_scan_lists_the_files_that_can_be_read(folder):
    scan = scan_folder(folder)
    assert names(scan) == ["A.CSV", "b.csv", "book.xlsx", "model.pkl"]
    assert [file.file_type for file in scan.files] == ["csv", "csv", "excel", "pickle"]
    assert (scan.truncated, scan.unreadable, scan.folder) == (False, [], str(folder.resolve()))
    file = scan.files[1]
    assert file.name == "b.csv" and Path(file.path) == folder.resolve() / "b.csv"
    assert file.size_bytes == (folder / "b.csv").stat().st_size
    assert file.modified == pytest.approx((folder / "b.csv").stat().st_mtime)


def test_scan_of_the_subfolders(folder):
    scan = scan_folder(str(folder), recursive=True)
    assert names(scan) == ["A.CSV", "b.csv", "book.xlsx", "model.pkl", "2025/march.csv", "2025/old/march.csv",
                           "Archive/all.parquet"]
    assert scan.files[5].name == "march.csv"


def test_scan_by_type_and_name(folder):
    assert names(scan_folder(folder, file_types="excel")) == ["book.xlsx"]
    assert names(scan_folder(folder, True, ["parquet", "excel"])) == ["book.xlsx", "Archive/all.parquet"]
    assert names(scan_folder(folder, True, pattern="MARCH*")) == ["2025/march.csv", "2025/old/march.csv"]
    assert names(scan_folder(folder, pattern="a.csv")) == ["A.CSV"]
    assert names(scan_folder(folder, file_types=[])) == []
    with pytest.raises(ValueError, match="Unknown file types: word"):
        scan_folder(folder, file_types=["csv", "word"])


def test_scan_that_ends_before_the_end(folder):
    scan = scan_folder(folder, recursive=True, limit=5)  # the nearest to the top first
    assert names(scan) == ["A.CSV", "b.csv", "book.xlsx", "model.pkl", "2025/march.csv"] and scan.truncated
    assert not scan_folder(folder, limit=4).truncated  # they are all there
    assert scan_folder(folder, limit=0).truncated
    stopped = scan_folder(folder, recursive=True, stop=lambda: True)
    assert stopped.files == [] and stopped.truncated
    with pytest.raises(ValueError, match="limit"):
        scan_folder(folder, limit=-1)


def test_scan_of_what_is_not_a_folder(folder):
    with pytest.raises(FileNotFoundError, match="nothing"):
        scan_folder(folder / "nothing")
    with pytest.raises(NotADirectoryError):
        scan_folder(folder / "b.csv")


def test_scan_goes_on_without_a_subfolder_it_cannot_list(folder, monkeypatch):
    listing = os.scandir

    def scandir(path):
        if Path(path).name == "2025":
            raise PermissionError("no")
        return listing(path)

    monkeypatch.setattr(os, "scandir", scandir)
    scan = scan_folder(folder, recursive=True)
    assert scan.unreadable == ["2025"] and "Archive/all.parquet" in names(scan) and not scan.truncated
    with pytest.raises(PermissionError, match="2025"):  # never left out in silence
        read_folder(folder, recursive=True, pattern="*.parquet")
    load = read_folder(folder, recursive=True, pattern="*.parquet", errors="collect")
    assert list(load.brooms) == ["Archive/all.parquet"] and list(load.errors) == ["2025"]


def test_scan_does_not_go_round_in_circles(folder):
    if sys.platform == "win32":  # a junction needs no permission, a symbolic link does
        import _winapi

        _winapi.CreateJunction(str(folder), str(folder / "Archive" / "loop"))
    else:
        os.symlink(folder, folder / "Archive" / "loop", target_is_directory=True)
    assert names(scan_folder(folder, recursive=True)) == [
        "A.CSV", "b.csv", "book.xlsx", "model.pkl", "2025/march.csv", "2025/old/march.csv", "Archive/all.parquet"]


@pytest.mark.parametrize("engine", ["pandas", "polars"])
def test_one_configuration_per_type_and_exceptions_per_file(folder, engine):
    load = read_folder(folder, recursive=True, file_types=["csv", "excel", "parquet"], engine=engine,
                       options={"csv": {"sep": ";"}, "excel": {"sheet_name": "Second"}},
                       file_options={"2025/march.csv": {"sep": ",", "nrows": 2}})
    assert load.errors == {}
    assert {name: broom.get_df().shape for name, broom in load.brooms.items()} == {
        "A.CSV": (3, 2), "b.csv": (3, 2), "book.xlsx": (2, 2), "2025/march.csv": (2, 2),
        "2025/old/march.csv": (1, 2), "Archive/all.parquet": (3, 2)}
    assert {broom.engine for broom in load.brooms.values()} == {engine}
    assert eng.to_pandas(load.brooms["b.csv"].get_df())["city"].tolist() == DATA["city"].tolist()


def test_a_file_can_have_its_own_engine(folder):
    load = read_folder(folder, file_types="csv", engine="pandas", options={"csv": {"sep": ";"}},
                       file_options={"b.csv": {"engine": "polars"}})
    assert (load.brooms["A.CSV"].engine, load.brooms["b.csv"].engine) == ("pandas", "polars")
    assert load.brooms["b.csv"].get_df().shape == (3, 2)  # what it does not change is the one of its type


def test_only_the_files_chosen(folder):
    scan = scan_folder(folder, recursive=True)
    chosen = [file for file in scan.files if file.name == "march.csv"]
    assert all(isinstance(file, DataFile) for file in chosen)
    assert list(read_folder(folder, files=chosen).brooms) == ["2025/march.csv", "2025/old/march.csv"]
    assert list(read_folder(folder, files=[os.path.join("2025", "march.csv")]).brooms) == ["2025/march.csv"]
    assert list(read_folder(folder, files="b.csv").brooms) == ["b.csv"]
    assert read_folder(folder, files=[]).brooms == {}
    with pytest.raises(ValueError, match="not both"):
        read_folder(folder, files=["b.csv"], recursive=True)
    with pytest.raises(FileNotFoundError, match="none.csv"):
        read_folder(folder, files=["none.csv"])
    with pytest.raises(ValueError, match="is not in the folder"):
        read_folder(folder / "2025", files=["../b.csv"])
    with pytest.raises(ValueError, match="Unsupported file type"):
        read_folder(folder, files=["notes.docx"])


def test_errors_name_the_file_or_are_collected(folder):
    (folder / "broken.json").write_text("{not json", encoding="utf-8")
    with pytest.raises(ValueError, match=r"^broken\.json: Error loading JSON"):
        read_folder(folder, file_types=["csv", "json"])
    load = read_folder(folder, file_types=["csv", "json"], errors="collect")
    assert list(load.brooms) == ["A.CSV", "b.csv"]
    assert list(load.errors) == ["broken.json"] and isinstance(load.errors["broken.json"], ValueError)


def test_pickles_are_read_only_when_trusted(folder):
    with pytest.raises(UntrustedPickleError, match="model.pkl"):
        read_folder(folder, options={"csv": {"sep": ";"}})
    load = read_folder(folder, errors="collect")
    assert isinstance(load.errors["model.pkl"], UntrustedPickleError) and "b.csv" in load.brooms
    load = read_folder(folder, file_types="pickle", options={"pickle": {"trust_pickle": True}})
    assert load.brooms["model.pkl"].get_df().shape == (3, 2)


def test_options_that_would_be_ignored_are_refused(folder):
    with pytest.raises(ValueError, match="Unknown file types: xlsx"):
        read_folder(folder, options={"xlsx": {"sheet_name": "Second"}})
    with pytest.raises(ValueError, match="not being read: 2025/march.csv"):
        read_folder(folder, file_types="csv", file_options={"2025/march.csv": {"sep": ","}})
    with pytest.raises(ValueError, match="errors must be"):
        read_folder(folder, errors="ignore")
