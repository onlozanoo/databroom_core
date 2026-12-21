"""Reading only some rows of a file (``nrows``, ``take``) and counting its rows without loading it."""

import io

import numpy as np
import pandas as pd
import polars as pl
import pytest

from databroom.core import engine as eng
from databroom.core.broom import Broom
from databroom.core.file_io import count_rows, read_file, row_positions
from databroom.core.memory import frame_buffers

ENGINES = ["pandas", "polars"]
ROWS = 3000


@pytest.fixture(scope="module")
def files(tmp_path_factory):
    folder = tmp_path_factory.mktemp("partial")
    df = pd.DataFrame({"id": range(ROWS), "city": ["Cali", "Bogotá", None] * (ROWS // 3), "v": np.arange(ROWS) / 4})
    paths = {name: folder / f"data.{name}" for name in ("csv", "tsv", "txt", "xlsx", "json", "parquet", "pkl")}
    df.to_csv(paths["csv"], index=False)
    df.to_csv(paths["tsv"], index=False, sep="\t")
    df.to_csv(paths["txt"], index=False, sep=";")
    df.to_excel(paths["xlsx"], index=False)
    df.to_json(paths["json"], orient="records")
    df.to_parquet(paths["parquet"], index=False)
    df.to_pickle(paths["pkl"])
    return paths


@pytest.mark.parametrize("engine", ENGINES)
@pytest.mark.parametrize("kind", ["csv", "tsv", "txt", "xlsx", "json", "parquet", "pkl"])
def test_nrows_is_exact_for_every_type(files, kind, engine):
    trust = {"trust_pickle": True} if kind == "pkl" else {}
    whole = eng.to_pandas(read_file(str(files[kind]), engine=engine, **trust)[0])
    for rows in (0, 1, 7, 2999, ROWS, ROWS + 5):
        df, report = read_file(str(files[kind]), engine=engine, nrows=rows, **trust)
        assert eng.shape(df) == (min(rows, ROWS), 3), rows
        assert report.engine == eng.detect_backend(df) == engine and report.temp_parquet_path is None
        if rows:
            first = whole.head(rows).reset_index(drop=True)
            pd.testing.assert_frame_equal(eng.to_pandas(df).reset_index(drop=True), first, check_dtype=False)


@pytest.mark.parametrize("engine", ENGINES)
@pytest.mark.parametrize("take", ["last", "random"])
@pytest.mark.parametrize("kind", ["csv", "tsv", "txt", "xlsx", "json", "parquet", "pkl"])
def test_last_and_random_rows_for_every_type(files, kind, take, engine):
    trust = {"trust_pickle": True} if kind == "pkl" else {}
    whole = eng.to_pandas(read_file(str(files[kind]), engine=engine, **trust)[0])
    for rows in (0, 1, 700, ROWS, ROWS + 5):
        df, report = read_file(str(files[kind]), engine=engine, nrows=rows, take=take, seed=3, **trust)
        assert report.engine == eng.detect_backend(df) == engine and report.temp_parquet_path is None
        expected = whole.iloc[row_positions(ROWS, rows, take, 3)].reset_index(drop=True)
        assert eng.shape(df) == expected.shape
        if rows:
            pd.testing.assert_frame_equal(eng.to_pandas(df), expected)  # same rows, order and types


def test_chosen_positions():
    assert list(row_positions(10, 3)) == [0, 1, 2] and list(row_positions(10, 3, "last")) == [7, 8, 9]
    chosen = row_positions(1000, 100, "random", 1)
    assert len(set(chosen)) == 100 and list(chosen) == sorted(chosen) and 0 <= chosen[0] and chosen[-1] < 1000
    assert chosen[0] < 100 and chosen[-1] > 900  # from all over the file
    assert list(chosen) == list(row_positions(1000, 100, "random", 1))
    assert list(chosen) != list(row_positions(1000, 100, "random", 2))
    for take in ("first", "last", "random"):
        assert list(row_positions(3, 5, take)) == [0, 1, 2]


@pytest.mark.parametrize("content, options", [
    ("a;b\nñ;2\né;4\nó;6\n".encode("latin-1"), {"sep": ";"}),  # not UTF-8 and not said
    ("a;b\nñ;2\né;4\nó;6\n".encode("latin-1"), {"sep": ";", "encoding": "latin-1"}),
    (b'a;b\nx;"1\n2"\ny;"3"\nz;"5\n\n6"\n', {"sep": ";"}),
    (b"a;b\n" + b"1;2\n" * 10_050 + b"text;3\n", {"sep": ";"}),  # a type that changes late: needs pandas
    (b"a;b;c\n1;2;3\n4;5;6\n7;8;9\n", {"sep": ";", "usecols": ["a", "c"]}),
], ids=["latin-1", "latin-1 given", "line breaks in quotes", "type changes late", "some columns"])
@pytest.mark.parametrize("take", ["last", "random"])
def test_files_polars_cannot_scan(tmp_path, content, options, take):
    path = tmp_path / "x.csv"
    path.write_bytes(content)
    whole = read_file(str(path), engine="polars", **options)[0]
    df, report = read_file(str(path), engine="polars", nrows=2, take=take, seed=5, **options)
    assert df.rows() == whole[row_positions(whole.height, 2, take, 5)].rows() and df.columns == whole.columns


@pytest.mark.parametrize("engine", ENGINES)
@pytest.mark.parametrize("take", ["first", "last", "random"])
@pytest.mark.parametrize("kind", ["csv", "parquet", "json"])
def test_a_sample_does_not_hold_the_memory_of_the_file(tmp_path, kind, take, engine):
    path = tmp_path / f"x.{kind}"
    df = pd.DataFrame({"t": [f"some long text to fill memory {i}" for i in range(60_000)], "v": range(60_000)})
    {"csv": lambda: df.to_csv(path, index=False), "parquet": lambda: df.to_parquet(path, index=False),
     "json": lambda: df.to_json(path, orient="records")}[kind]()
    held = [sum(frame_buffers(read_file(str(path), engine=engine, **options)[0]).values())
            for options in ({}, {"nrows": 600, "take": take})]
    assert held[1] < held[0] / 20


@pytest.mark.parametrize("engine", ENGINES)
def test_nrows_of_line_delimited_json(tmp_path, engine):
    path = tmp_path / "lines.json"
    path.write_text("".join(f'{{"a": {i}}}\n' for i in range(5)), encoding="utf-8")
    for take, values in (("first", [0, 1]), ("last", [3, 4])):
        df = read_file(str(path), engine=engine, lines=True, nrows=2, take=take)[0]
        assert eng.to_pandas(df)["a"].tolist() == values
    assert count_rows(str(path)) == count_rows(str(path), lines=True) == 5


def test_nrows_when_polars_needs_pandas_to_read(tmp_path):
    path = tmp_path / "odd.csv"
    path.write_text("a|b\n# note\n1|2\n3|4\n5|6\n", encoding="utf-8")
    df, report = read_file(str(path), engine="polars", sep="|", skiprows=[1], nrows=2)  # list: pandas only
    assert eng.is_polars(df) and df.shape == (2, 2) and report.temp_parquet_path is None


@pytest.mark.parametrize("value", [-1, 1.5, "10", True])
def test_invalid_nrows(files, value):
    with pytest.raises(ValueError, match="nrows must be"):
        read_file(str(files["csv"]), nrows=value)


@pytest.mark.parametrize("options, message", [({"nrows": 5, "take": "middle"}, "take must be one of"),
                                              ({"take": "last"}, "needs nrows"), ({"take": "random"}, "needs nrows")])
def test_invalid_take(files, options, message):
    with pytest.raises(ValueError, match=message):
        Broom.from_file(str(files["csv"]), **options)


def test_a_sample_is_the_beginning_of_the_data_after_row_by_row_steps(files):
    whole, sample = (Broom.from_file(str(files["csv"]), **kw) for kw in ({}, {"nrows": 500}))
    for broom in (whole, sample):
        broom.apply("filter_rows", where="v > 20").apply("transform_text", columns=["city"], steps=["upper"])
    rows = len(sample.get_df())
    assert 0 < rows < 500
    pd.testing.assert_frame_equal(sample.get_df().reset_index(drop=True),
                                  whole.get_df().head(rows).reset_index(drop=True))


class TestCountRows:
    @pytest.mark.parametrize("kind", ["csv", "tsv", "txt", "xlsx", "parquet"])
    def test_known_without_loading(self, files, kind, monkeypatch):
        for module, name in ((pd, "read_csv"), (pd, "read_excel"), (pd, "read_parquet"), (pl, "read_csv"),
                             (pl, "read_excel"), (pl, "read_parquet")):
            monkeypatch.setattr(module, name, None)
        assert count_rows(str(files[kind])) == ROWS

    @pytest.mark.parametrize("kind", ["json", "pkl"])
    def test_unknown_without_loading(self, files, kind):
        assert count_rows(str(files[kind])) is None

    @pytest.mark.parametrize("content, options, expected", [
        (b"a,b\n1,2\n3,4", {}, 2),
        (b'a,b\n1,"x\ny"\n3,"z\n\nw"\n', {}, 2),
        (b'a,b\n1,"x ""y\n"" z"\n3,4\n', {}, 2),
        (b"a,b\r\n1,2\r\n3,4\r\n", {}, 2),
        (b"\xef\xbb\xbfa,b\n1,2\n", {}, 1),
        (b"a,b\n", {}, 0),
        (b"a,b\n1\n1,2,3,4\n5,6\n", {}, 3),
        ("a,b\nñ,2\né,4\n".encode("latin-1"), {"encoding": "latin-1"}, 2),
        ("a,b\nñ,2\né,4\n".encode("latin-1"), {}, 2),
        ("a~b\n“x”~2\n".encode("cp1252"), {"sep": "~", "encoding": "cp1252"}, 1),
        (b"1,2\n3,4\n", {"header": None}, 2),
        (b"title\na,b\n1,2\n", {"header": 1}, 1),
        (b"a,b\n1,2\n\n3,4\n", {}, 3),  # a blank line is a row for polars
        (b"a,b\n1,2\n3,4\n", {"nrows": 1, "na_values": ["-"], "usecols": ["a"]}, 2),
        ("a,b\n1,2\n".encode("utf-16"), {"encoding": "utf-16"}, None),
        (b"a,b\n1,2\n", {"skipfooter": 1}, None),
        (b"", {}, None),
    ])
    def test_delimited_text(self, tmp_path, content, options, expected):
        path = tmp_path / "x.csv"
        path.write_bytes(content)
        assert count_rows(str(path), **options) == expected

    def test_excel_sheets(self, tmp_path):
        path = tmp_path / "book.xlsx"
        with pd.ExcelWriter(path) as writer:
            pd.DataFrame({"a": range(4)}).to_excel(writer, sheet_name="One", index=False)
            pd.DataFrame({"a": range(9)}).to_excel(writer, sheet_name="Two", index=False)
        assert [count_rows(str(path), **o) for o in ({}, {"sheet_name": "Two"}, {"sheet_name": 1},
                                                     {"header": None}, {"sheet_name": "Three"})] == [4, 9, 9, 5, None]

    def test_excel_sheet_formatted_to_the_bottom_is_unknown(self, tmp_path):
        import openpyxl

        book = openpyxl.Workbook()
        book.active.append(["a"])
        book.active.append([1])
        book.active.cell(row=1_048_576, column=1).number_format = "0.00"
        book.save(tmp_path / "tall.xlsx")
        assert count_rows(str(tmp_path / "tall.xlsx")) is None

    def test_missing_file_is_unknown(self, tmp_path):
        assert count_rows(str(tmp_path / "nothing.csv")) is None

    def test_file_objects_are_rewound(self, files):
        for kind, file_type in (("parquet", "parquet"), ("xlsx", "excel")):
            source = io.BytesIO(files[kind].read_bytes())
            assert count_rows(source, file_type) == ROWS and source.tell() == 0
