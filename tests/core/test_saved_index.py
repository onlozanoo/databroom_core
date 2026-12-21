"""Pickle files and the index that pandas keeps in pickle and Parquet files: nothing is lost, with any engine, and the
generated scripts read them as Databroom does."""

import os
import subprocess
import sys

import pandas as pd
import polars as pl
import pytest
from typer.testing import CliRunner

from databroom import Broom
from databroom.cli.main import app
from databroom.core import file_io
from databroom.generators.base import CodeGenerator, UntranslatableStepError

BASE = pd.DataFrame({"v": [3, 1, 2], "t": ["a", None, "c"]})
DAYS = pd.date_range("2026-01-01", periods=3)


def _index(values, **options):
    return BASE.set_axis(pd.Index(values, **options), axis=0)


CASES = {
    "default": (BASE, ["v", "t"]),
    "named": (_index(["x", "y", "z"], name="key"), ["v", "t", "key"]),
    "named numbers": (_index([7, 8, 9], name="id"), ["v", "t", "id"]),
    "labels": (_index(["x", "y", "z"]), ["v", "t", "index"]),
    "dates": (BASE.set_axis(DAYS.rename("day"), axis=0), ["v", "t", "day"]),
    "what a filter leaves": (BASE[BASE["v"] > 1], ["v", "t"]),
    "taken name": (_index([7, 8, 9], name="v"), ["v", "t", "v_index"]),
    "two levels": (BASE.set_axis(pd.MultiIndex.from_tuples([(1, "a"), (1, "b"), (2, "a")], names=["n", None]), axis=0),
                   ["v", "t", "n", "level_1"]),
    "columns of two levels": (pd.DataFrame([[1, 2]], columns=pd.MultiIndex.from_tuples([("sum", "a"), ("key", "")])),
                              ["sum_a", "key"]),
}


@pytest.fixture(params=CASES, ids=str)
def case(request, tmp_path):
    frame, columns = CASES[request.param]
    path = tmp_path / "data.pkl"
    frame.to_pickle(path)
    return str(path), columns, len(frame)


@pytest.mark.parametrize("engine", ["pandas", "polars"])
def test_the_index_of_a_pickle_is_a_column(case, engine):
    path, columns, rows = case
    broom = Broom.from_pickle(path, trust_pickle=True, engine=engine)
    assert list(broom.get_df().columns) == columns
    assert broom.to_pandas().index.equals(pd.RangeIndex(rows))


@pytest.mark.parametrize("name", ["named", "named numbers", "labels", "dates", "what a filter leaves", "two levels"])
def test_both_engines_read_the_same_columns_of_a_parquet_file(name, tmp_path):
    path = str(tmp_path / "data.parquet")
    CASES[name][0].to_parquet(path)
    by_pandas, by_polars = (Broom.from_file(path, engine=engine).get_df() for engine in ("pandas", "polars"))
    assert list(by_pandas.columns) == by_polars.columns
    if name != "what a filter leaves":  # pandas 3 keeps it as a range, which is not a column of the file
        assert len(by_polars.columns) > 2
    assert by_pandas.astype(str).values.tolist() == by_polars.to_pandas().astype(str).values.tolist()
    assert by_pandas.index.equals(pd.RangeIndex(len(by_pandas)))


def test_part_of_the_columns_of_a_parquet_file(tmp_path):
    path = str(tmp_path / "data.parquet")
    CASES["named"][0].to_parquet(path)
    assert list(Broom.from_parquet(path, engine="pandas", columns=["v"]).get_df().columns) == ["v"]


def test_a_pickle_becomes_parquet_without_changing_its_types(tmp_path):
    source, target = str(tmp_path / "data.pkl"), str(tmp_path / "out.parquet")
    with pytest.raises(file_io.UntrustedPickleError):
        file_io.convert_to_parquet(source_with(pl.DataFrame({"n": [1, None], "d": ["a", "b"]}), source), target)
    assert not (tmp_path / "out.parquet").exists()
    file_io.convert_to_parquet(source, target, trust_pickle=True)  # a small file, but made with polars
    assert pl.read_parquet(target).schema == {"n": pl.Int64, "d": pl.String}
    assert isinstance(file_io.read_pickle_table(source, trust_pickle=True), pl.DataFrame)
    frame = CASES["dates"][0].assign(c=pd.Categorical(["a", "b", "a"]))
    file_io.convert_to_parquet(source_with(frame, source), target, trust_pickle=True)
    back = file_io.read_file(target, engine="pandas")[0]
    assert list(back.columns) == ["v", "t", "c", "day"]
    assert str(back["c"].dtype) == "category" and str(back["day"].dtype).startswith("datetime64")


def source_with(obj, path):
    pd.to_pickle(obj, path)
    return path


def test_columns_that_parquet_keeps_as_text():
    frame = pd.DataFrame({"mixed": [1, "a", None], "text": ["a", "b", None], "lists": [[1], [2, 3], None]})
    frame["mixed"] = frame["mixed"].astype(object)
    assert file_io.mixed_columns(frame) == ["mixed"]
    stored = file_io.make_arrow_safe(frame)["mixed"]
    assert stored[:2].tolist() == ["1", "a"] and pd.isna(stored[2])
    assert file_io.mixed_columns(pl.DataFrame({"a": [1]})) == []


# -- scripts --------------------------------------------------------------------------------------

def _script(broom, language, path, **options):
    generator = CodeGenerator(language)
    generator.load_history(broom.get_history(), datasets=broom.pipeline.datasets.sources())
    return generator.render_script(data_filename=path, engine=broom.engine, **options)


@pytest.mark.parametrize("language", ["broom", "pandas", "polars"])
@pytest.mark.parametrize("name", ["named", "what a filter leaves", "columns of two levels", "polars"])
def test_scripts_read_the_pickle_and_the_parquet_as_databroom(language, name, tmp_path):
    frame = pl.DataFrame({"v": [1, 2], "t": ["a", None]}) if name == "polars" else CASES[name][0]
    engine = "polars" if language == "polars" else "pandas"
    pickled, parquet, out = str(tmp_path / "data.pkl"), str(tmp_path / "other.parquet"), tmp_path / "out.csv"
    pd.to_pickle(frame, pickled)
    CASES["named"][0].to_parquet(parquet)
    broom = Broom.from_pickle(pickled, trust_pickle=True, engine=engine).add_dataset("other", parquet)
    broom.sort_rows(by=[list(broom.get_df().columns)[0]])
    if name == "named":
        broom.join(other="other", on=["key"])
    code = _script(broom, language, pickled)
    table = {"broom": "df_cleaned", "pandas": "df", "polars": "df"}[language]
    code += f"\n{table}.{'to_csv' if engine == 'pandas' else 'write_csv'}({str(out)!r}" \
            f"{', index=False' if engine == 'pandas' else ''})\n"
    done = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, encoding="utf-8", cwd=tmp_path,
                          env={**os.environ, "PYTHONUTF8": "1"})
    assert done.returncode == 0, done.stderr
    expected = tmp_path / "expected.csv"
    broom.save(str(expected))
    assert out.read_text(encoding="utf-8") == expected.read_text(encoding="utf-8")


def test_the_script_of_another_file_does_not_mention_pickles():
    broom = Broom(BASE.copy()).sort_rows(by=["v"])
    for language in ("broom", "pandas", "polars", "r"):
        code = _script(broom, language, "data.csv")
        assert "pickle" not in code and "index_to_columns" not in code


def test_r_cannot_read_a_pickle():
    broom = Broom(BASE.copy()).sort_rows(by=["v"])
    with pytest.raises(UntranslatableStepError, match="data file: R cannot read pickle files"):
        _script(broom, "r", "data.pkl")
    code = _script(broom, "r", "data.pkl", strict=False)
    assert 'stop("R cannot read pickle files' in code and "read_csv" not in code


# -- command line ---------------------------------------------------------------------------------

def test_convert_command_needs_trust(tmp_path):
    path, out = source_with(CASES["named"][0], str(tmp_path / "data.pkl")), tmp_path / "data.parquet"
    runner = CliRunner()
    result = runner.invoke(app, ["convert", path])
    assert result.exit_code == 1 and "--trust-pickle" in result.output and not out.exists()
    result = runner.invoke(app, ["convert", path, "--trust-pickle"])
    assert result.exit_code == 0, result.output
    assert pl.read_parquet(out).columns == ["v", "t", "key"]
