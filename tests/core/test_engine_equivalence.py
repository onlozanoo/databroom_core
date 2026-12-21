"""pandas and polars give the same results (docs/engines.md).

Every demo scenario of ``core/guides.py`` (at least one per operation) runs with both engines. These must be the same:
the data the step gives (and the main data, when the step stores its result as a dataset), the kind of each column,
and the error message of the scenarios that are meant to fail. The pandas and polars scripts generated from each run
must give the kinds of the engine. ``tests/core/test_guides.py`` already compares the values; this test adds the kinds
of the columns, the main data, the errors and the scripts.

Integer columns with missing values are float with both engines (pandas cannot keep a missing value in a NumPy integer
column): the last tests check that rule where it applies.
"""

import pandas as pd
import polars as pl
import pytest

from databroom import Broom
from databroom.core import engine, file_io, guides
from tests.codegen_support import normalize, run_python

SCENARIOS = [(guide.name, index) for guide in guides.GUIDES_LIST for index in range(len(guide.scenarios))]


def kind(column) -> str:
    """The kind of a column, the same word for both engines."""
    dtype = column.dtype
    if isinstance(column, pl.Series):
        if dtype == pl.Boolean:
            return "boolean"
        if dtype.is_integer():
            return "integer"
        if dtype.is_float():
            return "float"
        if isinstance(dtype, pl.Datetime):
            return "datetime"
        if dtype == pl.Date:
            return "date"
        if isinstance(dtype, pl.Duration):
            return "duration"
        if isinstance(dtype, (pl.Categorical, pl.Enum)):
            return "category"
        if dtype in (pl.String, pl.Null):
            return "text" if column.null_count() < len(column) else "empty"
        return str(dtype)
    if pd.api.types.is_bool_dtype(dtype):
        return "boolean"
    if pd.api.types.is_integer_dtype(dtype):
        return "integer"
    if pd.api.types.is_float_dtype(dtype):
        return "float"
    if pd.api.types.is_datetime64_any_dtype(dtype):
        return "datetime"
    if pd.api.types.is_timedelta64_dtype(dtype):
        return "duration"
    if isinstance(dtype, pd.CategoricalDtype):
        return "category"
    values = column.dropna()
    if len(values) == 0:
        return "empty"
    types = {type(value).__name__ for value in values}
    return {frozenset({"str"}): "text", frozenset({"date"}): "date", frozenset({"bool"}): "boolean"}.get(
        frozenset(types), "object of " + ", ".join(sorted(types)))


def kinds(table):
    return [(str(column), kind(table[column])) for column in table.columns]


def _same(name, pandas_table, polars_table):
    assert isinstance(polars_table, pl.DataFrame), f"{name}: the polars engine gave {type(polars_table).__name__}"
    assert normalize(pandas_table) == normalize(polars_table), f"{name}: different data"
    assert kinds(pandas_table) == kinds(polars_table), f"{name}: different kinds of columns"


def _input(name):
    guide = guides.get_guide(name)
    return (guide.frame() if guide else guides.demo_data()), guides.extra_datasets()


@pytest.mark.parametrize("name,index", SCENARIOS, ids=[f"{name}-{index}" for name, index in SCENARIOS])
def test_both_engines_give_the_same_result(name, index):
    scenario = guides.GUIDES[name].scenarios[index]
    runs = {e: guides.run(name, scenario.params, engine=e) for e in ("pandas", "polars")}
    if scenario.fails:
        assert runs["pandas"].error and runs["pandas"].error == runs["polars"].error
        return
    assert runs["pandas"].error is None and runs["polars"].error is None, (runs["pandas"].error, runs["polars"].error)
    _same("result", runs["pandas"].result, runs["polars"].result)
    if runs["pandas"].output:
        _same("main data", runs["pandas"].after, runs["polars"].after)
    data, datasets = _input(name)
    for language, run in runs.items():
        script, script_datasets = run_python(run.broom, language, data, datasets)
        result = script_datasets[run.output] if run.output else script
        assert kinds(result) == kinds(run.result), f"the {language} script"


# ---------------------------------------------------------------------------
# Integer columns with missing values are float with both engines
# ---------------------------------------------------------------------------

def test_a_join_without_a_match_gives_float_with_both_engines():
    left = pd.DataFrame({"id": [1, 2, 3]})
    right = pd.DataFrame({"id": [1, 2], "score": [10, 20]})
    for convert in (lambda df: df, pl.from_pandas):
        broom = Broom(convert(left))
        broom.add_dataset("other", convert(right))
        result = broom.join(other="other", on=["id"], how="left").get_df()
        assert kinds(result) == [("id", "integer"), ("score", "float")]


def test_data_given_or_read_with_missing_integers_is_float(tmp_path):
    nullable = pd.DataFrame({"a": pd.array([1, None], dtype="Int64"), "b": pd.array([1, 2], dtype="Int64")})
    assert kinds(Broom(nullable).get_df()) == [("a", "float"), ("b", "integer")]
    assert kinds(Broom(pl.DataFrame({"a": [1, None], "b": [1, 2]})).get_df()) == [("a", "float"), ("b", "integer")]
    path = tmp_path / "data.csv"
    path.write_text("a,b\n1,1\n,2\n", encoding="utf-8")
    for name in ("pandas", "polars"):
        df, _ = file_io.read_file(str(path), engine=name)
        assert kinds(df) == [("a", "float"), ("b", "integer")], name


def test_cast_to_int_is_float_only_when_values_are_missing():
    data = pd.DataFrame({"a": ["1", "x"], "b": ["1", "2"]})
    for convert in (lambda df: df, pl.from_pandas):
        result = Broom(convert(data)).cast_types(types={"a": "int", "b": "int"}, errors="coerce").get_df()
        assert kinds(result) == [("a", "float"), ("b", "integer")]


def test_the_rule_keeps_other_columns_and_data_as_they_are():
    data = pd.DataFrame({"a": [1, 2], "b": [1.5, None], "c": ["x", None]})
    assert engine.missing_integers_as_float(data) is data
    frame = pl.from_pandas(data)
    assert engine.missing_integers_as_float(frame) is frame
    duplicated = pd.concat([pd.Series(pd.array([1, None], dtype="Int64"), name="a"),
                            pd.Series(pd.array([1, 2], dtype="Int64"), name="a")], axis=1)
    assert [str(t) for t in engine.missing_integers_as_float(duplicated).dtypes] == ["float64", "Int64"]
