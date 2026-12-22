"""Pipelines saved by every version from 0.5.0 to 1.0.1 still load, migrate to format v2 and give the result those
versions gave, with pandas and with polars (docs/compatibility.md).

Each folder of tests/fixtures/pipelines/ was written by that version (tools/pipeline_fixtures.py): the pipelines it
saved with ``save_pipeline`` and, in ``expected/``, the data each one gave it on ``data/orders.csv``.

One change of 1.0 is allowed: with polars, an integer column that had missing values is float, as pandas always gave
it (docs/engines.md). The values are the same.
"""

import io
import json
from pathlib import Path

import pandas as pd
import pytest

from databroom import Broom
from databroom.core import pipeline_io

FIXTURES = Path(__file__).resolve().parents[1] / "fixtures" / "pipelines"
ORDERS = FIXTURES / "data" / "orders.csv"
VERSIONS = ["0.5.0", "0.6.0", "0.7.0", "0.7.1", "0.8.0", "0.9.0", "0.9.1", "0.9.2", "0.9.3", "1.0.0",
            "1.0.1"]


def _comparable(df):
    """The data without what depends on the pandas version that holds it, not on Databroom: the time unit of dates
    (pandas 3 reads microseconds) and how text is stored (``object`` or the ``str`` dtype of pandas 3)."""
    columns = {}
    for name in df.columns:
        column = df[name]
        if pd.api.types.is_datetime64_any_dtype(column):
            column = column.astype("datetime64[ns]")
        elif column.dtype == object or isinstance(column.dtype, pd.StringDtype):
            column = column.astype(object).where(column.notna(), None)
        columns[name] = column
    return pd.DataFrame(columns)


def _with_the_types_of_1_0(expected, result, pandas_expected):
    """polars results before 1.0 kept integer columns that had missing values; 1.0 gives them as float, the type the
    pandas result of the same version has. Only those columns change, and only to the type of pandas."""
    expected = expected.copy()
    for name in expected.columns:
        if (pd.api.types.is_integer_dtype(expected[name]) and pd.api.types.is_float_dtype(result[name])
                and pd.api.types.is_float_dtype(pandas_expected[name])):
            expected[name] = expected[name].astype("float64")
    return expected


def _cases():
    for info in sorted(FIXTURES.glob("*/info.json")):
        report = json.loads(info.read_text(encoding="utf-8"))
        for name, entry in report["pipelines"].items():
            for engine in entry["engines"]:
                yield pytest.param(info.parent, name, engine, id=f"{info.parent.name}-{name}-{engine}")


def test_every_version_left_its_pipelines():
    assert sorted(p.parent.name for p in FIXTURES.glob("*/info.json")) == VERSIONS
    for version in VERSIONS:
        report = json.loads((FIXTURES / version / "info.json").read_text(encoding="utf-8"))
        assert report["databroom"] == version
        expected = {"cleaning", "catalog", "integration", "validation"} | ({"own"} if version >= "0.9.2" else set())
        expected |= {"by_hand"} if version >= "1.0.1" else set()
        assert set(report["pipelines"]) == expected
        for entry in report["pipelines"].values():
            assert entry["left_out"] == [] and entry["engines"] == ["pandas", "polars"]


@pytest.mark.parametrize("folder,name,engine", list(_cases()))
def test_an_old_pipeline_gives_the_same_result(folder, name, engine):
    path = folder / f"{name}.json"
    document = pipeline_io.load_pipeline_document(str(path))
    assert document["version"] == pipeline_io.FORMAT_VERSION
    assert document["databroom_version"] == folder.name

    broom = Broom.from_file(str(ORDERS), engine=engine)
    broom.run_pipeline(path=str(path), trust_code=True)
    # through Parquet like the expected data, which stores a missing text as None (NaN in memory)
    buffer = io.BytesIO()
    broom.get_df(as_="pandas").reset_index(drop=True).to_parquet(buffer, index=False)
    result = pd.read_parquet(buffer)
    expected = pd.read_parquet(folder / "expected" / f"{name}.{engine}.parquet")
    if engine == "polars":
        pandas_expected = pd.read_parquet(folder / "expected" / f"{name}.pandas.parquet")
        expected = _with_the_types_of_1_0(expected, result, pandas_expected)
    pd.testing.assert_frame_equal(_comparable(result), _comparable(expected))


def test_the_comments_of_a_saved_pipeline_are_kept(tmp_path):
    """1.0.1 is the first version that writes them: they are there after loading, running and saving again."""
    saved = json.loads((FIXTURES / "1.0.1" / "by_hand.json").read_text(encoding="utf-8"))
    comments = [step.get("comment") for step in saved["steps"]]
    assert comments[0] is None and comments[1].startswith("Checked with the **shop**") and comments[2]

    broom = Broom.from_file(str(ORDERS))
    broom.run_pipeline(path=str(FIXTURES / "1.0.1" / "by_hand.json"))
    broom.save_pipeline(str(tmp_path / "again.json"))
    again = json.loads((tmp_path / "again.json").read_text(encoding="utf-8"))
    assert again["steps"] == saved["steps"]
