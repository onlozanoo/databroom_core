"""CORE-101-002: remove_rows drops rows chosen by hand, by their position, the same on every engine and language; and
steps that name rows by position can be tried on a sample."""

import json
import subprocess

import numpy as np
import pandas as pd
import polars as pl
import pytest

from databroom import Broom
from databroom.core import macros, registry
from databroom.core.execution import StepExecutionError, check_steps, preview_step, run_steps
from databroom.core.pipeline_io import load_pipeline
from databroom.generators.base import UntranslatableStepError
from databroom.generators.emitters import tsql
from tests.codegen_support import generator, normalize, run_engine, run_python, run_tsql
from tests.generators.test_step_spans import R_READY, RSCRIPT

ENGINES = [lambda d: d.copy(), pl.from_pandas]
ENGINE_IDS = ["pandas", "polars"]


@pytest.fixture
def data():
    # repeated index labels: only the position counts
    return pd.DataFrame({"id": range(12), "name": list("abcdefghijkl"), "v": [1.5, None] * 6}, index=[7, 7, 1] * 4)


def ids(frame):
    return list(frame["id"])


@pytest.mark.parametrize("make", ENGINES, ids=ENGINE_IDS)
@pytest.mark.parametrize("rows, left", [
    ([0], [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11]),
    ([11], [0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10]),
    ([3, [5, 8], 11], [0, 1, 2, 4, 9, 10]),
    ([[0, 11]], []),
    ([[0, 5], [3, 9]], [10, 11]),
])
def test_only_the_rows_at_those_positions_go(data, make, rows, left):
    result = Broom(make(data)).remove_rows(rows).get_df()
    assert ids(result) == left
    assert list(result.columns) == ["id", "name", "v"]
    if isinstance(result, pd.DataFrame):
        assert list(result.index) == list(range(len(left)))  # like filter_rows
        assert list(result.dtypes) == list(data.dtypes)
    else:
        assert result.schema == pl.from_pandas(data).schema


@pytest.mark.parametrize("make", ENGINES, ids=ENGINE_IDS)
def test_the_data_given_does_not_change(data, make):
    frame = make(data)
    registry.get("remove_rows").func(frame, [1, 2])
    assert ids(frame) == list(range(12))


@pytest.mark.parametrize("given, recorded", [
    ([5, 3, 4], [[3, 5]]),
    ([9, 1, 9, 1], [1, 9]),
    ([[4, 4]], [4]),
    ([[2, 6], [4, 8], 9, 11], [[2, 9], 11]),
    ((np.int64(3), (5, 6)), [3, [5, 6]]),
])
def test_the_same_rows_are_always_recorded_the_same_way(data, given, recorded):
    broom = Broom(data).remove_rows(given)
    assert broom.get_history()[-1]["kwargs"] == {"rows": recorded}
    assert json.dumps(broom.get_history()[-1]["kwargs"])


@pytest.mark.parametrize("make", ENGINES, ids=ENGINE_IDS)
@pytest.mark.parametrize("rows, message", [
    ([], "cannot be empty"),
    ([-1], "position >= 0"),
    ([True], "position >= 0"),
    ([1.0], "position >= 0"),
    (["3"], "position >= 0"),
    ([[5, 3]], "ends before it starts"),
    ([[1, 2, 3]], "range"),
    ([12], "row 12 does not exist .the data has 12 rows."),
    ([1, [10, 40]], "row 40 does not exist"),
])
def test_rows_that_cannot_be_removed(data, make, rows, message):
    broom = Broom(make(data))
    with pytest.raises(ValueError, match=message):
        broom.remove_rows(rows)
    assert broom.get_history() == [] and ids(broom.get_df()) == list(range(12))


def test_spec():
    spec = registry.get("remove_rows")
    assert spec.category == "cleaning" and spec.order_sensitive and not spec.row_local
    assert macros.step_problem({"function": "remove_rows", "kwargs": {"rows": [1]}}) == "cells"


# ---------------------------------------------------------------------------
# Generated code
# ---------------------------------------------------------------------------

STEPS = [("sort_rows", {"by": ["id"], "descending": True}), ("remove_rows", {"rows": [0, [2, 4], 7]}),
         ("remove_rows", {"rows": [1]})]
MANY = [("remove_rows", {"rows": list(range(1, 401, 2)) + [[500, 700]]})]


@pytest.mark.parametrize("language", ["python", "pandas", "polars"])
def test_generated_python_matches(data, language):
    broom = run_engine(data, STEPS, "polars" if language == "polars" else "pandas")
    result, _ = run_python(broom, language, data)
    assert normalize(result) == normalize(broom.get_df())


@pytest.mark.parametrize("language", ["pandas", "polars"])
def test_many_rows_are_written_in_several_lines(language):
    big = pd.DataFrame({"id": range(1000)})
    broom = run_engine(big, MANY, language)
    assert max(len(line) for line in generator(broom, language).generate_code().split("\n")) <= 110
    result, _ = run_python(broom, language, big)
    assert normalize(result) == normalize(broom.get_df())


@pytest.mark.parametrize("language", ["pandas", "polars"])
def test_the_script_stops_when_a_row_is_not_there(data, language):
    broom = run_engine(data, STEPS, language)
    with pytest.raises(ValueError, match="remove_rows: row 7 does not exist"):
        run_python(broom, language, data.head(6))


@pytest.mark.skipif(not R_READY, reason="R with the tidyverse is not installed")
@pytest.mark.parametrize("size, steps", [(12, STEPS), (1000, MANY)])
def test_generated_r_matches(tmp_path, size, steps):
    frame = pd.DataFrame({"id": range(size), "name": [f"n{i}" for i in range(size)]})
    path, out = tmp_path / "data.csv", tmp_path / "out.csv"
    frame.to_csv(path, index=False)
    broom = run_engine(frame, steps, "pandas")

    def run():
        script = tmp_path / "script.R"
        script.write_text(generator(broom, "R").render_script(path.as_posix())
                          + f"\nwrite_csv(df_cleaned, {json.dumps(out.as_posix())})\n", encoding="utf-8")
        return subprocess.run([RSCRIPT, str(script)], capture_output=True, text=True, encoding="utf-8", timeout=300)

    done = run()
    assert done.returncode == 0, done.stderr
    assert ids(pd.read_csv(out)) == ids(broom.get_df())
    if size == 12:
        frame.head(6).to_csv(path, index=False)
        done = run()
        assert done.returncode != 0 and "row 7 does not exist" in done.stderr


def test_tsql_counts_the_rows_in_their_order(data):
    code = generator(run_engine(data, STEPS, "pandas"), "sql").generate_code()
    assert "ROW_NUMBER() OVER (ORDER BY [_db_row]) AS [_db_rn]" in code
    assert "WHERE NOT ([_db_rn] IN (1, 8) OR [_db_rn] BETWEEN 3 AND 5);" in code
    assert "IF (SELECT COUNT_BIG(*) FROM #s1) <= 7" in code


def test_tsql_refuses_too_many_places():
    size = 2 * tsql.MAX_ROW_ITEMS + 4
    big = pd.DataFrame({"id": range(size)})
    rows = list(range(0, size, 2))
    with pytest.raises(UntranslatableStepError, match="too many"):
        generator(run_engine(big, [("remove_rows", {"rows": rows})], "pandas"), "sql").generate_code()


@pytest.mark.integration
def test_generated_tsql_matches():
    from tests.sql_support import mssql_connection

    size = 2 * tsql.MAX_ROW_ITEMS
    big = pd.DataFrame({"id": range(size)})
    ranges = [[4 * i, 4 * i + 1] for i in range(size // 4)]  # the most ranges, then the most single rows
    left = size - 2 * len(ranges)
    steps = [("remove_rows", {"rows": ranges}), ("remove_rows", {"rows": list(range(0, left, 2))})]
    with mssql_connection() as connection:
        broom = run_engine(big, steps, "pandas")
        tables, script = run_tsql(connection, broom, big)
        assert ids(tables[0]) == ids(broom.get_df()), script
        with pytest.raises(Exception, match="does not exist"):
            run_tsql(connection, broom, big.head(100))


def test_a_saved_pipeline_removes_the_same_rows(data, tmp_path):
    broom = run_engine(data, STEPS, "pandas")
    path = tmp_path / "pipeline.json"
    broom.save_pipeline(str(path))
    assert load_pipeline(str(path))[1] == {"function": "remove_rows", "args": [], "kwargs": {"rows": [0, [2, 4], 7]}}
    again = Broom(pl.from_pandas(data))
    again.run_pipeline(path=str(path))
    assert normalize(again.get_df()) == normalize(broom.get_df())


# ---------------------------------------------------------------------------
# Trying steps on a sample
# ---------------------------------------------------------------------------

EDIT = {"function": "edit_cells", "kwargs": {"edits": [{"row": 3000, "column": "id", "old": 3000, "new": -1}]}}


@pytest.mark.parametrize("make", ENGINES, ids=ENGINE_IDS)
@pytest.mark.parametrize("step", [
    {"function": "remove_rows", "kwargs": {"rows": [3000]}},
    {"function": "remove_rows", "args": [[2, [900, 3000]]]},
    EDIT,
])
def test_positions_beyond_the_sample_are_not_errors(make, step):
    frame = make(pd.DataFrame({"id": range(5000)}))
    steps = [{"function": "filter_rows", "kwargs": {"where": "id != 1"}}, step,
             {"function": "sort_rows", "kwargs": {"by": ["id"]}}]
    if step is EDIT:
        steps[0] = {"function": "sort_rows", "kwargs": {"by": ["id"]}}
    report = check_steps(frame, steps)
    assert report.sampled and report.ok, report.first_error
    assert run_steps(Broom(frame), steps)  # and it runs on every row


@pytest.mark.parametrize("make", ENGINES, ids=ENGINE_IDS)
def test_every_row_is_still_checked_without_a_sample(make):
    frame = make(pd.DataFrame({"id": range(50)}))
    step = {"function": "remove_rows", "kwargs": {"rows": [60]}}
    assert check_steps(frame, [step]).steps[0].message == "remove_rows: row 60 does not exist (the data has 50 rows)"
    with pytest.raises(StepExecutionError, match="row 60 does not exist"):
        run_steps(Broom(frame), [step])


def test_a_wrong_step_is_an_error_on_a_sample_too():
    frame = pd.DataFrame({"id": range(5000)})
    for kwargs, message in (({"rows": [-1]}, "position >= 0"), ({}, "Missing required"), ({"row": [1]}, "Unknown")):
        check = check_steps(frame, [{"function": "remove_rows", "kwargs": kwargs}]).steps[0]
        assert check.status == "error" and message in check.message


def test_the_preview_keeps_every_position():
    frame = pd.DataFrame({"id": range(5000)})
    preview = preview_step(frame, "remove_rows", kwargs={"rows": [3000, 1]})
    assert preview.sampled and preview.approximate
    assert preview.step == {"function": "remove_rows", "args": [], "kwargs": {"rows": [1, 3000]}}
    assert len(preview.df) == 999 and ids(preview.df)[:3] == [0, 2, 3]
    assert len(preview_step(frame, "remove_rows", kwargs={"rows": [3000]}).df) == 1000
    with pytest.raises(ValueError, match="do not exist"):
        preview_step(frame, "remove_rows", kwargs={"rows": [1, 5000]})
