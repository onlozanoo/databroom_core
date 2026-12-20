"""Data profile (core/profiling.py): same results on pandas and polars, JSON-safe, on every row."""

import datetime as dt
import json
from decimal import Decimal

import numpy as np
import pandas as pd
import polars as pl
import pytest

from databroom.core.broom import Broom
from databroom.core.profiling import CATEGORIES, profile_data

ENGINES = ["pandas", "polars"]
SALES = pd.DataFrame({
    "id": [1, 2, 3, 4, 4],
    "amount": [10.0, None, 2.5, 7.5, 7.5],
    "city": ["Cali", "Bogotá", None, "Bogotá", "Bogotá"],
    "paid": [True, False, True, True, True],
    "day": pd.to_datetime(["2024-03-01", "2024-01-15", None, "2024-02-01", "2024-02-01"]),
})


def _engine(df, engine):
    return pl.from_pandas(df) if engine == "polars" else df.copy()


def _by_name(report):
    return {column.name: column for column in report.columns}


@pytest.mark.parametrize("engine", ENGINES)
class TestProfile:
    def test_whole_table(self, engine):
        report = profile_data(_engine(SALES, engine))
        assert (report.engine, report.rows, report.total_columns) == (engine, 5, 5)
        assert report.missing == 3
        assert report.missing_percent == pytest.approx(12.0)
        assert report.duplicate_rows == 1
        assert report.memory_bytes > 0

    def test_numbers(self, engine):
        columns = _by_name(profile_data(_engine(SALES, engine)))
        amount = columns["amount"]
        assert (amount.category, amount.missing, amount.missing_percent, amount.unique) == ("float", 1, 20.0, 3)
        assert (amount.min, amount.max, amount.mean, amount.top) == (2.5, 10.0, 6.875, [])
        assert (columns["id"].category, columns["id"].min, columns["id"].max) == ("integer", 1, 4)
        assert columns["id"].mean == pytest.approx(2.8)

    def test_text_booleans_and_dates(self, engine):
        columns = _by_name(profile_data(_engine(SALES, engine)))
        city = columns["city"]
        assert (city.category, city.unique, city.missing) == ("text", 2, 1)
        assert city.top == [{"value": "Bogotá", "count": 3}, {"value": "Cali", "count": 1}]
        assert (city.min, city.max, city.mean) == (None, None, None)
        assert columns["paid"].top == [{"value": True, "count": 4}, {"value": False, "count": 1}]
        day = columns["day"]
        assert (day.category, day.unique, day.min, day.max, day.mean) == (
            "datetime", 3, "2024-01-15", "2024-03-01", None)

    def test_ties_keep_the_order_of_appearance_and_top_limits_them(self, engine):
        df = _engine(pd.DataFrame({"t": ["z", "a", "m", "a", "z", "b"]}), engine)
        assert [item["value"] for item in profile_data(df, top=3).columns[0].top] == ["z", "a", "m"]
        assert profile_data(df, top=0).columns[0].top == []

    def test_nan_is_missing_and_equal_to_null(self, engine):
        values = [1.0, float("nan"), None, 1.0]
        df = pl.DataFrame({"x": values}) if engine == "polars" else pd.DataFrame({"x": values})
        report = profile_data(df)
        column = report.columns[0]
        assert (column.missing, column.unique, column.min, column.max, column.mean) == (2, 1, 1.0, 1.0, 1.0)
        assert report.duplicate_rows == 2

    def test_empty_tables_and_columns(self, engine):
        df = _engine(pd.DataFrame({"a": pd.Series([], dtype="int64"), "b": pd.Series([], dtype="object")}), engine)
        report = profile_data(df)
        assert (report.rows, report.missing_percent, report.duplicate_rows) == (0, 0.0, 0)
        assert [(c.unique, c.min, c.mean, c.top) for c in report.columns] == [(0, None, None, [])] * 2
        all_missing = _engine(pd.DataFrame({"x": [None, None], "n": [np.nan, np.nan]}), engine)
        assert [(c.missing_percent, c.unique) for c in profile_data(all_missing).columns] == [(100.0, 0)] * 2

    def test_to_dict_is_strict_json(self, engine):
        df = pd.DataFrame({
            "inf": [1.0, float("inf")], "when": pd.to_datetime(["2024-01-01 10:30", "2024-01-02"], format="mixed"),
            "utc": pd.to_datetime(["2024-01-01", "2024-01-02"]).tz_localize("UTC"),
            "cat": pd.Categorical(["a", "b"]), "span": pd.to_timedelta(["1h", "2h"]),
        })
        report = profile_data(_engine(df, engine)).to_dict()
        assert json.loads(json.dumps(report, allow_nan=False)) == report
        columns = {column["name"]: column for column in report["columns"]}
        assert columns["inf"]["max"] == "inf"
        assert columns["when"]["min"] == "2024-01-01T10:30:00"
        assert columns["utc"]["min"].startswith("2024-01-01T00:00:00")
        assert (columns["cat"]["category"], columns["span"]["category"]) == ("category", "other")
        assert columns["cat"]["top"][0] == {"value": "a", "count": 1}
        assert {column["category"] for column in report["columns"]} <= set(CATEGORIES)

    def test_every_row_is_read_and_the_data_is_unchanged(self, engine):
        df = _engine(pd.DataFrame({"n": range(5000)}), engine)
        broom = Broom(df)
        report = profile_data(broom)
        assert (report.columns[0].max, report.columns[0].unique) == (4999, 5000)
        assert broom.get_history() == [] and broom.get_df().shape == (5000, 1)


def test_values_that_cannot_be_compared():
    report = profile_data(pd.DataFrame({"tags": [["a"], ["a"], None], "n": [1, 1, 2]}))
    assert (report.columns[0].category, report.columns[0].missing, report.columns[0].unique) == ("mixed", 1, None)
    assert report.duplicate_rows is None
    nested = profile_data(pl.DataFrame({"tags": [["a"], ["a"], None], "n": [1, 1, 2]}))
    assert (nested.columns[0].category, nested.columns[0].unique, nested.columns[1].unique) == ("other", None, 2)
    json.dumps(nested.to_dict(), allow_nan=False)


def test_mixed_decimal_and_repeated_names():
    report = profile_data(pd.DataFrame({"m": [1, "a", "a"]}))
    assert (report.columns[0].category, report.columns[0].top[0]) == ("mixed", {"value": "a", "count": 2})
    decimals = profile_data(pl.DataFrame({"d": [Decimal("1.50"), Decimal("2.50")], "t": [dt.time(1), dt.time(2)]}))
    assert (decimals.columns[0].min, decimals.columns[0].mean) == (1.5, 2.0)
    assert decimals.columns[1].category == "other"
    repeated = profile_data(pd.DataFrame([[1, "x"], [2, "x"]], columns=["c", "c"]))
    assert [(c.name, c.category, c.unique) for c in repeated.columns] == [("c", "integer", 2), ("c", "text", 1)]


@pytest.mark.parametrize("top", [-1, 1.5, True])
def test_invalid_top(top):
    with pytest.raises(ValueError, match="top must be"):
        profile_data(SALES, top=top)
