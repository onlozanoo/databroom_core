"""Dates written by both engines (1.0): ISO 8601 text in JSON, and in CSV and the clipboard the text pandas writes."""

import datetime as dt
import json
import warnings

import pandas as pd
import polars as pl
import pytest

from databroom.core import engine as eng
from databroom.core import file_io


def _dates(text):
    return pd.to_datetime(text, format="ISO8601")


def _pandas():
    return pd.DataFrame({
        "when": _dates(["2024-01-31 10:30", "2024-02-01 10:30:00.5", "2024-02-01 10:30:00.000001",
                        "2024-02-01 10:30:00.123456789", None]),
        "zone": _dates(["2024-01-31 10:30", "2024-01-31 00:00:00.25", None, None, None]).tz_localize("America/Bogota"),
        "length": pd.to_timedelta(["1 days 02:00:00", "0.5s", "-1h", "90061.001s", None]),
        "day": [dt.date(2024, 1, 31), dt.date(1999, 12, 1), None, None, None],
        "time": [dt.time(10, 30, 5), dt.time(1, 2, 3, 500), None, None, None],
        "number": [1.5, None, 3.0, 4.0, 5.0],
        "text": ["a", "b, c", None, "d", "e"],
    })


def _polars():
    return pl.from_pandas(_pandas()).with_columns(pl.col("day").cast(pl.Date))


ISO = [
    {"when": "2024-01-31T10:30:00", "zone": "2024-01-31T10:30:00-05:00", "length": "P1DT2H0M0S",
     "day": "2024-01-31", "time": "10:30:05", "number": 1.5, "text": "a"},
    {"when": "2024-02-01T10:30:00.500", "zone": "2024-01-31T00:00:00.250-05:00", "length": "P0DT0H0M0.500S",
     "day": "1999-12-01", "time": "01:02:03.000500", "number": None, "text": "b, c"},
    {"when": "2024-02-01T10:30:00.000001", "zone": None, "length": "-P0DT1H0M0S", "day": None, "time": None,
     "number": 3.0, "text": None},
    {"when": "2024-02-01T10:30:00.123456789", "zone": None, "length": "P1DT1H1M1.001S", "day": None, "time": None,
     "number": 4.0, "text": "d"},
    {"when": None, "zone": None, "length": None, "day": None, "time": None, "number": 5.0, "text": "e"},
]


def _json(df, tmp_path, name):
    path = tmp_path / f"{name}.json"
    with warnings.catch_warnings():
        warnings.simplefilter("error")  # no Pandas4Warning about the default date format
        file_io.write_file(df, str(path))
    return json.loads(path.read_text(encoding="utf-8"))


def _csv(df, tmp_path, name):
    path = tmp_path / f"{name}.csv"
    file_io.write_file(df, str(path))
    return path.read_text(encoding="utf-8").splitlines()  # pandas ends lines with the system's line break


@pytest.mark.parametrize("engine", ["pandas", "polars"])
def test_json_dates_are_iso_8601_text(tmp_path, engine):
    df = _polars() if engine == "polars" else _pandas()
    assert _json(df, tmp_path, engine) == ISO


def test_json_from_a_polars_frame_made_in_polars(tmp_path):
    df = pl.DataFrame({"at": [dt.datetime(2024, 1, 31, 10, 30), None], "day": [dt.date(2024, 1, 31), None],
                       "length": [dt.timedelta(minutes=90), None]})
    assert _json(df, tmp_path, "made") == [{"at": "2024-01-31T10:30:00", "day": "2024-01-31", "length": "P0DT1H30M0S"},
                                           {"at": None, "day": None, "length": None}]


def test_the_frame_given_is_not_changed(tmp_path):
    df = _pandas()
    _json(df, tmp_path, "pandas")
    pd.testing.assert_frame_equal(df, _pandas())


def test_duplicate_column_names():
    # pandas writes no JSON records with duplicate names, but the conversion itself goes by position
    df = pd.DataFrame([[pd.Timestamp("2024-01-31"), 1, dt.date(2024, 2, 1)]], columns=["a", "a", "b"])
    out = file_io._pandas_iso_dates(df)
    assert out.values.tolist() == [["2024-01-31T00:00:00", 1, "2024-02-01"]]
    assert list(out.columns) == ["a", "a", "b"]


def test_csv_dates_are_written_by_polars_as_pandas_writes_them(tmp_path):
    expected = _pandas().to_csv(index=False).splitlines()  # what pandas wrote before 1.0, and still writes
    assert _csv(_pandas(), tmp_path, "pandas") == expected
    assert _csv(_polars(), tmp_path, "polars") == expected
    # pandas 3 also gives the zone and duration columns the digits of their most precise value
    assert expected[1].startswith("2024-01-31 10:30:00.000000000,2024-01-31 10:30:00")
    assert ",1 days 02:00:00" in expected[1] and ",2024-01-31,10:30:05,1.5,a" in expected[1]


@pytest.mark.parametrize("values", [
    ["2024-01-31", "2024-02-01", None],  # only midnights: pandas writes only the date
    ["2024-01-31 10:30", "2024-02-01"],
    ["2024-01-31 10:30:00.25", None],
])
def test_csv_dates_follow_the_rules_pandas_applies_to_the_whole_column(tmp_path, values):
    frame = pd.DataFrame({"at": _dates(values), "n": range(len(values))})
    from_polars = _csv(pl.from_pandas(frame), tmp_path, "polars")
    assert from_polars == _csv(frame, tmp_path, "pandas")
    assert eng.is_polars(pl.from_pandas(frame))


def test_csv_bytes_and_polars_durations(tmp_path):
    lines = file_io.to_csv_bytes(_polars()).decode("utf-8").splitlines()
    assert lines == file_io.to_csv_bytes(_pandas()).decode("utf-8").splitlines()
    # polars alone cannot write a duration column to CSV; Databroom writes it as pandas does
    assert "-1 days +23:00:00" in lines[3]
