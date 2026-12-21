# pandas and polars

Databroom runs every operation with pandas or with polars, and both engines give the same result: the same rows, the
same values and the same kind of column (integer, float, boolean, text, date, date and time, duration or category).
You choose the engine (`engine="pandas"` or `"polars"`), or Databroom does (`"auto"`): Excel files and files from 50 MB
open with polars, the rest with pandas (docs/benchmarks.md).

## How it is checked

`tests/core/test_engine_equivalence.py` runs every demo scenario of `core/guides.py` (at least one per operation,
`databroom list <op> --demo`) with both engines and compares:

- the data the step gives, value by value, and the kind of each column;
- the main data too, when the step stores its result as a dataset (`output=`);
- the error message of the scenarios that are meant to fail;
- the pandas and polars scripts generated from each run: they must give the kinds of the engine.

`tests/core/test_guides.py` and `databroom catalog --check` also run every example with both engines.

## Integer columns with missing values are float

A NumPy integer column cannot hold a missing value, so pandas holds integers with missing values as `float64`
(`1.0`, `NaN`). polars can keep them as integers with nulls. Since 1.0 Databroom gives these columns as float with
both engines (`float64` with pandas, `Float64` with polars):

- when it reads a file, and with the data it is given (`Broom(df)`, `add_dataset`);
- after every step, presets included: a left join without a match, `lag` and `lead`, `date_diff` with a missing
  date, `edit_cells` that empties a cell, `cast_types` to `int` with values that are not whole numbers, and so on;
- a pandas nullable integer column (`Int64`) with missing values becomes `float64` too. Without missing values it
  keeps its type.

An integer column stays integer when no value is missing. A column that had missing values stays float after the
rows with missing values are removed, as with pandas. Rolling windows (`rolling_sum`, `rolling_max`, ...) give float
with both engines, and so do the keys of `reconcile` when some row is only in the other dataset, because pandas gives
them so.

The generated scripts do the same. pandas and polars scripts include `missing_integers_as_float`, call it when they
read the data, and call it after the steps that can leave an integer column with missing values: with polars, every
step except the ones that only select, filter, sort, rename or reorder rows and columns; with pandas, `cast_types`
and your own functions. The R and SQL Server scripts keep the types of those languages.

**Before 1.0** polars kept such columns as integers with nulls. The values are the same; only the type changed: a
CSV written from the result shows `1.0` where it showed `1`. Pipelines saved by earlier versions still give the same
values (`tests/core/test_old_pipelines.py`).

## Dates in JSON, CSV and the clipboard

Since 1.0 both engines write the same text for dates, times, date-times and durations
(`tests/core/test_export_dates.py`):

| | JSON | CSV and the clipboard |
|---|---|---|
| Date-time | `2024-01-31T10:30:00`, `2024-01-31T10:30:00.500` | `2024-01-31 10:30:00` |
| With a time zone | `2024-01-31T10:30:00-05:00` (the local time and its offset) | `2024-01-31 10:30:00-05:00` |
| Date | `2024-01-31` | `2024-01-31` |
| Time | `10:30:05` | `10:30:05` |
| Duration | `P1DT2H0M0S`, `-P0DT1H0M0S` | `1 days 02:00:00`, `-1 days +23:00:00` |

- JSON uses ISO 8601. A fraction of a second takes 3, 6 or 9 digits, the fewest that keep it exact, and none for a
  whole second. Before 1.0, pandas wrote the number of milliseconds since 1970 (`1706697000000`), and polars wrote text
  with a space and no time zone conversion. pandas 4 will write ISO text by default too.
- CSV and the clipboard use the text the installed pandas writes, which is what pandas files held before 1.0: polars
  now writes the same. pandas applies its rules to the whole column (pandas 3 also to time zones and durations:
  `2024-01-31 10:30:00.000-05:00` when another value of the column has milliseconds). A date-time column whose times are all midnight is written as
  dates only, and every value of a column gets the fraction digits its most precise value needs
  (`2024-01-31 10:30:00.500` and `2024-02-01 08:00:00.000`). polars alone writes `2024-01-31T10:30:00.000000000` and
  cannot write durations to CSV.
- Dates inside lists or structs (polars) are written by polars as before.

Other CSV differences remain, because they do not change the values: booleans are `True` and `False` with pandas and
`true` and `false` with polars, and very small numbers are `1e-07` and `1e-7`. pandas ends lines with the system's line
break (`\r\n` on Windows), and polars always with `\n`.

## Known low-level differences

These differences do not appear in the test cases. They are listed in Spanish in `docs/coverage.md`:

- Python treats the characters `\x1c`-`\x1f` as spaces and polars does not (this affects `strip`).
- Regular expressions follow Python's syntax with pandas and Rust's with polars, so look-around and backreferences
  are rejected in patterns.
- The text of very large or very small numbers can differ (`1e+16` and `10000000000000000`).
- Reading dates with mixed formats in one column can differ.
- pandas has no date type without a time: dates are held as `datetime64` at midnight, and Databroom compares them as
  dates.
- The integer and float sizes can differ (`int32` and `int8` for the month of a date, for example). The kind is the
  same.
