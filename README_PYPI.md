# Databroom

Clean and prepare messy DataFrames from the CLI, an interactive GUI or Python, and export every step as
reproducible code: Databroom, pandas, polars, R (tidyverse) or SQL Server (T-SQL).

## Why Databroom?

**Manual pandas approach:**
```python
# 15+ lines of repetitive code
import pandas as pd
import unicodedata

df = pd.read_csv("messy_data.csv")
# Remove empty columns
df = df.loc[:, df.isnull().mean() < 0.9]
# Clean column names
df.columns = df.columns.str.lower().str.replace(' ', '_')
# Remove accents from text values
def clean_text(text):
    if pd.isna(text): return text
    return ''.join(c for c in unicodedata.normalize('NFKD', str(text))
                   if not unicodedata.combining(c))
for col in df.select_dtypes(include=['object']).columns:
    df[col] = df[col].apply(clean_text)
df.to_csv("clean_data.csv", index=False)
```

**Databroom approach:**
```bash
# One-liner equivalent, plus the script that reproduces it
databroom clean messy_data.csv --clean-all --output-file clean_data.csv --output-code clean.py
```

## Installation

```bash
pip install databroom            # engine, API and CLI
pip install "databroom[gui]"     # adds Databroom GUI, the visual workspace
```

Prefer a visual workspace, with projects, a full table and editable steps?
[Databroom GUI](https://pypi.org/project/databroom-gui/) is a parallel project built on this package:
`pip install "databroom[gui]"` (or `pip install databroom-gui`), then `databroom gui`.

## What's new in 1.0.2

Existing code, pipelines and scripts keep working, and Databroom GUI 1.0.2 needs this version. Results only change where
they were wrong: see the fixes at the end.

- **Workflows**: a graph of operations over several files, in one JSON file. Each file is cleaned on its own, joined or
  concatenated with others, and there can be as many results as needed. A workflow can have parameters, checks, branches
  (If, Switch), loops over groups, values or tables, parts that are used again and rules for when a step fails. It runs
  with `databroom.workflow` or `databroom workflow run`, within limits of memory and disk, and without computing again
  what did not change ([guide](https://github.com/onlozanoo/databroom_core/blob/main/docs/workflows.md)). Databroom GUI
  1.0.2 draws them.
- **The code of a workflow**: `databroom workflow code` writes it as a script or a notebook, with Databroom, pandas,
  polars, R or SQL Server. What a language cannot do is said, with its reason, and never written in another way.
- **Bundles**: `databroom workflow bundle` puts a workflow in one `.broomflow` file, with its data if you ask for it.
  `inspect` says what a file that you were sent has and needs, and `extract` takes it out once it is checked. Neither runs
  anything.
- **Comparing a dataset with a reference** (`databroom.validation`), **provisional**: structure, types, records by their
  key and values with tolerances. It is unfinished and its names, parameters and documents may still change in any
  version, so do not build on it yet.

Fixes in the results:

- With polars, `drop_duplicates` and `handle_missing` (`ffill`, `bfill`) with `order_by` put missing values first; now they
  go last, as with pandas.
- With pandas 3, a date compared with a list of texts (`day in ['2024-02-29']`) was never found.
- With polars, `join` failed with a table that only has its keys, and so did `in` with whole and decimal numbers together.
- A text with backticks inside an expression was changed: ``concat(name, ' `a` ')``.

Fixes in the generated scripts, which did not run or gave something else than the steps. Generate again those that use:

- **R**: a division by a number, `remove_n_rows`, the `unique` rule or `concat` side by side; the order of texts and the
  names of the months, which followed the language of the computer; dates of a Parquet file; a date compared with a text.
- **SQL Server**: a date compared with a text; `least`, `greatest` and `aggregate` with `sort_by` on texts, which followed
  the order of the server; `drop_duplicates` with `keep="last"` and `bfill`, with `order_by` and missing values.
- **pandas**: `filter_rows` with a condition without columns. On Windows, the Python scripts stopped when the table they
  print was sent to a file and had characters its encoding lacks.
- **R and SQL Server** now refuse a text or a date used as a condition, instead of failing when the script runs.

## What's new in 1.0.1

Additive: existing code, pipelines and generated scripts do not change.

- **Read a folder**: `databroom.core.folders.scan_folder(folder, recursive=, file_types=, pattern=)` lists the files
  Databroom can read without opening them, and `read_folder(...)` reads them, or the ones you choose, each into its own
  `Broom`. `options={"csv": {"sep": ";"}}` configures every file of a type and
  `file_options={"march.csv": {"sep": ","}}` a single one. With `errors="collect"` a file that fails does not stop the
  others.
- **Remove rows by hand**: `broom.remove_rows([3, [10, 19]])` removes the rows at those positions (from 0; a pair is a
  range with both ends), as a step that can be run again and is translated to every language. Only the positions are
  recorded: when a condition describes the rows, `filter_rows` is safer.
- **Comments on steps**: a pipeline step may have a `comment` in Markdown. It is kept when the pipeline runs and is
  saved again, written above the step's code in every language, and in notebooks it is a Markdown cell between the
  step's title and its code.
- **Fix**: `check_steps` and `preview_step`, which try steps on the first rows, reported an `edit_cells` step that
  changes a later row as an error.

## What's new in 1.0

The first stable version, with Databroom GUI 1.0. From 1.0 on, the public API, the operations and their parameters,
pipeline files, the CLI and the expression language keep working in every 1.x version
([compatibility policy](https://github.com/onlozanoo/databroom_core/blob/main/docs/compatibility.md)). Pipelines saved by every version since 0.5.0 load and give the same
result: they are part of the tests. Read the migration notes before upgrading: some results and requirements change.

- **A documented public API**: [docs/public-api.md](https://github.com/onlozanoo/databroom_core/blob/main/docs/public-api.md) lists the public modules, names and errors, and a
  test keeps them from changing by accident. New public homes: `databroom.core.cells` (`cell_value`,
  `parse_cell_text`, `cell_parser`) and `engine.schema(df)`; the old paths still work. New on `Broom`:
  `original_shape`, `dataset_sources()` and `remove_dataset(alias)`, and `load_report` is now read-only;
  `execution.register_datasets` is public.
- **The Streamlit interface is retired**: `pip install "databroom[gui]"` installs Databroom GUI 1.x, and
  `databroom gui [--port] [--no-browser]` opens it. Where each feature of the old interface went:
  [docs/migrating-from-streamlit.md](https://github.com/onlozanoo/databroom_core/blob/main/docs/migrating-from-streamlit.md); the Learn tab is now
  `databroom list <operation> --demo`.
- **pandas and polars give the same results**: every demo of every operation runs with both engines, and with the
  pandas and polars scripts Databroom writes, and must give the same data and types ([docs/engines.md](https://github.com/onlozanoo/databroom_core/blob/main/docs/engines.md)).
- **Benchmarks** of both engines reading CSV, Parquet and Excel and running a typical pipeline, from 1,000 to 5 million
  rows ([docs/benchmarks.md](https://github.com/onlozanoo/databroom_core/blob/main/docs/benchmarks.md)). polars was faster in every measurement from 10,000 rows.
- **Continuous integration**: the tests run on Linux with Python 3.10 to 3.13, on Windows, and with the oldest
  versions of the dependencies that Databroom allows.

### Migration notes

- **Python 3.10 or later** (0.9 allowed 3.8).
- **Higher minimum versions**, the oldest the tests pass with: pandas 2.1, numpy 1.22.4, pyarrow 16, typer 0.13,
  openpyxl 3.0.10 and unidecode 1.3.2 (polars stays at 1.37). Databroom no longer requires setuptools.
- **Integer columns with missing values are float with both engines.** pandas already held them as float; polars now
  does too, after reading, after every step and in the generated pandas and polars scripts. A polars result that had
  an integer column with missing values now has `Float64` there.
- **Excel files open with polars** when the engine is automatic, at any size: polars read them 15 to 26 times
  faster in the benchmarks (1,000 to 1 million rows). Other files keep the 50 MB threshold, and `engine="pandas"`
  still uses pandas.
  `engine.select_engine` has a new optional parameter, `file_type`.
- **Dates in JSON files are ISO 8601 text** with both engines (`2024-01-31T10:30:00`, `2024-01-31`, durations as
  `P1DT2H0M0S`). pandas wrote the number of milliseconds since 1970. In CSV files and the clipboard, polars now
  writes dates as pandas does (`2024-01-31 10:30:00`), so CSV files written with pandas do not change.
- **The `[gui]` extra** installs `databroom-gui>=1.0,<2` instead of Streamlit and ydata-profiling. The `databroom gui`
  options `--max-upload-mb` and `--verbose` are gone, and a demo deployed from `databroom/gui/app.py` stops working.
- `databroom --version` says `unknown` when the package metadata cannot be found (it said `0.3.0`).

## What's new in 0.9.3

Fixes, with the Databroom GUI 0.4.3. Pipelines saved by earlier versions keep working, except the one case in the last
point, and the requirements change in one point.

- **JSON Lines**: pandas reads `.ndjson` and `.jsonl` files, and `.json` files with one object per line, as polars did
  (it failed with "Trailing data"). A `.ndjson` file of a single line is read as lines by both engines.
- **When polars cannot read a file**: `broom.load_report.fallback_used` and `fallback_reason` also say so when only some
  rows were read (`nrows`); there is no temporary Parquet file then (`temp_parquet_path` is `None`).
- **Scripts**: the generated pandas and polars scripts are the same in every run (the order of some sets changed).
- **Requires polars 1.37 or later**, the first version that passes the tests: older versions lack functions Databroom
  uses or count some rows differently. Samples of the first rows keep only their own memory with any version.
- **Changes in what is computed**: in expressions (`derive`, `filter_rows`, `case_when`...), `*` multiplies numbers
  only. With pandas, a text times a number repeated the text (`"ab" * 2` gave `"abab"`); polars, R and SQL Server
  reject it, and now pandas does too, with a message that suggests `cast_types`.

## What's new in 0.9.2

Your own operations, pickle files and a fix of the empty threshold (with the Databroom GUI 0.4.2). Pipelines saved by
earlier versions keep working; what is read changes in one case, see the last point.

- **Your own operations**: `broom.apply_function(func, **params)` runs a Python function (or its file, or its text) as
  a step; its parameters, from the signature, are the fields of a form (`databroom.custom.Column`, `Columns`,
  `NewColumn`). A pipeline carries the function's code and only runs it with `run_pipeline(..., trust_code=True)` or
  `databroom run --trust-code`. **Macros** (`broom.apply("macro", definition=..., params=...)`) save several steps as
  one, with the fields they ask for. Databroom, pandas and polars scripts include the functions; a macro writes its
  steps in the five languages.
  See [docs/custom-operations.md](https://github.com/onlozanoo/databroom_core/blob/main/docs/custom-operations.md).
- **Empty threshold**: `clean_rows(empty_threshold=)` and `clean_all(empty_threshold=)`, and `--empty-threshold` now
  also works with `--clean-rows`, `--clean-all` and `--remove-empty-cols` (it was ignored).
- **Pickle files**: the Databroom, pandas and polars scripts of a pickle source read it (they used `read_csv`); R says
  that it cannot. `databroom convert data.pkl --trust-pickle` writes it as Parquet, and
  `file_io.read_pickle_table(path, trust_pickle=True)` gives its table without changing its library.
- **Changes in what is read**: with pandas, the data kept in the index of a pickle or Parquet file are now the last
  columns of the table, as polars already gave them for Parquet (they were hidden and lost when the data was written).
  Row numbers are not data and are still dropped. Column names of several levels in a pickle are joined with `_`.

## What's new in 0.9.1

Large files and a quick look at the data, for scripts and for front ends (such as the Databroom GUI 0.4.1). Additive:
existing code and pipelines keep working, and generated scripts do not change.

- **Work on some rows of a file**: `Broom.from_file(..., nrows=100_000, take="first" | "last" | "random", seed=0)`
  gives exactly those rows, in the order of the file, for every file type and both engines. `file_io.count_rows`
  tells how many rows a file has without loading it (`None` when only reading it whole would tell).
- **Profile**: `databroom.core.profiling.profile_data(data)` gives rows, missing cells, duplicate rows and memory
  and, per column, its type, missing and distinct values, minimum / maximum / mean or most frequent values. Same
  figures with pandas and polars.
- **States of the history**: `Broom.at(n)` gives the state after n steps as another `Broom`, `Broom.rewind(n)` goes
  back to it, and `Broom.limit_states(mb)` limits the memory of the earlier states: those released are computed
  again when needed. With pandas 3, states share the columns a step does not change, as they already did with polars.

## What's new in 0.9

Better generated code, for front ends that show and export it (such as the Databroom GUI 0.4). Additive:
existing code and pipelines keep working.

- **Scripts read the data the way it was read**: `CodeGenerator.render_script(..., source={"file_type",
  "read_options"})` makes the Databroom, pandas, polars and R scripts repeat the separator, the encoding and the
  Excel sheet, for the main file and for named datasets (`READ_OPTIONS` lists them, so callers can warn about any
  other option). The pandas / polars helpers fall back to latin-1 like Databroom does, and R reads the main file
  by its type (Excel, JSON, Parquet) instead of always with `read_csv`. Without `source=` the output is unchanged.
- **Step lines**: after `render_script`, `CodeGenerator.step_spans` gives `(step, first_line, last_line)` for each
  operation the script repeats, in every language (chained Databroom and R steps included), so an interface can
  point at the code of one step.
- **Jupyter notebooks**: `CodeGenerator.render_notebook(...)` returns an nbformat 4 notebook (JSON text, no new
  dependency): a setup cell, then a markdown heading and a code cell per step, and a summary cell. Python kernel
  for Databroom / pandas / polars, `ir` for R; running its cells in order gives the script's result. T-SQL has
  none.
- The Databroom script writes one chained method per line.

## What's new in 0.8

History & Execution, for front ends that edit a pipeline after the fact (such as the Databroom GUI 0.3). Additive:
existing code and pipelines keep working.

- **History editing** (`databroom.core.history`): `insert_step`, `replace_step`, `move_step`, `set_enabled`,
  `remove_step` and `truncate` edit a list of pipeline v2 steps without changing it and return
  `HistoryChange(steps, first_affected)`; states before `first_affected` stay valid.
- **Execution** (`databroom.core.execution`): `run_steps(..., start=k)` resumes from an already computed state
  (same result as running every step again); `check_steps(data, steps)` reports each step as ok / error /
  disabled / not_run with the columns it leaves, so a change that breaks a later step is shown, never hidden;
  `run_steps(..., datasets=...)` registers the datasets that `join` / `concat` use.
- **Manual cell edits**: the `edit_cells` operation records edits `{row, column, old, new}` as one reproducible
  step (row = position; the step fails when the cell no longer holds `old`, it never edits another value). It
  is translated to pandas, polars and R; `cell_value`, `parse_cell_text` and `cell_parser` help interfaces read
  and parse typed values.
- **Snapshots** (`databroom.core.snapshots`): `write_snapshot(df, path)` freezes a DataFrame as Parquet and
  returns its SHA-256, shape and schema; dataset sources may carry that `sha256`, checked whenever the dataset is
  loaded or a saved pipeline runs, so a pipeline never reads a changed input silently.
- **Fixes**: `cast_types` treats the pandas 3 `str` dtype as text (it returned missing values); generated R
  scripts read Parquet and Excel named datasets with `arrow` / `readxl` (they used `read_csv`); generated
  scripts write file paths as escaped string literals (Windows paths such as `C:\Users\...` broke them).

## What's new in 0.7.1

Additive release for front ends such as the Databroom GUI (no behaviour changes):

- **`databroom.core.execution`**: `run_steps(broom, steps, until=None)` runs pipeline steps in order, skipping
  steps with `"enabled": false` and stopping before step `until`; failures raise `StepExecutionError` with the
  step index. `preview_step(data, function, args, kwargs, sample_rows=1000)` runs one operation on the first rows
  without changing the data or its history.
- **`row_local` operation flag**: `OperationSpec.row_local` (also in `describe()`) tells whether a preview on the
  first rows shows exactly what those rows become (filters, column maps, renames...) or is only approximate
  (sorting, duplicates, aggregates, windows, data-dependent thresholds).
- **Form metadata**: `Param.to_dict()` now also returns `min`, `max`, `must_exist` and `ui`.

## What's new in 0.7

- **Streamlit is optional** (breaking): `pip install databroom` installs the engine, API and CLI only.
  The Streamlit GUI and ydata-profiling moved to the `[gui]` extra; `databroom gui` explains how to add them.
  The engine, registry and code generators never import Streamlit (covered by tests).
- **`src/` layout**: the package now lives in `src/databroom`. Imports are unchanged.
- **Debug log is opt-in**: importing or using Databroom no longer creates a `logs/` folder. Set
  `DATABROOM_DEBUG=1` to write the debug log (to `DATABROOM_LOG_DIR`, default `logs`).
- **Ready for external front ends**: the operation registry, pipeline v2 steps and `Broom.apply` are used by
  the new Databroom GUI (React + FastAPI) through the public Python API.

## What's new in 0.6

- **Delimited text files**: `.txt` and `.tsv` are read as delimited text. `.tsv` uses tab, and the
  separator of a `.txt` file is detected (comma, semicolon, tab or pipe). Works in the API, the CLI, Parquet
  conversion and named datasets, and the generated code passes the separator used.
- **Custom separator in the GUI**: `.txt` / `.tsv` uploads, with the detected separator pre-selected and a
  choice of comma, semicolon, tab, pipe, space or any single character.
- **Column types in the GUI**: the Current Data table shows each column's data type in its header.

## What's new in 0.5

- **Operation catalog**: 51 operations for selection, cleaning, standardization, structure, joins and
  concatenation, aggregation, time series, transformations and validation, covering a 44-item data
  preparation and validation catalog (`databroom catalog`).
- **Code export to five targets**: Databroom, pandas, polars, R (tidyverse) and SQL Server (T-SQL). A step
  that cannot be translated with the same semantics stops the script instead of producing different results.
- **pandas or polars engine**: picked automatically (Excel files and files from 50 MB open with polars), or forced
  with `--engine`. Both give the same results ([engines](docs/engines.md), [benchmarks](docs/benchmarks.md)). Parquet input/output and `databroom convert` for much faster reloads.
- **Safe expressions** for filters, derived columns, conditional rules and validations (whitelisted syntax,
  never `eval`).
- **Named datasets** for joins, reconciliations and referential integrity checks.
- **GUI "Learn" tab**: an interactive example of every operation on demo data, with the result highlighted
  and the equivalent code in every language.
- **GUI in English or Spanish**: switch at the top of the sidebar, or open it with `?lang=es`.

## Quick Start

### Command Line Interface

```bash
# Full cleaning pipeline
databroom clean data.csv --clean-all --output-file cleaned.csv

# Any catalog operation, repeatable, with JSON parameters
databroom clean loans.csv \
  --step 'filter_rows={"where": "balance > 0 and segment in [\"retail\", \"sme\"]"}' \
  --step 'derive={"expressions": {"ead": "balance * ccf"}}' \
  --output-file clean.csv

# Join with another file registered as a named dataset
databroom clean loans.csv --dataset clients=clients.csv \
  --step 'join={"other": "clients", "on": ["client_id"], "how": "left"}' -o joined.csv

# Generate the same steps as polars, R or SQL Server code
databroom clean data.csv --clean-all --output-code clean.R --lang r
databroom clean loans.csv --step 'filter_rows={"where": "balance > 0"}' --output-code clean.sql --lang sql

# Discover operations (with runnable demos)
databroom list
databroom list handle_missing --demo

# Open Databroom GUI (pip install "databroom[gui]")
databroom gui
```

### Python API

```python
from databroom import Broom

broom = Broom.from_file("loans.csv")          # CSV, TSV, Excel, JSON, Parquet
broom.clean_columns()
broom.handle_missing(strategy="median", columns=["balance"], group_by=["segment"])
broom.filter_rows(where="days_past_due < 90")
broom.validate(checks=[{"type": "unique", "columns": ["loan_id"]}], mode="summary", output="quality")

df = broom.get_df()
report = broom.get_dataset("quality")
broom.save("clean.parquet")
```

## CLI commands

| Command | What it does |
|---|---|
| `databroom clean` | Apply operations to a file, save the result, the generated code and the pipeline |
| `databroom run` | Run a saved pipeline (JSON) on another file |
| `databroom convert` | Convert a data file to Parquet |
| `databroom workflow` | Run a graph of operations over several files (`run`), write its code (`code`), or put it in one file and open it (`bundle`, `inspect`, `extract`) |
| `databroom list` | List operations by category, or explain one (`--demo` runs its examples) |
| `databroom catalog` | Show the 44-item coverage catalog (`--check` runs every example on both engines) |
| `databroom gui` | Open Databroom GUI, when installed (`--port`, `--no-browser`) |

Common `clean` options:

```bash
# Smart operations
--clean-all / --clean-columns / --clean-rows
--promote-headers --promote-headers-row-index 1 --promote-headers-keep-row

# Catalog operations and datasets
--step 'name={"param": value}'   # repeatable
--dataset alias=path            # repeatable

# Engine
--engine auto|pandas|polars --save-parquet

# Output
--output-file clean.csv         # CSV, Excel, JSON or Parquet
--output-code script.py         # generated code
--lang py|pandas|polars|r|sql   # code language
--pipeline-file pipeline.json   # reusable pipeline
```

## Visual workspace

```bash
pip install "databroom[gui]"
databroom gui
```

[Databroom GUI](https://pypi.org/project/databroom-gui/) opens in the browser and runs on your computer: projects, a
full editable table, an editable history, profiles, your own operations and the code of every step in five languages.
Until 0.9 `databroom gui` opened a simpler Streamlit interface, retired in 1.0
([where each feature is now](https://github.com/onlozanoo/databroom_core/blob/main/docs/migrating-from-streamlit.md)).

## Method Chaining

```python
from databroom import Broom

df = (Broom.from_csv("messy_data.csv")
      .promote_headers(row_index=1)
      .clean_columns(empty_threshold=0.8)
      .clean_rows(snakecase=False)
      .get_df())
```

## License

MIT License - see LICENSE file for details.
