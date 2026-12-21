# Migrating from the Streamlit interface

Until 0.9, `pip install "databroom[gui]"` added a Streamlit interface to this package and `databroom gui` opened it.
Databroom 1.0 retired that interface. Its place is taken by **[Databroom GUI](https://github.com/onlozanoo/databroom_gui)**,
a separate package built on this one: projects, a full editable table, an editable history, profiles, your own
operations and the code of every step in five languages. It runs on your computer and opens in the browser.

The engine, the Python API, the command line, pipelines and generated code do not change.

## What to run now

| Until 0.9 | From 1.0 |
|---|---|
| `pip install "databroom[gui]"` (Streamlit and ydata-profiling) | `pip install "databroom[gui]"` installs Databroom GUI (`databroom-gui>=1.0,<2`); `pip install databroom-gui` does the same |
| `databroom gui` | `databroom gui` opens Databroom GUI; `databroom-gui` too |
| `databroom gui --port 8502` | `databroom gui --port 8502` (the default port is the GUI's, 8765) |
| `databroom gui --no-browser` | `databroom gui --no-browser` |
| `databroom gui --max-upload-mb 20480` | Removed: Databroom GUI reads files from your disk, without uploading them, so there is no upload limit |
| `databroom gui --verbose` | Removed: Databroom GUI writes its own log |
| The `databroom_gui` program (installed by the `[gui]` extra) | Removed: the program of Databroom GUI is `databroom-gui` |
| `DATABROOM_MAX_UPLOAD_MB` | No longer read |

Without Databroom GUI installed, `databroom gui` says how to install it and ends with exit code 1.

## Where each feature is

The [parity check of Databroom GUI](https://github.com/onlozanoo/databroom_gui/blob/main/docs/legacy-parity.md) compares
every feature of the Streamlit interface with the new one. In short:

| Streamlit interface | Databroom GUI |
|---|---|
| Upload CSV / TSV / TXT, Excel, JSON, Parquet; separator, encoding, sheet, preview | **Import**: an in-app file browser (files are linked or copied into the project, not uploaded), the same options and a live preview of the first 50 rows |
| Re-configure the import (the steps were dropped) | **Import → Read options…**: the steps are kept and run again, and the change can be undone |
| Pickle files after "I trust this file" | The same confirmation; the file is read once, in a separate process, and kept in the project as Parquet |
| Engine (auto / pandas / polars) | In the import dialog, per dataset; the default in Settings |
| Notice when polars cannot read a file, with a download of the Parquet | A notice with the reason and **Save a Parquet copy in the project** |
| Current data: table, types, rows, columns | A full table with types and missing values per column, selection, copy, editing cells and pasting (as reproducible steps) |
| Metrics, data info (ydata-profiling report) | **Profile** and **Schema** tabs (types, missing, distinct and frequent values, minimum, maximum, mean, duplicates, memory). Distributions, correlations and outliers: the Data Profiling module (1.2) |
| Operations as forms, Clean All, reorder columns | Every operation of the catalog as a form with a preview of the step |
| Join / concat with additional datasets | **Combine**, with the other datasets of the project frozen as Parquet snapshots |
| Validation and its results tab | The Data Validation module (1.4); meanwhile `validate` and `reconcile` run from the API, the CLI and pipelines |
| Step back, reset | Undo and redo, steps that can be edited, reordered, disabled and removed, and a new dataset from any earlier state |
| History, pipelines (load / save) | The steps panel; pipelines saved in the project or exported, applied to other datasets |
| Download the data (CSV, Parquet) and the code | **Export data** (CSV, Excel, JSON, Parquet) and the **Code** module (Databroom, pandas, polars, R, SQL Server, notebooks) |
| "Learn" tab | `databroom list <operation> --demo` runs the same examples in the terminal; the forms of Databroom GUI show each operation's description and the help of its parameters |
| "Reload Broom" (a developer helper) | Not needed: the operations come from the Core catalog when the GUI starts |
| English / Spanish | English / Spanish, and light and dark themes |

## Hosted demo

The README of 0.9 linked a demo of the Streamlit interface (`databroom.streamlit.app`). A deployment that runs
`databroom/gui/app.py` from this repository stops working with 1.0, because that file no longer exists.
