<p align="center">
  <img src="assets/logo.svg" width="96" height="96" alt="Databroom logo">
</p>

<h1 align="center">Databroom</h1>

<p align="center">
  <em>Clean DataFrames from the <strong>command line</strong>, from <strong>Python</strong> or from a <strong>visual interface</strong>,<br>
  and get reproducible <strong>Python</strong>, <strong>R</strong> and <strong>SQL Server</strong> code for every step.</em>
</p>

<p align="center">
  <a href="https://pypi.org/project/databroom/"><img src="https://badge.fury.io/py/databroom.svg" alt="PyPI version"></a>
  <a href="https://www.python.org/downloads/"><img src="https://img.shields.io/badge/python-3.10+-blue.svg" alt="Python 3.10+"></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-MIT-green.svg" alt="MIT License"></a>
</p>

> **Two parallel projects.** This repository is **Databroom Core**: the engine, the Python API, the command line and
> the code generators. If you prefer a visual workspace with projects, a full table and editable steps, use
> **[Databroom GUI](https://github.com/onlozanoo/databroom_gui)**, built on top of this package. Each has its own
> repository, versions and PyPI package; see [The Databroom projects](#-the-databroom-projects).

## 📑 Table of Contents

- [🧭 The Databroom projects](#-the-databroom-projects)
- [🆚 Why Databroom?](#-why-databroom)
- [🚀 Quick Start](#-quick-start)
  - [Installation](#installation)
  - [Command Line Interface](#command-line-interface)
  - [Programmatic API](#programmatic-api)
  - [Visual interfaces](#visual-interfaces)
- [✨ Features](#-features)
- [🧰 Available Operations](#-available-operations)
  - [Original cleaning operations](#original-cleaning-operations)
  - [CLI Parameters](#cli-parameters)
- [📊 Example Workflows](#-example-workflows)
- [🏗️ Architecture](#️-architecture)
- [🛠️ Development](#️-development)
- [📈 Project Status](#-project-status)
- [🤝 Contributing](#-contributing)
- [📄 License](#-license)
- [🔗 Links](#-links)

---

## 🧭 The Databroom projects

| | Databroom Core (this repository) | [Databroom GUI](https://github.com/onlozanoo/databroom_gui) |
|---|---|---|
| **What it is** | The cleaning engine: Python API, CLI and code generators | A local web app on top of that engine |
| **Use it to** | Automate, schedule, or clean inside your own scripts | Explore a file, try steps and see their effect |
| **Install** | `pip install databroom` | `pip install databroom-gui` (installs Core too) |
| **Start** | `databroom clean data.csv --clean-all` | `databroom-gui` |
| **Python** | 3.10+ | 3.10+ |

They are developed side by side. Core works on its own and never depends on the GUI; the GUI runs every operation through
Core's public Python API. Pipelines are shared: save the steps in the GUI and run them here with `databroom run`, or the
other way round.

---

## 🆚 Why Databroom?

### **The Problem: Manual Data Cleaning is Tedious**

**With pandas (manual approach):**
```python
# Pandas approach: ~50 lines of code
import pandas as pd
import unicodedata
import numpy as np

df = pd.read_excel("survey_data.xlsx")

# Remove empty columns
empty_threshold = 0.8
df = df.dropna(axis=1, thresh=int(empty_threshold * len(df)))

# Remove empty rows  
df = df.dropna(how='all')

# Fix column names
df.columns = df.columns.str.lower()
df.columns = df.columns.str.replace(' ', '_')
df.columns = df.columns.str.replace('[^a-z0-9_]', '', regex=True)

# Normalize text in all string columns
def clean_text(text):
    if pd.isna(text) or not isinstance(text, str):
        return text
    # Remove accents
    text = unicodedata.normalize('NFKD', text)
    text = ''.join(c for c in text if not unicodedata.combining(c))
    return text

string_columns = df.select_dtypes(include=['object']).columns
for col in string_columns:
    df[col] = df[col].apply(clean_text)

df.to_csv("cleaned_survey.csv", index=False)
```

**Databroom approach:**
```bash
databroom clean survey_data.xlsx \
  --clean-all \
  --empty-threshold 0.8 \
  --output-file cleaned_survey.csv \
  --output-code survey_cleaning.py \
  --verbose
```

**Result:** one command that also writes a reproducible script.

### **The Benefits**

| Feature | Manual Pandas | Databroom |
|---------|---------------|-----------|
| **Lines of code** | ~20+ lines | 1 command |
| **Time to implement** | 10-15 minutes | 10 seconds |
| **Error prone** | High (manual logic) | Low (tested operations) |
| **Reproducible** | Need to save script | Auto-generates code |
| **Cross-language** | Python only | Python, R and SQL Server output |
| **GUI option** | No | Yes ([Databroom GUI](https://github.com/onlozanoo/databroom_gui)) |
| **Parameter tuning** | Manual coding | CLI flags & GUI sliders |

### **When to Use Databroom**

✅ **Perfect for:**
- **🤖 Full automation** - Transform your entire data cleaning pipeline into a single command
- Quick data exploration and cleaning
- Batch processing multiple files
- Learning data cleaning best practices
- Generating reproducible cleaning scripts
- Teams needing consistent data preprocessing
- Converting workflows between Python, R and SQL Server

---

## 🚀 Quick Start

### Installation

Databroom needs Python 3.10 or newer. 0.9 was the last version for Python 3.8 and 3.9: `pip` picks it there.

```bash
# Engine, API and CLI
pip install databroom

# Verify installation
databroom --version

# Optional: the visual workspace (a separate package, see "Visual interfaces")
pip install databroom-gui
```

### Command Line Interface

Clean your data files instantly with powerful CLI commands:

```bash
# Smart clean everything (recommended)
databroom clean data.csv --clean-all --output-file clean.csv

# Column cleaning with custom threshold
databroom clean messy.xlsx --clean-columns --empty-threshold 0.8 --output-file cleaned.xlsx

# Complete cleaning pipeline with code generation
databroom clean survey.csv --clean-all --output-code cleaning_script.py --lang python

# Generate R/tidyverse code
databroom clean data.csv --clean-rows --output-code analysis.R --lang r

# Advanced options with verbose output
databroom clean dataset.json --clean-all --no-snakecase --verbose --info

# List all available operations
databroom list
```

### Programmatic API

Use Databroom directly in your Python scripts:

```python
from databroom import Broom, CodeGenerator

broom = Broom.from_file("orders.csv")
(broom
    .clean_columns(empty_threshold=0.1)
    .drop_duplicates()
    .handle_missing("median", columns=["unit_price"])
    .derive({"total": "unit_price * units"}))

df = broom.get_df()                       # the cleaned DataFrame (pandas or polars)
broom.save_pipeline("clean_orders.json")  # the steps, to run them on other files

# The script that reproduces it: "python", "pandas", "polars", "r" or "sql"
generator = CodeGenerator("pandas")
generator.load_history(broom.get_history())
generator.export_code("clean_orders.py")
```

Use your own functions as steps, or save several steps as one ([docs/custom-operations.md](docs/custom-operations.md)):

```python
import pandas as pd
from databroom.custom import Column

def clean_phone(df: pd.DataFrame, column: Column, prefix: str = "+57") -> pd.DataFrame:
    df[column] = prefix + df[column].astype(str).str.replace(r"\D", "", regex=True)
    return df

broom.apply_function(clean_phone, column="phone")   # works on pandas and polars data
broom.save_pipeline("clean_orders.json")            # the pipeline carries the function's code

# A pipeline with someone's code only runs when you say you trust it
Broom.from_file("orders_2025.csv").run_pipeline(path="clean_orders.json", trust_code=True)
```

Try the steps on part of a large file first, and look at the data without changing it:

```python
from databroom.core.file_io import count_rows
from databroom.core.profiling import profile_data

count_rows("orders.csv")                                              # without loading the file
sample = Broom.from_file("orders.csv", nrows=1000, take="random")     # or "first", "last"
profile = profile_data(sample)                                        # types, missing, unique, min, max, mean...
```

Read every data file of a folder, with one configuration per type and exceptions per file:

```python
from databroom.core.folders import read_folder, scan_folder

scan_folder("sales", recursive=True).files                            # what can be read, without opening it
load = read_folder("sales", recursive=True,
                   options={"csv": {"sep": ";"}, "excel": {"sheet_name": "Data"}},
                   file_options={"2025/march.csv": {"sep": ","}})
load.brooms["2025/march.csv"].clean_columns()                         # one Broom per file
```

### Visual interfaces

**[Databroom GUI](https://github.com/onlozanoo/databroom_gui)** is the visual workspace of the family: projects, a full
table with editable cells, steps you can edit, reorder or undo, snapshots, and a module with the generated code.

```bash
pip install "databroom[gui]"   # or: pip install databroom-gui
databroom gui                  # or: databroom-gui
```

See it in light and dark in its [screenshots](https://github.com/onlozanoo/databroom_gui#-screenshots).

Until 0.9 this package also included a simpler Streamlit interface. Version 1.0 retired it: `[gui]` and
`databroom gui` now install and open Databroom GUI. [docs/migrating-from-streamlit.md](docs/migrating-from-streamlit.md)
says where each of its features is now. Its **🎓 Learn** tab lives on in the terminal: `databroom list <operation>
--demo` runs an example of every operation, with the result and the changes.

---

## ✨ Features

### **🖥️ Command Line Interface**
- **Instant cleaning** with intuitive flags and parameters
- **Batch processing** capabilities for multiple files
- **Code generation** in Python (Databroom, plain pandas, plain polars), R/tidyverse and SQL Server (T-SQL)
- **Any catalog operation** with `--step 'operation={json}'` and named datasets with `--dataset alias=path`
- **Flexible output** formats (CSV, Excel, JSON, Parquet, clipboard)
- **Rich help** system with examples and colored output
- **Verbose mode** for detailed operation feedback

### **⚙️ Programmatic API**
- **Chainable methods** for fluent data cleaning workflows
- **One loader for every file type** (`from_file()`: CSV, TXT, TSV, Excel, JSON and JSON Lines (`.ndjson` / `.jsonl`,
  one object per line), Parquet), whole or only some rows; pickle files only with your permission (`trust_pickle=True`),
  because reading one can run code
- **pandas or polars** (1.37 or later), chosen by you or automatically (Excel files and files from 50 MB open with
  polars, [docs/benchmarks.md](docs/benchmarks.md)), with the same results ([docs/engines.md](docs/engines.md)). When
  polars cannot
  read a file, pandas reads it and `broom.load_report` says so (`fallback_used`, `fallback_reason`), also when only
  some rows were read
- **Editable history**: go back to any state, and insert, replace, move or disable steps
- **Profile** of a dataset: types, missing, unique and most frequent values, minimum, maximum and mean
- **Pipelines**: save the steps as JSON and run them on other data, from Python, the CLI or the GUI
- **Your own operations**: Python functions (they only run with your permission) and macros that join several steps

### **🔄 Code Generation**
- **Complete scripts** with imports, file loading, and execution
- **Same file reading**: scripts read the data file and named datasets the way they were read (file type,
  separator, encoding, Excel sheet): `render_script(source={"file_type": "excel", "read_options": {"sheet_name": "Data"}})`
- **Five targets**: Databroom API, plain pandas, plain polars, R/tidyverse and SQL Server (T-SQL)
- **Step lines**: after `render_script`, `generator.step_spans` lists `(step, first_line, last_line)` for every
  step, so an editor can highlight the code of one step (chained Databroom and R steps get a line each)
- **Jupyter notebooks**: `render_notebook(...)` returns the same code as an nbformat 4 notebook (setup cell, one
  markdown + code cell per step, summary); Python kernel for the Python targets, IRkernel (`ir`) for R
- **Faithful by design**: steps that cannot be translated with the same semantics are reported, never
  silently changed (see [docs/coverage.md](docs/coverage.md))
- **Template system** for customizable output formats
- **Reproducible workflows** that can be shared and version controlled

---

## 🧰 Available Operations

Databroom covers a catalog of 44 data preparation and validation operations (selection, cleaning,
standardization, structure, integration, aggregation, time series, transformation and validation)
through 53 operations (`databroom list`). Every operation runs on pandas and polars, is stored in
JSON pipelines and is exported to the code targets that can express it faithfully.

- Reference with parameters and examples: [docs/operations.md](docs/operations.md)
- Coverage matrix and limitations: [docs/coverage.md](docs/coverage.md), in Spanish (`databroom catalog --check`)
- Pipelines, history, snapshots and large files: [docs/pipelines.md](docs/pipelines.md), in Spanish
- Your own functions and macros: [docs/custom-operations.md](docs/custom-operations.md)
- Public API (what 1.x keeps) and compatibility policy: [docs/public-api.md](docs/public-api.md),
  [docs/compatibility.md](docs/compatibility.md)

```python
from databroom import Broom

broom = (Broom.from_file("loans.csv")
         .add_dataset("clients", "clients.csv")
         .normalize_keys(["client_id"])
         .join("clients", on=["client_id"], how="left", validate="m:1")
         .handle_missing("median", columns=["balance"], group_by=["segment"])
         .derive({"ead": "balance * ccf", "expected_loss": "pd * lgd * ead"})
         .case_when("risk", [{"when": "pd >= 0.2", "then": "high"}], default="low")
         .lag("balance", group_by=["loan_id"], order_by=["month"])
         .validate([{"type": "unique", "columns": ["loan_id"]},
                    {"type": "range", "columns": ["pd", "lgd"], "min": 0, "max": 1},
                    {"type": "referential", "columns": ["client_id"], "other": "clients"}],
                   mode="summary", output="quality_report"))
report = broom.get_dataset("quality_report")
```

### Original cleaning operations

| Operation | CLI Flag | Purpose |
|-----------|----------|---------|
| **🧹 Clean All** | `--clean-all` | **Smart clean everything: columns + rows with all operations** |
| **📌 Promote Headers** | `--promote-headers` | **Convert a data row to column headers** |
| **📋 Clean Columns** | `--clean-columns` | Clean column names: snake_case + remove accents + remove empty |
| **📊 Clean Rows** | `--clean-rows` | Clean row data: snake_case + remove accents + remove empty |
| **✏️ Rename Column** | `--rename-column` | Rename a column (pair with `--rename-column-old/--rename-column-new`) |
| **🔀 Reorder Columns** | `--reorder-columns` | Reorder columns by listing the desired leading order |
| **🗑️ Drop Columns** | `--drop-columns` | Remove selected columns from the dataset |
| **📌 Keep Columns** | `--keep-columns` | Retain only the specified columns in the given order |

### CLI Parameters

```bash
# Smart Operations (recommended)
--clean-all                          # Clean everything: columns + rows
--clean-columns                      # Clean column names only
--clean-rows                         # Clean row data only

# Structure Operations
--promote-headers                    # Convert data row to column headers
--promote-headers-row-index 1        # Row index to promote (default: 0)
--promote-headers-keep-row           # Keep the promoted row in data
--rename-column --rename-column-old Producto --rename-column-new Item
--reorder-columns --reorder-columns-list "id,date,total"
--drop-columns --drop-columns-list "temp_column,notes"
--keep-columns --keep-columns-list "id,date,total"

# Advanced Options (disable specific operations)
--no-snakecase                       # Keep original text case in rows
--no-snakecase-cols                  # Keep original column name case
--no-remove-accents-vals             # Keep accents in text values
--no-remove-empty-cols               # Keep empty columns

# Parameters
--empty-threshold 0.5                # Share of filled values a column or row needs to be kept (default: 0.9,
                                     # so more than 10 % missing removes it; lower it to keep more)

# Catalog operations and datasets
--step 'filter_rows={"where": "amount > 0"}'   # Any operation (repeatable, applied in order)
--dataset clients=clients.csv        # Named dataset for joins / reconcile (repeatable)
--trust-pickle                       # Allow reading .pkl files you trust (also in `databroom convert`)

# Output options
--output-file cleaned.csv            # Save cleaned data
--output-code script.py              # Generate code file
--lang py|pandas|polars|r|sql        # Code target (sql = SQL Server)
--allow-partial-code                 # Write the script even if some steps are untranslatable
--to-clipboard                       # Copy the result to the clipboard
--pipeline-file pipeline.json        # Save the pipeline (run it later with 'databroom run')

# Behavior options
--verbose                            # Detailed output
--quiet                              # Minimal output  
--info                               # Show DataFrame info
```

---

## 📊 Example Workflows

### **Data Science Pipeline**
```bash
# Clean survey data and generate analysis script
databroom clean survey_data.xlsx \
  --clean-all \
  --empty-threshold 0.7 \
  --output-file clean_survey.csv \
  --output-code survey_analysis.py \
  --verbose
```

### **R/Tidyverse Workflow**
```bash
# Generate R script for tidyverse users
databroom clean research_data.csv \
  --clean-all \
  --output-code tidyverse_pipeline.R \
  --lang r
```

### **Model Validation Workflow**
```bash
# Join, derive and validate; export the same pipeline as SQL Server code
databroom clean loans.csv --dataset clients=clients.csv \
  --step 'normalize_keys={"columns": ["client_id"]}' \
  --step 'join={"other": "clients", "on": ["client_id"], "validate": "m:1"}' \
  --step 'derive={"expressions": {"expected_loss": "pd * lgd * balance"}}' \
  --step 'validate={"checks": [{"type": "unique", "columns": ["loan_id"]}], "mode": "flag"}' \
  -o validated.csv -c pipeline.sql --lang sql --pipeline-file pipeline.json

# Discover operations and the coverage catalog
databroom list                 # operations by category
databroom list reconcile       # parameters and example of one operation
databroom catalog --check      # the 44-item coverage matrix, verified live
```

### **Several files, branches and results**

A *workflow* (1.0.2) is a graph: several files, each cleaned on its own, joined or concatenated, and as many results as
needed. It is a JSON file, drawn in Databroom GUI's Pipeline Builder or written by hand, and it runs without the GUI:

```bash
databroom workflow run monthly.json -i loans=loans.csv -i clients=clients.csv -o totals=totals.csv
databroom workflow run monthly.json -i loans=may.csv -i clients=clients.csv --param min_balance=5000   # for this run
databroom workflow code monthly.json -i loans=loans.csv -i clients=clients.csv --lang pandas -o monthly.py   # its code
databroom workflow bundle monthly.json -i loans=loans.csv --data -o monthly.broomflow   # in one file, to send it
```

```python
from databroom import workflow

result = workflow.run_workflow(workflow.load_workflow("monthly.json"), inputs={"loans": "loans.csv", "clients": "clients.csv"})
```

See [docs/workflows.md](docs/workflows.md).

### **Batch Processing Setup**
```bash
# Process multiple files with consistent operations
for file in data/*.csv; do
  databroom clean "$file" \
    --clean-columns \
    --output-file "clean_$(basename "$file")" \
    --quiet
done
```

---

## 🏗️ Architecture

Every interface uses the same engine, and the operation registry is the single source of truth: API methods, CLI
`--step`, forms, pipelines and code generators all read it.

```
src/databroom/
├── core/                # Processing engine
│   ├── broom.py         # Fluent API (methods generated from the registry)
│   ├── registry.py      # Operation registry: parameter schema, validation, presets
│   ├── pipeline.py      # Execution, history and named datasets
│   ├── pipeline_io.py   # Pipeline JSON (v2, migrates v1)
│   ├── history.py       # Edit a list of steps: insert, replace, move, disable, remove
│   ├── execution.py     # Run, resume, check and preview steps
│   ├── custom.py        # Your own Python functions: signature, permission, execution
│   ├── macros.py        # Several steps saved as one operation
│   ├── snapshots.py     # Frozen copies of secondary datasets
│   ├── profiling.py     # Schema and statistics of a dataset
│   ├── memory.py        # Memory used by the states of a history
│   ├── file_io.py       # Readers / writers, partial reads, trusted pickle, clipboard
│   ├── engine.py        # Engine selection (pandas / polars)
│   ├── ops/             # Operations by family (selection ... validation)
│   ├── backends/        # pandas and polars implementations (mirrors)
│   ├── expr/            # Safe expression engine (parser, pandas, polars, printers)
│   ├── catalog.py       # 44-item coverage catalog with runnable examples
│   └── guides.py        # Explanations and runnable scenarios of every operation
├── workflow/            # Graphs of operations over several datasets: file, checks, runs, code and bundles
├── validation/          # Comparing a dataset with a reference (provisional)
├── generators/          # Code generation
│   ├── base.py          # CodeGenerator (python, pandas, polars, r, sql)
│   ├── emitters/        # One emitter per target language
│   └── templates/       # Jinja2 script templates
├── cli/                 # Command line interface (Typer + Rich)
└── i18n/                # Spanish texts of the operations, guides and catalog
tests/                   # Test suite (pytest)
```

Databroom GUI (React + FastAPI) lives in [its own repository](https://github.com/onlozanoo/databroom_gui) and uses this
package as a dependency.

---

## 🛠️ Development

### Local Development

```bash
# Clone repository
git clone https://github.com/onlozanoo/databroom_core.git
cd databroom_core

# Create virtual environment
python -m venv venv
source venv/bin/activate  # On Windows: venv\Scripts\activate

# Install in development mode (add the gui extra to also install Databroom GUI)
pip install -e ".[dev]"

# Run tests
pytest

# Run CLI locally
python -m databroom.cli.main --help
```

### Testing

```bash
# Run full test suite
pytest

# Run with coverage
pytest --cov=databroom

# Run specific test categories
pytest -m "not slow"           # Skip slow tests
pytest tests/cli/              # Test CLI only
pytest tests/core/             # Test core functionality
```

### Code Quality

```bash
# Format code
black src/databroom/
isort src/databroom/

# Lint the whole repository (settings in .flake8)
flake8

# Type check
mypy src/databroom/

# Check that docs/operations.md and docs/coverage.md are current (without --check, rewrites them)
python tools/gen_docs.py --check
```

### Continuous integration

`.github/workflows/tests.yml` runs on every push and pull request: the tests on Linux with Python 3.10 to 3.13 and on
Windows with Python 3.10 and 3.13, the tests with the oldest versions `pyproject.toml` allows
(`tools/minimum_versions.py`), flake8, and the docs check above. Tests marked `integration` need SQL Server and run only
locally (`DATABROOM_MSSQL`).

---

## 📈 Project Status

Databroom is **stable** since 1.0 and published on [PyPI](https://pypi.org/project/databroom/). The public API, the
operations and their parameters, pipeline files, the CLI and the expression language keep working in every 1.x version
([docs/compatibility.md](docs/compatibility.md), [docs/public-api.md](docs/public-api.md)). Pipelines and
workflows saved by earlier versions keep working. `databroom.validation` is provisional. What changed in each version, with migration notes for 1.0, is on the PyPI
page.

---

## 🤝 Contributing

I welcome contributions! Here's how you can help:

### **Ways to Contribute**
- 🐛 **Bug Reports**: Submit issues with detailed reproduction steps (for the visual workspace, in [databroom_gui](https://github.com/onlozanoo/databroom_gui/issues))
- 💡 **Feature Requests**: Propose new cleaning operations or CLI features
- 📝 **Documentation**: Improve examples, tutorials, or API docs
- 🧪 **Testing**: Add test cases or improve test coverage
- 💻 **Code**: Implement new features or fix existing issues

---

## 📄 License

This project is licensed under the MIT License - see the [LICENSE](LICENSE) file for details.

---

## 🔗 Links

- **Databroom Core**: [PyPI](https://pypi.org/project/databroom/) · [GitHub](https://github.com/onlozanoo/databroom_core) · [Issues](https://github.com/onlozanoo/databroom_core/issues)
- **Databroom GUI**: [PyPI](https://pypi.org/project/databroom-gui/) · [GitHub](https://github.com/onlozanoo/databroom_gui) · [Issues](https://github.com/onlozanoo/databroom_gui/issues)
- **Operations reference**: [docs/operations.md](docs/operations.md)
- **Public API and compatibility**: [docs/public-api.md](docs/public-api.md) · [docs/compatibility.md](docs/compatibility.md)

*Built with ❤️ for the data science community*

