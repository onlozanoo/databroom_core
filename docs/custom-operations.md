# Your own operations

The catalog covers the usual cleaning work. For the rest there are two ways of making an operation of your own. Both
work like any other step: they are in the history, can be undone, and are saved in pipelines.

| | Python function | Macro |
|---|---|---|
| What it is | Your code | Several existing steps saved as one |
| Permission to run | Yes: it can do anything you can do | No: it has no code |
| Generated code | Databroom, pandas and polars | The five languages (it writes its steps) |

## Python functions

Write a function that receives the table and returns it:

```python
"""Clean phone

Keeps the digits and adds the prefix."""
import pandas as pd
from databroom.custom import Column


def clean_phone(df: pd.DataFrame, column: Column, prefix: str = "+57") -> pd.DataFrame:
    """Args:
        column: the column with the phones
        prefix: country code
    """
    df[column] = prefix + df[column].astype(str).str.replace(r"\D", "", regex=True)
    return df
```

```python
broom.apply_function(clean_phone, column="phone")         # a function
broom.apply_function("clean_phone.py", column="phone")    # or its file, or its text
```

**The engine.** The type of the first parameter says it: `pd.DataFrame` (pandas) or `pl.DataFrame` (polars). It is
required. Data of the other engine is converted before the function and converted back after it, which takes memory and
can change some column types.

**The parameters** are the fields of its form. The ones with a default value are optional.

| Type | Field |
|---|---|
| `Column`, `Columns` | Existing columns of the table |
| `NewColumn` | Name of a column to create |
| `str`, `int`, `float`, `bool` | A value |
| `list[str]`, `dict` | A list, a mapping |
| `Literal["a", "b"]` | One of the options |
| `Optional[...]` or `... \| None` | It can be empty |

The first line of the docstring is the title, the rest is the description, and `name: text` lines describe the
parameters.

**A file has one operation.** Start the names of its helper functions with `_`. It can import any package installed in
the Python that runs Databroom.

**The result** must be a table of the same engine, with different text names in its columns. A table with labels in its
index (as `groupby` leaves) is an error that asks for `.reset_index()`, so no data is lost silently. The table the
function receives is a copy: it can change it.

### Permission

Code can read and delete files, or send them somewhere. The engine never runs a function that comes in a pipeline
unless you allow it:

```python
from databroom import Broom
from databroom.core import custom

document = broom.load_pipeline_document("pipeline.json")
for code in custom.code_in_steps(document["steps"]):      # nothing runs here
    print(code["name"], code["source"])

broom.run_pipeline(path="pipeline.json", trust_code=True)
```

```bash
databroom run data.csv pipeline.json -o clean.csv                # stops and names the functions
databroom run data.csv pipeline.json -o clean.csv --trust-code
```

`broom.apply_function(...)` runs the function you give it: that call is the permission.

Interfaces can decide how the code runs with `custom.use_runner(runner)`: to ask first, or to run it in another
process. `custom.read_definition(source)` reads the signature without running the text.

### Generated code

The Databroom, pandas and polars scripts carry the text of the function. When one of its names is already used in the
script, the function gets a namespace of its own. R and SQL Server cannot run Python: the generation stops at that step
and says so.

## Macros

A macro is a JSON document: steps, and the fields it asks for. A field can give its value to several parameters, so a
column used by three steps is asked once.

```python
macro = {
    "name": "clean_sales",
    "title": "Clean sales",
    "steps": [
        {"function": "rename_columns", "kwargs": {"mapping": {"amt": "amount"}}},
        {"function": "filter_rows", "kwargs": {"where": "amount > 0"}},
        {"function": "sort_rows", "kwargs": {"by": ["date"]}},
    ],
    "fields": [
        {"name": "condition", "label": "Rows to keep", "default": "amount > 0",
         "targets": [{"step": 1, "param": "where"}]},
        {"name": "date", "targets": [{"step": 2, "param": "by"}]},
    ],
}
broom.apply("macro", definition=macro, params={"date": ["sale_date"]})
```

`databroom.core.macros` has `read_macro` (checks a document), `propose_fields` (the fields some steps could ask for) and
`step_problem`. These steps cannot be part of a macro: users' own functions, other macros, joins and other operations
with another dataset, results stored as datasets (`output=`) and cells edited by hand.

## In a workflow

A node of kind `custom` carries one of them, with the same definition and the same permission
(`databroom workflow run --trust-code`): see [workflows](workflows.md).

## In a pipeline

Both are ordinary steps of the pipeline format v2 and carry their own definition, so the file works anywhere and editing
the original function never changes a saved result:

```json
{"function": "custom_function", "args": [], "kwargs": {"name": "clean_phone", "source": "...", "params": {"column": "phone"}}}
{"function": "macro", "args": [], "kwargs": {"definition": {"name": "clean_sales", "steps": []}, "params": {}}}
```
