"""Generated code of the users' own functions and macros. The scripts are run whole, as a user would."""

import ast
import json
import re
import runpy
from pathlib import Path

import pandas as pd
import polars as pl
import pytest

import databroom
from databroom import Broom, CodeGenerator
from databroom.core import macros
from databroom.generators.emitters import UntranslatableStepError, own

PHONE = '''"""Clean phone."""
import pandas as pd
from databroom.custom import Column

PATTERN = r"\\D"


def _digits(values):
    return values.astype(str).str.replace(PATTERN, "", regex=True)


def clean_phone(df: pd.DataFrame, column: Column, prefix: str = "+57") -> pd.DataFrame:
    df[column] = prefix + _digits(df[column])
    return df
'''
DOUBLE = '''from __future__ import annotations
import polars as pl


def double(df: pl.DataFrame, column: str, times: int | None = 2) -> pl.DataFrame:
    return df.with_columns(pl.col(column) * times)
'''
# every top-level name of this one is already used by the script or by the function above
CLASH = """import pandas as pd
from databroom.custom import Column

PATTERN = '''an "old" pattern'''
df = {"text": '''two
lines'''}
datasets = 3


def _t(values):
    return values.str.len()


def _digits(values):
    return _t(values) * datasets


def clean_phone(data: pd.DataFrame, column: Column) -> pd.DataFrame:
    data["len"] = _digits(data[column])
    data["note"] = df["text"] + PATTERN
    return data
"""
SEVERAL = '''import pandas as pd
from databroom.custom import Column, Columns, NewColumn as New


def total(df: pd.DataFrame, columns: Columns, into: New = "total", by: Column = None) -> pd.DataFrame:
    df[into] = df[columns].sum(axis=1)
    return df
'''
STATE = '''import pandas as pd

calls = {"n": 0}


class _Counter:
    step = 10


def count(df: pd.DataFrame) -> pd.DataFrame:
    calls["n"] += _Counter.step
    return df.assign(calls=calls["n"])
'''
MACRO = {"name": "clean_sales", "title": "Clean sales", "steps": [
    {"function": "handle_missing", "kwargs": {"columns": ["amount"], "strategy": "drop_any"}},
    {"function": "transform_text", "kwargs": {"columns": ["city"], "steps": ["strip"]}},
    {"function": "rename_column", "kwargs": {"old": "city", "new": "town"}},
    {"function": "sort_rows", "kwargs": {"by": ["amount"]}},
    {"function": "keep_columns", "kwargs": {"columns": ["town", "amount"]}},
], "fields": [{"name": "town", "targets": [{"step": 2, "param": "new"}, {"step": 4, "param": "columns"}]}]}


@pytest.fixture
def data(tmp_path):
    frame = pd.DataFrame({"tel": ["a1-2", "b3 4"], "n": [1, 2]})
    frame.to_csv(tmp_path / "data.csv", index=False)
    return frame


def script(broom, language, path, **options):
    generator = CodeGenerator(language)
    generator.load_history(broom.get_history(), datasets=broom.pipeline.datasets.sources())
    return generator.render_script(data_filename=str(path), engine=broom.engine, **options), generator


def run(text, folder):
    """The table a generated script gives (a script this test generated)."""
    path = folder / "generated.py"
    path.write_text(text, encoding="utf-8")
    table = runpy.run_path(str(path))["df_cleaned"]
    return table.to_pandas() if isinstance(table, pl.DataFrame) else table


def apply_all(frame, engine, steps):
    broom = Broom(frame.copy() if engine == "pandas" else pl.from_pandas(frame))
    for function, params in steps:
        broom.apply_function(function, **params) if "\n" in function else broom.apply(function, **params)
    return broom


SCENARIOS = {
    "one": [(PHONE, {"column": "tel"})],
    "with other steps": [("rename_column", {"old": "tel", "new": "phone"}), (PHONE, {"column": "phone", "prefix": "0"}),
                         ("drop_columns", {"columns": ["n"]})],
    "twice the same": [(PHONE, {"column": "tel"}), (PHONE, {"column": "tel", "prefix": "9"})],
    "written for polars": [(DOUBLE, {"column": "n", "times": 3})],
    "both engines": [(PHONE, {"column": "tel"}), (DOUBLE, {"column": "n"})],
    "names already used": [(PHONE, {"column": "tel"}), (CLASH, {"column": "tel"}), (PHONE, {"column": "tel"})],
    "with the script's helpers": [("validate", {"checks": [{"type": "unique", "columns": ["n"]}], "mode": "flag"}),
                                  (CLASH, {"column": "tel"})],
    "every type of column": [(SEVERAL, {"columns": ["n"]}), (SEVERAL, {"columns": ["n", "total"], "into": "x"}),
                             (PHONE, {"column": "tel"})],
    "classes and state": [(STATE, {}), (DOUBLE, {"column": "calls"})],
}


@pytest.mark.parametrize("engine", ["pandas", "polars"])
@pytest.mark.parametrize("language", ["python", "pandas", "polars"])
@pytest.mark.parametrize("name", list(SCENARIOS))
def test_the_script_gives_what_the_engine_gave(data, tmp_path, engine, language, name):
    broom = apply_all(data, engine, SCENARIOS[name])
    text, _ = script(broom, language, tmp_path / "data.csv")
    expected = broom.to_pandas()
    got = run(text, tmp_path)
    assert list(got.columns) == list(expected.columns)
    assert got.astype(object).values.tolist() == expected.astype(object).values.tolist()


@pytest.mark.parametrize("language", ["pandas", "polars"])
def test_plain_scripts_do_not_need_databroom(data, tmp_path, language):
    text, _ = script(apply_all(data, "pandas", SCENARIOS["names already used"]), language, tmp_path / "data.csv")
    modules = {node.module if isinstance(node, ast.ImportFrom) else item.name for node in ast.walk(ast.parse(text))
               if isinstance(node, (ast.Import, ast.ImportFrom)) for item in node.names}
    assert not [name for name in modules if name.startswith("databroom")]
    assert "from databroom" not in text and "import databroom" not in text


def test_the_function_is_readable_in_the_script(data, tmp_path):
    text, generator = script(apply_all(data, "pandas", SCENARIOS["twice the same"]), "pandas", tmp_path / "data.csv")
    assert text.count("def clean_phone(") == 1  # the same text goes once
    assert "def clean_phone(df: pd.DataFrame, column: Column, prefix: str = \"+57\") -> pd.DataFrame:" in text
    assert "# Step 1: clean_phone (custom_function)" in text
    assert "clean_phone(df.copy(), column='tel', prefix='9')" in text
    lines = text.split("\n")
    assert [(index, lines[first - 1]) for index, first, _ in generator.step_spans] == \
        [(1, "# Step 1: clean_phone (custom_function)"), (2, "# Step 2: clean_phone (custom_function)")]


def test_scripts_without_own_functions_do_not_change(data, tmp_path):
    for language in ("python", "pandas", "polars"):
        text, _ = script(apply_all(data, "pandas", [("drop_columns", {"columns": ["n"]})]), language, "data.csv")
        assert "Your own functions" not in text and "__future__" not in text and "\n\n\n\n" not in text


@pytest.mark.parametrize("language, name", [("r", "R"), ("sql", "SQL Server")])
def test_other_languages_stop_and_say_why(data, language, name):
    broom = apply_all(data, "pandas", SCENARIOS["with other steps"])
    with pytest.raises(UntranslatableStepError, match=f"step 2 clean_phone: .*Python function, which {name} cannot"):
        script(broom, language, "data.csv")
    text, generator = script(broom, language, "data.csv", strict=False)
    assert [problem[0] for problem in generator.problems] == [2]
    assert "clean_phone" in text and "def clean_phone" not in text


def test_notebook(data, tmp_path):
    broom = apply_all(data, "pandas", SCENARIOS["with other steps"])
    generator = CodeGenerator("pandas")
    generator.load_history(broom.get_history())
    notebook = json.loads(generator.render_notebook(data_filename=str(tmp_path / "data.csv")))
    titles = ["".join(c["source"]) for c in notebook["cells"] if c["cell_type"] == "markdown"]
    assert titles[2] == "## Step 2: `clean_phone`\n\nClean phone"
    code = "\n".join("".join(c["source"]) for c in notebook["cells"] if c["cell_type"] == "code")
    assert run(code, tmp_path)["phone"].tolist() == broom.get_df()["phone"].tolist()


def _steps_code(text):
    """A script without what names the steps."""
    text = re.sub(r"^(#|--) Date:.*$", "", text, flags=re.MULTILINE)
    return [line for line in text.split("\n") if not re.match(r"^\s*(#|--) Step \d+", line)]


@pytest.mark.parametrize("engine", ["pandas", "polars"])
@pytest.mark.parametrize("language", ["python", "pandas", "polars", "r", "sql"])
def test_a_macro_writes_the_code_of_its_steps(language, engine):
    frame = pd.DataFrame({"city": [" Cali", "Ana ", None], "amount": [5.0, 2.0, None], "x": [1, 2, 3]})
    params = {"town": "place"}
    macro = Broom(frame if engine == "pandas" else pl.from_pandas(frame))
    macro.apply("macro", definition=MACRO, params=params)
    loose = Broom(frame if engine == "pandas" else pl.from_pandas(frame))
    for function, kwargs in macros.read_macro(MACRO).expand(params):
        loose.apply(function, **kwargs)
    text, generator = script(macro, language, "data.csv")
    assert _steps_code(text) == _steps_code(script(loose, language, "data.csv")[0])
    assert [index for index, *_ in generator.step_spans] == [1]  # one step, whatever it has inside


def test_a_macro_that_has_not_run_can_be_written_too():
    generator = CodeGenerator("pandas")
    generator.load_history([{"function": "macro", "kwargs": {"definition": MACRO, "params": {"town": "t"}}}])
    text = generator.render_script("data.csv")
    assert "# Step 1: macro clean_sales (rename_column)" in text


def test_reserved_names_are_the_ones_the_scripts_use(data, tmp_path):
    """A name the templates or the steps start using must be reserved, or an own function could change it."""
    broom = apply_all(data, "pandas", [("drop_columns", {"columns": ["n"]})])
    for language, target in (("python", "broom"), ("pandas", "pandas"), ("polars", "polars")):
        text, _ = script(broom, language, "data.csv")
        assert set(own.bindings(text)) <= set(own.RESERVED[target]), language
    folder = Path(databroom.__file__).parent / "generators" / "emitters"
    for name in ("pandas.py", "polars.py"):
        used = set(re.findall(r"""["'\n(](_[a-z_]+) = """, (folder / name).read_text(encoding="utf-8")))
        used |= set(re.findall(r"""\\n(_[a-z_]+) = """, (folder / name).read_text(encoding="utf-8")))
        assert used - {"_assemble"} <= set(own._TEMPORARY), name
