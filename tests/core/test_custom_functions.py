"""Users' own Python functions: reading them without running them, permission, execution and errors."""

import json

import pandas as pd
import polars as pl
import pytest

from databroom import Broom
from databroom.core import custom, execution, registry
from databroom.custom import Column, Columns

PHONE = '''"""Clean phone.

Keeps the digits and adds the prefix."""
import pandas as pd
from databroom.custom import Column


def _digits(values):
    return values.astype(str).str.replace(r"\\D", "", regex=True)


def clean_phone(df: pd.DataFrame, column: Column, prefix: str = "+57") -> pd.DataFrame:
    """Args:
        column: the column with the phone
        prefix (str): country code
    """
    df[column] = prefix + _digits(df[column])
    return df
'''

POLARS = '''import polars as pl


def double(df: pl.DataFrame, column: str, times: int = 2) -> pl.DataFrame:
    return df.with_columns(pl.col(column) * times)
'''


@pytest.fixture
def phones():
    return pd.DataFrame({"tel": ["1-2", "(3) 4"], "n": [1, 2]})


def one(body, signature="df: pd.DataFrame", head=""):
    lines = "\n".join(f"    {line}" for line in body.split("\n"))
    return f"{head}import pandas as pd\n\n\ndef f({signature}):\n{lines}"


# ---------------------------------------------------------------------------
# Reading
# ---------------------------------------------------------------------------

def test_definition_says_everything_the_form_needs():
    definition = custom.read_definition(PHONE)
    assert (definition.name, definition.title, definition.engine) == ("clean_phone", "Clean phone", "pandas")
    assert definition.description == "Keeps the digits and adds the prefix."
    column, prefix = definition.params
    assert (column.name, column.kind, column.required, column.help) == \
        ("column", "column", True, "the column with the phone")
    assert (prefix.name, prefix.kind, prefix.default, prefix.help) == ("prefix", "str", "+57", "country code")
    described = definition.describe()
    assert json.loads(json.dumps(described)) == described
    assert described["sha256"] == custom.digest(PHONE)


def test_reading_never_runs_the_text(tmp_path):
    marker = tmp_path / "ran"
    source = f"open({str(marker)!r}, 'w').close()\n" + PHONE
    assert custom.read_definition(source).name == "clean_phone"
    assert custom.code_in_steps([{"function": "custom_function", "kwargs": {"name": "clean_phone", "source": source}}])
    assert not marker.exists()


@pytest.mark.parametrize("annotation, expected", [
    ("Column", {"kind": "column"}),
    ("Columns", {"kind": "columns"}),
    ("NewColumn", {"kind": "new_column"}),
    ("'Column'", {"kind": "column"}),
    ("cu.Column", {"kind": "column"}),
    ("str", {"kind": "str"}),
    ("int", {"kind": "int"}),
    ("float", {"kind": "float"}),
    ("bool", {"kind": "bool"}),
    ("list[str]", {"kind": "list"}),
    ("List[int]", {"kind": "list"}),
    ("dict", {"kind": "mapping"}),
    ("Literal['a', 'b']", {"kind": "choice", "choices": ("a", "b")}),
    ("Optional[int]", {"kind": "int", "nullable": True}),
    ("Optional[Column]", {"kind": "column", "nullable": True}),
    ("int | None", {"kind": "int", "nullable": True}),
    ("None | Literal['x']", {"kind": "choice", "choices": ("x",), "nullable": True}),
    ("Union[str, None]", {"kind": "str", "nullable": True}),
])
def test_types_of_the_fields(annotation, expected):
    head = ("from typing import List, Literal, Optional, Union\nimport databroom.custom as cu\n"
            "from databroom.custom import Column, Columns, NewColumn\n")
    param = custom.read_definition(one("return df", f"df: pd.DataFrame, x: {annotation}", head)).params[0]
    assert {key: getattr(param, key) for key in expected} == expected
    assert param.required


@pytest.mark.parametrize("default, kind", [("3", "int"), ("2.5", "float"), ("True", "bool"), ("'a'", "str"),
                                           ("[1]", "list"), ("(1, 2)", "list"), ("{}", "mapping")])
def test_without_a_type_the_default_value_says_it(default, kind):
    assert custom.read_definition(one("return df", f"df: pd.DataFrame, x={default}")).params[0].kind == kind


@pytest.mark.parametrize("source, message, line", [
    ("def f(df:\n", "syntax error", 1),
    ("import pandas as pd\nreturn 3\n", "syntax error", 2),
    ("x = 1\n", "write one function", None),
    ("import pandas as pd\ndef a(df: pd.DataFrame): return df\ndef b(df: pd.DataFrame): return df\n", "only one", 3),
    ("def f(df): return df\n", "which engine", 1),
    ("def f(df: pd.DataFrame): return df\n", "which engine", 1),  # pd is not imported
    ("def f(): pass\n", "first parameter", 1),
    ("async def f(df): return df\n", "async", 1),
    ("from math import *\nimport pandas as pd\ndef f(df: pd.DataFrame): return df\n", r"instead of '\*'", 1),
    (one("return df", "df: pd.DataFrame, *rest"), r"\*args", 4),
    (one("return df", "df: pd.DataFrame, x"), "add a type", 4),
    (one("return df", "df: pd.DataFrame, x: bytes"), "no form field", 4),
    (one("return df", "df: pd.DataFrame, x: int = 'a'"), "does not fit", 4),
    (one("return df", "df: pd.DataFrame, x: int = len('a')"), "plain value", 4),
    ("def f(df): return '\x00'\n", "cannot be read|syntax error|null", None),
])
def test_unusable_texts_say_what_and_where(source, message, line):
    with pytest.raises(custom.DefinitionError, match=message) as error:
        custom.read_definition(source)
    if line is not None:
        assert error.value.line == line


def test_digest_does_not_depend_on_line_ends():
    assert custom.digest(PHONE) == custom.digest("\ufeff" + PHONE.replace("\n", "\r\n") + "\n\n")
    assert custom.digest(PHONE) != custom.digest(PHONE.replace("+57", "+58"))


# ---------------------------------------------------------------------------
# Permission
# ---------------------------------------------------------------------------

def test_nothing_runs_without_permission(phones, tmp_path):
    marker = tmp_path / "ran"
    source = f"open({str(marker)!r}, 'w').close()\n" + PHONE
    broom = Broom(phones)
    kwargs = {"name": "clean_phone", "source": source, "params": {"column": "tel"}}
    step = {"function": "custom_function", "kwargs": kwargs}
    before = {"function": "drop_columns", "args": [], "kwargs": {"columns": ["n"]}}
    with pytest.raises(custom.CodeNotAllowedError, match="clean_phone"):
        broom.apply("custom_function", **kwargs)
    with pytest.raises(execution.StepExecutionError) as error:
        execution.run_steps(Broom(phones), [step])
    assert isinstance(error.value.__cause__, custom.CodeNotAllowedError)
    assert execution.check_steps(phones, [step]).steps[0].status == "error"
    with pytest.raises(custom.CodeNotAllowedError):
        broom.run_pipeline(loaded_history=[before, step])
    assert broom.get_history() == [] and list(broom.get_df().columns) == ["tel", "n"]  # refused before anything ran
    assert not marker.exists()


def test_a_saved_pipeline_runs_only_when_its_code_is_trusted(phones, tmp_path):
    path = str(tmp_path / "p.json")
    broom = Broom(phones).apply_function(PHONE, column="tel")
    broom.save_pipeline(path)
    with pytest.raises(custom.CodeNotAllowedError):
        Broom(phones).run_pipeline(path=path)
    again = Broom(phones).run_pipeline(path=path, trust_code=True)
    assert list(again.get_df()["tel"]) == ["+5712", "+5734"]
    assert not custom.allowed()  # the permission ends with the run
    steps = again.pipeline.load_pipeline(path)
    (code,) = custom.code_in_steps(steps)
    assert (code["name"], code["steps"], code["sha256"]) == ("clean_phone", [0], custom.digest(PHONE))


def test_an_interface_can_run_the_code_its_own_way(phones):
    calls = []

    def runner(df, source, params, name):
        calls.append((name, params, custom.digest(source)))
        return pl.from_pandas(df.assign(n=0))  # whatever engine it gives, the step keeps the data's

    with custom.use_runner(runner):
        result = Broom(phones).apply("custom_function", name="clean_phone", source=PHONE, params={"column": "tel"})
    assert calls == [("clean_phone", {"column": "tel"}, custom.digest(PHONE))]
    assert result.engine == "pandas" and list(result.get_df()["n"]) == [0, 0]


# ---------------------------------------------------------------------------
# Execution
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("engine", ["pandas", "polars"])
def test_a_function_runs_on_both_engines(phones, engine):
    data = phones if engine == "pandas" else pl.from_pandas(phones)
    broom = Broom(data).apply_function(PHONE, column="tel", prefix="0").apply_function(POLARS, column="n")
    assert broom.engine == engine
    assert broom.to_pandas().to_dict("list") == {"tel": ["012", "034"], "n": [2, 4]}
    assert phones["tel"][0] == "1-2"  # the function changes its table in place, never the data given
    assert [step["function"] for step in broom.get_history()] == ["custom_function"] * 2
    broom.step_back()
    assert broom.to_pandas()["n"].tolist() == [1, 2]


def test_the_table_received_can_always_be_changed():
    data = pl.DataFrame({"x": [1.0, 2.0]})  # polars hands pandas read-only memory
    source = one("df.loc[0, 'x'] = 9.0\ndf['x'].to_numpy()\nreturn df")
    assert Broom(data).apply_function(source).get_df()["x"].to_list() == [9.0, 2.0]
    assert data["x"].to_list() == [1.0, 2.0]


def test_parameters_are_checked_before_the_function_runs(phones):
    broom = Broom(phones)
    for params, message in (({}, "Missing required parameter 'column'"), ({"column": "x"}, "Column not found"),
                            ({"column": "tel", "other": 1}, "Unknown parameter"),
                            ({"column": "tel", "prefix": 3}, "prefix")):
        with pytest.raises(registry.OperationError, match=message):
            broom.apply_function(PHONE, **params)
    assert broom.get_history() == []


@pytest.mark.parametrize("body, message, line", [
    ("x = 1\nreturn df['nope']", "KeyError: 'nope'", 6),
    ("pass", "returned nothing", None),
    ("return 3", "must return a pandas DataFrame, not int", None),
    ("return df.groupby('tel').sum()", r"\['tel'\] in its index.*reset_index", None),
    ("return df.describe()", "labels in its index", None),
    ("return pd.concat([df, df], axis=1)", r"repeated column names: \['tel', 'n'\]", None),
    ("df[2020] = 1\nreturn df", "must be text", None),
    ("import not_a_package\nreturn df", "package 'not_a_package' is not installed", 5),
    ("raise SystemExit(3)", "tried to close the program", 5),
    ("raise ValueError", "ValueError", 5),
])
def test_errors_say_what_and_where(phones, body, message, line):
    broom = Broom(phones)
    with pytest.raises(custom.CustomFunctionError, match=message) as error:
        broom.apply_function(one(body))
    assert error.value.line == line
    assert "custom.py" not in error.value.details
    assert broom.get_history() == [] and broom.get_df().equals(phones)


def test_rows_left_out_by_the_function_do_not_leave_holes(phones):
    result = Broom(phones).apply_function(one("return df[df['n'] > 1]")).get_df()
    assert list(result.index) == [0] and list(result["n"]) == [2]


def test_an_index_the_data_already_had_is_kept():
    data = pd.DataFrame({"n": [1, 2]}, index=pd.Index(["a", "b"], name="key"))
    assert list(Broom(data).apply_function(one("return df[df['n'] > 1]")).get_df().index) == ["b"]


def test_data_that_cannot_change_engine_says_so():
    mixed = pd.DataFrame({"n": [1, "a", 2.5]})
    with pytest.raises(custom.CustomFunctionError, match="could not be converted to polars"):
        Broom(mixed).apply_function(POLARS, column="n")


def test_modern_python_inside_the_text(phones):
    source = '''from __future__ import annotations
from dataclasses import dataclass
import pandas as pd

@dataclass
class _Rule:
    low: int = 1

def keep(df: pd.DataFrame, low: int | None = None) -> pd.DataFrame:
    rule = _Rule() if low is None else _Rule(low)
    return df[df["n"] > rule.low]
'''
    assert Broom(phones).apply_function(source).get_df()["n"].tolist() == [2]


def test_preview_is_approximate_and_changes_nothing(phones):
    data = pd.concat([phones] * 3, ignore_index=True)
    with custom.trusted():
        preview = execution.preview_step(data, "custom_function",
                                         kwargs={"name": "clean_phone", "source": PHONE, "params": {"column": "tel"}},
                                         sample_rows=2)
    assert preview.approximate and preview.df["tel"].tolist() == ["+5712", "+5734"]
    assert data["tel"][0] == "1-2"


def test_the_result_of_a_function_is_never_computed_again():
    """Released states run again from the previous one: with a random function that would change the data."""
    import numpy as np
    data = pd.DataFrame({"x": np.arange(5000, dtype=float)})
    noise = one("import numpy as np\ndf['x'] = np.random.rand(len(df))\nreturn df")
    broom = Broom(data).limit_states(0).apply_function(noise)
    first = broom.get_df()["x"].copy()
    broom.apply("sort_rows", by=["x"]).apply("sort_rows", by=["x"], descending=True)
    assert broom.pipeline.df_snapshots[2] is None  # the limit does release the other states
    assert broom.at(1).get_df()["x"].equals(first)
    assert broom.at(2).get_df()["x"].equals(first.sort_values().reset_index(drop=True))


def test_same_table():
    a = pd.DataFrame({"x": [1.0, None]})
    assert custom.same_table(a, a.copy()) and not custom.same_table(a, a.fillna(0))
    assert not custom.same_table(a, pl.from_pandas(a)) and not custom.same_table(a, a.rename(columns={"x": "y"}))
    assert not custom.same_table(pd.DataFrame({"x": [1]}), pd.DataFrame({"x": [1.0]}))


# ---------------------------------------------------------------------------
# Function objects
# ---------------------------------------------------------------------------

LIMIT = 1


def helper(values, limit=LIMIT):
    return values > limit


def above(df: pd.DataFrame, column: Column, also: Columns = None) -> pd.DataFrame:
    """Keep the rows above the limit."""
    return df[helper(df[column])]


def test_a_function_object_is_saved_with_what_it_uses(phones, tmp_path):
    broom = Broom(phones).apply_function(above, column="n")
    assert broom.get_df()["n"].tolist() == [2]
    source = broom.get_history()[0]["kwargs"]["source"]
    for text in ("import pandas as pd", "from databroom.custom import Column", "LIMIT = 1",
                 "def helper(", "def above("):
        assert text in source
    path = str(tmp_path / "p.json")
    broom.save_pipeline(path)
    assert Broom(phones).run_pipeline(path=path, trust_code=True).get_df()["n"].tolist() == [2]


def test_a_function_from_a_file_or_a_loaded_text(phones, tmp_path):
    path = tmp_path / "phone.py"
    path.write_text(PHONE, encoding="utf-8")
    expected = Broom(phones).apply_function(PHONE, column="tel").get_df()
    for function in (path, str(path), custom.load_function(PHONE)):
        assert Broom(phones).apply_function(function, column="tel").get_df().equals(expected)


def test_functions_that_are_not_complete_by_themselves(phones):
    threshold = phones["n"].max()

    def inner(df: pd.DataFrame) -> pd.DataFrame:
        return df[df["n"] >= threshold]

    for function, message in ((inner, "top level"), (lambda df: df, "def"), (len, "def")):
        with pytest.raises(custom.DefinitionError, match=message):
            Broom(phones).apply_function(function)


# ---------------------------------------------------------------------------
# Outside the catalog
# ---------------------------------------------------------------------------

def test_the_internal_operations_are_not_in_the_catalog():
    for name in ("custom_function", "macro"):
        assert registry.exists(name) and registry.get(name).internal
        assert name not in registry.names() and not hasattr(Broom, name)
        assert name not in {spec.name for spec in registry.all_operations()}
        assert name not in {spec.name for specs in registry.by_category().values() for spec in specs}
