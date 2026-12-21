"""Generation policy: no deduplication, defaults, untranslatable steps, language aliases."""

import pandas as pd
import pytest

from databroom import Broom
from databroom.generators.base import CodeGenerator, UntranslatableStepError, resolve_language
from databroom.generators.emitters import Unsupported, get_emitter


@pytest.fixture
def broom():
    df = pd.DataFrame({"Año": [1, None, 3], "B b": ["x ", None, "Y"], "c": [None, None, None]})
    return Broom(df)


def test_repeated_steps_are_kept(broom):
    broom.remove_n_rows(1).remove_n_rows(1)
    gen = CodeGenerator("python")
    gen.load_history(broom.get_history())
    assert gen.generate_code().count(".remove_n_rows(n=1)") == 2


SCRIPT = """
import pandas as pd
from databroom import Broom
from databroom.generators.base import CodeGenerator
broom = Broom(pd.DataFrame({"flag": ["yes", "no", "sí", None]})).cast_types(types={"flag": "bool"})
for language in ("pandas", "polars"):
    generator = CodeGenerator(language)
    generator.load_history(broom.get_history())
    print(generator.render_script("data.csv"))
"""


def test_scripts_are_the_same_in_every_run():
    """0.9.3: sets in the generated code (the words read as true / false) used to follow the hash seed."""
    import os
    import subprocess
    import sys

    def script(seed):
        env = {**os.environ, "PYTHONHASHSEED": str(seed), "PYTHONIOENCODING": "utf-8"}
        text = subprocess.run([sys.executable, "-c", SCRIPT], env=env, capture_output=True, text=True,
                              encoding="utf-8", check=True).stdout
        return [line for line in text.splitlines() if not line.startswith("# Date:")]

    first = script(1)
    assert "TRUE_STRINGS = {'1', 'si', 's\u00ed', 't', 'true', 'y', 'yes'}" in "\n".join(first)
    assert all(script(seed) == first for seed in (2, 3, 4))


def test_literals_of_constants():
    from databroom.generators.emitters.inline import literal

    assert literal({"b", "a"}) == "{'a', 'b'}" and literal(set()) == "set()"
    assert literal(frozenset({2, 1})) == "frozenset({1, 2})" and literal(frozenset()) == "frozenset()"
    assert literal({"k": {"z", "y"}, "t": ("x",), "l": [1, 2]}) == "{'k': {'y', 'z'}, 't': ('x',), 'l': [1, 2]}"
    for value in ({"b", "a"}, frozenset({2, 1}), {"k": {"z", "y"}, "t": ("x",)}, (), "text", 1.5, None):
        assert eval(literal(value)) == value


def test_language_aliases():
    assert resolve_language("py") == "broom"
    assert resolve_language("R") == "r"
    assert resolve_language("sql") == "tsql"
    with pytest.raises(ValueError, match="Unsupported language"):
        resolve_language("cobol")


def test_function_defaults_come_from_registry():
    assert CodeGenerator("python").function_defaults["remove_empty_cols"] == {"threshold": 0.9}


def test_r_lowering_of_composites(broom):
    broom.clean_all()
    gen = CodeGenerator("R")
    gen.load_history(broom.get_history())
    code = gen.generate_code()
    assert "select(where(~ sum(!is.na(.x)) >= floor(0.9 * length(.x))))" in code
    assert "rename_with(" in code and "stri_trans_nfkd" in code
    assert "TODO" not in code


def test_r_remove_rows_uses_recorded_schema(broom):
    broom.remove_empty_rows(threshold=0.5)
    gen = CodeGenerator("R")
    gen.load_history(broom.get_history())
    assert ">= 1L" in gen.generate_code()  # int(0.5 * 3 columns)


def test_untranslatable_strict_and_lenient(monkeypatch, broom):
    broom.remove_n_rows(1)
    module = get_emitter("r")

    def refuse(step, state):
        raise Unsupported("not today")

    monkeypatch.setitem(module.emitter.handlers, "remove_n_rows", refuse)
    gen = CodeGenerator("R")
    gen.load_history(broom.get_history())
    with pytest.raises(UntranslatableStepError, match="not today"):
        gen.generate_code()
    code = gen.generate_code(strict=False)
    assert code.startswith("stop(") and "not today" in code
    assert gen.untranslatable_steps() == [(1, "remove_n_rows", "not today")]


def test_render_script_lists_datasets(broom, tmp_path):
    broom.add_dataset("lookup", broom.get_df()).remove_n_rows(1)
    gen = CodeGenerator("python")
    gen.load_history(broom.get_history(), datasets=broom.pipeline.datasets.sources())
    script = gen.render_script("data.csv")
    assert 'df.add_dataset("lookup", "lookup.csv")' in script
    compile(script, "generated.py", "exec")
