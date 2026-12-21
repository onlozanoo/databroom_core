"""The public surface of Databroom Core is kept through 1.x (docs/compatibility.md).

Names and parameters of the public modules, operation ids and parameters, CLI commands and options and the functions
of the expression language are compared with ``tests/fixtures/public_api.json``. A removal or a change breaks code,
pipelines or scripts that use Databroom and is allowed only in 2.0; an addition is allowed in a minor version. Both
need the fixture written again on purpose (``python tests/public_surface.py --write``).
"""

import importlib
import json
import subprocess
import sys
from pathlib import Path

import pytest

from tests import public_surface


def _differences(old, new, path=""):
    """(removed or changed, added) paths between two JSON values."""
    if isinstance(old, dict) and isinstance(new, dict):
        broken, added = [], []
        for key in old:
            if key not in new:
                broken.append(f"removed: {path}/{key}")
            else:
                b, a = _differences(old[key], new[key], f"{path}/{key}")
                broken += b
                added += a
        added += [f"added: {path}/{key}" for key in new if key not in old]
        return broken, added
    if isinstance(old, list) and isinstance(new, list):
        if all(isinstance(v, str) for v in old + new):  # option names, expression functions: order does not matter
            return ([f"removed: {path}: {v}" for v in old if v not in new],
                    [f"added: {path}: {v}" for v in new if v not in old])
        if new[:len(old)] == old:  # parameters added at the end of an operation
            return [], [f"added: {path}: {json.dumps(v)}" for v in new[len(old):]]
    if old != new:
        return [f"changed: {path}: {json.dumps(old)} -> {json.dumps(new)}"], []
    return [], []


def test_the_public_surface_is_the_documented_one():
    expected = json.loads(public_surface.FIXTURE.read_text(encoding="utf-8"))
    broken, added = _differences(expected, public_surface.surface())
    message = []
    if broken:
        message += ["Removed or changed: breaking, allowed only in 2.0 (docs/compatibility.md), unless the change only "
                    "adds "
                    "an optional parameter at the end of a signature:", *broken]
    if added:
        message += ["Additions (fine in a minor version):", *added]
    if message:
        message.append("If this is deliberate: python tests/public_surface.py --write, and update docs/public-api.md")
    assert not message, "\n".join(message)


@pytest.mark.parametrize("name", public_surface.MODULES)
def test_every_public_module_declares_its_names(name):
    module = importlib.import_module(name)
    assert module.__all__ and len(set(module.__all__)) == len(module.__all__)
    assert [item for item in module.__all__ if not hasattr(module, item)] == []


def test_the_public_names_are_documented():
    text = (Path(__file__).resolve().parents[1] / "docs" / "public-api.md").read_text(encoding="utf-8")
    missing = [f"{name}.{item}" for name in public_surface.MODULES
               for item in importlib.import_module(name).__all__ if f"`{item}" not in text]
    assert not missing, f"Describe these in docs/public-api.md: {missing}"


def test_the_new_public_homes_and_the_old_paths_agree():
    import pandas as pd
    import polars as pl

    from databroom.core import cells, engine
    from databroom.core.history_tracker import schema_of
    from databroom.core.ops import editing

    assert (cells.cell_value, cells.parse_cell_text, cells.cell_parser) == \
           (editing.cell_value, editing.parse_cell_text, editing.cell_parser)
    for df in (pd.DataFrame({"a": [1, 2], "b": ["x", None]}), pl.DataFrame({"a": [1, 2], "b": ["x", None]})):
        assert engine.schema(df) == dict(zip(*schema_of(df)))
        assert list(engine.schema(df)) == ["a", "b"]


def test_importing_the_public_modules_has_no_side_effects():
    """No warnings, no output: interfaces and scripts import them at start."""
    code = "import importlib\n" + "".join(f"importlib.import_module({name!r})\n" for name in public_surface.MODULES)
    result = subprocess.run([sys.executable, "-W", "error:::databroom", "-c", code], capture_output=True, text=True)
    assert result.returncode == 0, result.stderr
    assert result.stdout == "" and result.stderr == ""
