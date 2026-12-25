"""The "Python (Databroom)" script uses only Databroom's public API (docs/public-api.md): a script written by 1.0 keeps
working with every 1.x."""

import ast
import os
import subprocess
import sys

import pandas as pd
import pytest

from databroom import Broom
from databroom.generators.base import CodeGenerator


def _script(tmp_path, engine):
    orders, clients = tmp_path / "orders.csv", tmp_path / "clients.csv"
    pd.DataFrame({"order": [1, 2, 2, 3], "amount": [5.0, 7.5, 7.5, 9.0], "note": [None] * 4}).to_csv(orders,
                                                                                                 index=False)
    pd.DataFrame({"order": [1, 2, 3], "client": ["a", "b", "c"]}).to_csv(clients, index=False)
    broom = Broom.from_file(str(orders)).add_dataset("clients", str(clients))
    broom.drop_duplicates().filter_rows(where="amount > 6").join(other="clients", on=["order"])
    generator = CodeGenerator("python")
    generator.load_history(broom.get_history(), datasets=broom.dataset_sources())
    path = tmp_path / "clean.py"
    generator.export_code(str(path), data_filename=str(orders), engine=engine)
    return path


# what gives data instead of a Broom: the attributes read after it are not the Broom's
DATA = {"get_df", "get_dataset", "datasets", "original_shape", "load_report"}


def _members_read_from_df(tree):
    """The attributes read from the Broom ``df``: ``df.a`` and the steps chained after it (``df.a(...).b``)."""
    members = set()
    for node in ast.walk(tree):
        if not isinstance(node, ast.Attribute):
            continue
        chain, base = [], node.value
        while isinstance(base, (ast.Attribute, ast.Call)):
            if isinstance(base, ast.Attribute):
                chain.append(base.attr)
            base = base.func if isinstance(base, ast.Call) else base.value
        if isinstance(base, ast.Name) and base.id == "df" and not DATA.intersection(chain):
            members.add(node.attr)
    return members


@pytest.mark.parametrize("engine", [None, "polars"])
def test_the_script_reads_only_public_members_of_broom(tmp_path, engine):
    members = _members_read_from_df(ast.parse(_script(tmp_path, engine).read_text(encoding="utf-8")))
    assert {"original_shape", "get_df", "add_dataset", "join"} <= members
    assert sorted(name for name in members if name.startswith("_") or not hasattr(Broom, name)) == []


@pytest.mark.parametrize("engine", [None, "polars"])
def test_the_script_runs_and_tells_the_shapes(tmp_path, engine):
    path = _script(tmp_path, engine)
    ran = subprocess.run([sys.executable, str(path)], cwd=tmp_path, capture_output=True, text=True, encoding="utf-8",
                         timeout=120, env={**os.environ, "PYTHONIOENCODING": "ascii"})  # it prints with any encoding
    assert ran.returncode == 0, ran.stderr
    assert "Original shape: (4, 3)" in ran.stdout and "Final shape: (2, 4)" in ran.stdout
    assert "Rows removed: 2" in ran.stdout


@pytest.mark.parametrize("engine", [None, "polars"])
def test_the_script_says_how_the_engine_is_chosen(tmp_path, engine):
    assert "polars for Excel files and from 50 MB on, pandas otherwise" in _script(tmp_path, engine).read_text(
        encoding="utf-8")
