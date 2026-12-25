"""``databroom workflow code``."""

import json
import os
import subprocess
import sys

import pytest
from typer.testing import CliRunner

from databroom import workflow as wf
from databroom.cli.main import app
from tests.workflow import coding
from tests.workflow.bound import declared, param
from tests.workflow.branching import branch, if_
from tests.workflow.coded import line, where
from tests.workflow.graphs import edge, flow, output, source
from tests.workflow.graphs_own import custom

runner = CliRunner()


@pytest.fixture
def folder(tmp_path):
    coding.files(tmp_path)
    return tmp_path


def code(folder, workflow, *args, data=True):
    wf.save_workflow(workflow, folder / "flow.json")
    given = ["-i", f"loans={folder / 'loans.csv'}"] if data else []
    return runner.invoke(app, ["workflow", "code", str(folder / "flow.json"), *given, *map(str, args)])


FILTERED = line(where("n", "balance > low", low=param("low")), parameters=[declared("low", default=60.0)])


@pytest.mark.parametrize("language", coding.PYTHON)
def test_a_script_goes_to_a_file_and_says_its_tables_with_any_encoding(folder, language):
    (folder / "loans.csv").write_text("loan_id,balance,segment\n1,70,A\u00f1o \u2192\n2,90,B\n", encoding="utf-8")
    wf.save_workflow(line(where("n", "segment != 'a\u00f1o'")), folder / "flow.json")
    env = {**os.environ, "PYTHONIOENCODING": "cp1252"}  # what a redirected output has in Windows
    with open(folder / "script.py", "wb") as script:  # as with > script.py
        subprocess.run([sys.executable, "-m", "databroom.cli.main", "workflow", "code", "flow.json", "-l", language,
                        "-i", "loans=loans.csv"], cwd=folder, env=env, stdout=script, check=True)
    assert "a\u00f1o" in (folder / "script.py").read_text(encoding="utf-8")
    done = subprocess.run([sys.executable, "script.py"], cwd=folder, env=env, capture_output=True, encoding="cp1252")
    assert done.returncode == 0 and "A\u00f1o ?" in done.stdout, done.stderr[-2000:]


def test_it_shows_the_script(folder):
    done = code(folder, FILTERED)
    assert done.exit_code == 0, done.output
    assert "from databroom import Broom" in done.output and "low = 60.0" in done.output


@pytest.mark.parametrize("language", ["pandas", "polars", "broom"])
def test_the_file_it_writes_runs(folder, language):
    done = code(folder, FILTERED, "-l", language, "-p", "low=150", "-o", folder / "script.py")
    assert done.exit_code == 0 and "Written" in done.output, done.output
    space, _ = coding.executed((folder / "script.py").read_text(encoding="utf-8"), folder)
    assert space["out"]["loan_id"].to_list() == [2, 4, 5]


def test_an_ipynb_file_is_a_notebook(folder):
    done = code(folder, FILTERED, "-l", "r", "-o", folder / "notebook.ipynb")
    assert done.exit_code == 0, done.output
    assert json.loads((folder / "notebook.ipynb").read_text(encoding="utf-8"))["metadata"]["kernelspec"]["name"] == "ir"
    done = code(folder, FILTERED, "-l", "sql", "-o", folder / "sql.ipynb")
    assert done.exit_code == 1 and "SQL Server" in done.output and not (folder / "sql.ipynb").exists()


def test_what_the_language_cannot_do_is_an_error_or_a_stop(folder):
    workflow = flow([source("s", "loans"), if_("d"), where("a", "balance > 1"), output("out")],
                    [edge("s", "d"), branch("d", "true", "a"), edge("a", "out")])
    done = code(folder, workflow, "-l", "sql", "-o", folder / "script.sql")
    assert done.exit_code == 1 and "'d': it chooses between branches" in done.output
    assert not (folder / "script.sql").exists()
    done = code(folder, workflow, "-l", "sql", "-o", folder / "script.sql", "--allow-partial-code")
    assert done.exit_code == 0 and "The script stops at 'd'" in done.output
    assert "THROW 50001" in (folder / "script.sql").read_text(encoding="utf-8")


def test_the_tables_of_sql_server(folder):
    done = code(folder, FILTERED, "-l", "sql", "--sql-table", "loans=[risk].[Loans]", "--sql-order-column", "loan_id")
    assert done.exit_code == 0 and "FROM [risk].[Loans];" in done.output, done.output
    assert "ORDER BY [loan_id]" in done.output


def test_a_part_of_the_workflow(folder):
    workflow = flow([source("s", "loans"), where("a", "balance > 1"), where("b", "balance > 2"), output("A"),
                     output("B")], [edge("s", "a"), edge("s", "b"), edge("a", "A"), edge("b", "B")])
    done = code(folder, workflow, "-l", "pandas", "--scope", "until", "--target", "b")
    assert done.exit_code == 0 and "# b: filter_rows" in done.output and "# a: filter_rows" not in done.output


def test_nothing_is_replaced_without_asking(folder):
    target = folder / "script.py"
    target.write_text("mine", encoding="utf-8")
    done = code(folder, FILTERED, "-o", target)
    assert done.exit_code == 1 and target.read_text(encoding="utf-8") == "mine", done.output
    assert code(folder, FILTERED, "-o", target, "--overwrite").exit_code == 0
    assert "Broom" in target.read_text(encoding="utf-8")
    done = code(folder, FILTERED, "-o", folder / "loans.csv", "--overwrite")  # one of the files it reads
    assert done.exit_code == 1 and (folder / "loans.csv").read_text(encoding="utf-8") == coding.LOANS


@pytest.mark.parametrize("args,message", [
    (["-l", "cobol"], "cobol"), (["--sql-table", "loans"], "NAME=TABLE"), (["-p", "nope=1"], "nope"),
    (["--scope", "until"], "target"),
])
def test_what_it_cannot_understand_is_an_error(folder, args, message):
    done = code(folder, FILTERED, *args)
    assert done.exit_code != 0 and message in done.output, done.output


def test_a_function_of_the_user_needs_permission(folder):
    done = code(folder, line(custom("mine")), "-l", "pandas")
    assert done.exit_code == 1, done.output
    done = code(folder, line(custom("mine")), "-l", "pandas", "--trust-code")
    assert done.exit_code == 0 and "def double" in done.output, done.output


def test_what_is_different_is_said_apart(folder):
    done = code(folder, FILTERED, data=False)
    assert done.exit_code == 0 and "Note: 'loans': there is no file with its data" in done.output
