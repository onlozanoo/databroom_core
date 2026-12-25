"""The script of a workflow gives, in each language, what the workflow gives: every node of every case is compared."""

import pandas as pd
import pytest

from tests.sql_support import mssql_connection
from tests.workflow import coded, coding
from tests.workflow.coding import PYTHON, asked, cases_of, check_python, check_r, check_tsql, direct, r_has, write_r

assert coded.__all__  # the cases are kept when it is read


@pytest.mark.parametrize("language,name", [(language, name) for language in PYTHON for name in cases_of(language)])
def test_the_python_script_does_the_same(tmp_path, language, name):
    workflow, options = asked(name, tmp_path)
    code = check_python(workflow, language, options, tmp_path)
    assert code.language == language and not code.problems


@pytest.fixture(scope="module")
def in_r(tmp_path_factory):
    """Every script of R, run in one process: what each one is to give and where what it gave is."""
    if not r_has("tidyverse", "readxl", "jsonlite"):
        pytest.skip("Rscript with tidyverse, readxl and jsonlite not available")
    found, work = {}, tmp_path_factory.mktemp("r")
    for name in cases_of("r"):
        folder = work / name
        workflow, options = asked(name, folder)
        found[name] = folder, *write_r(workflow, options, folder)
    coding.run_r([folder for folder, *_ in found.values()], work)
    return found


@pytest.mark.parametrize("name", cases_of("r"))
def test_the_r_script_does_the_same(in_r, name):
    folder, code, wanted, texts = in_r[name]
    assert wanted and not code.problems
    check_r(folder, wanted, texts)


@pytest.mark.parametrize("name", cases_of("tsql"))
def test_the_sql_script_does_the_same(tmp_path, name):
    connection = mssql_connection()
    try:
        workflow, options = asked(name, tmp_path)
        tables = {called: pd.read_csv(path) for called, path in options["inputs"].items()}
        code = check_tsql(workflow, options, tables, connection)
        assert not code.problems
    finally:
        connection.close()


def test_a_script_does_not_change_the_tables_of_others(tmp_path):
    """Two nodes that change the same column of the same table get it as it was."""
    from tests.workflow.graphs import edge, flow, output, source
    from tests.workflow.looping import derived

    workflow = flow([source("s", "loans"), derived("a", balance="balance * 2"), derived("b", balance="balance + 1"),
                     output("A"), output("B")],
                    [edge("s", "a"), edge("s", "b"), edge("a", "A"), edge("b", "B")])
    options = {"inputs": {"loans": coding.files(tmp_path)["loans"]}}
    first = direct(workflow, options).data("s")["balance"].tolist()[0]
    for language in PYTHON:
        code = check_python(workflow, language, options, tmp_path)
        space, _ = coding.executed(code.code, tmp_path)
        assert space[code.variables["s"]["dataset"]]["balance"].to_list()[0] == first == 100.5
