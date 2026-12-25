"""The scripts of workflows, run and compared with the direct run: every table and every value that a script makes, and
not only its results."""

import contextlib
import datetime
import glob
import io
import json
import math
import os
import re
import shutil
import subprocess
import warnings
from pathlib import Path
from typing import Any, Callable, Dict, NamedTuple, Tuple

import pandas as pd
import polars as pl

from databroom import workflow as wf
from databroom.core import custom
from tests.codegen_support import normalize
from tests.sql_support import load_frame

PYTHON = ("broom", "pandas", "polars")
EVERY = (*PYTHON, "r", "tsql")
CASES: Dict[str, "Case"] = {}


class Case(NamedTuple):
    """What makes a workflow from a folder, the languages that can say it and the options of its run."""

    make: Callable[[Path], wf.WorkflowDefinition]
    languages: Tuple[str, ...]
    options: Dict[str, Any]


def case(*languages, **options):
    """What the function gives is a case, called as it. ``options``: those of ``run_workflow``."""
    def keep(make):
        CASES[make.__name__] = Case(make, languages or EVERY, options)
        return make
    return keep


def cases_of(language):
    """The names of the cases, for ``parametrize``: those that a language cannot say are not among them."""
    return [name for name, item in CASES.items() if language in item.languages]


# -- the data -----------------------------------------------------------------------------------------------------

LOANS = """loan_id,client_id,segment,balance,opened,note
1,10,Retail,100.5,2024-01-31,first
2,20,SME,200,2024-02-29,
3,10,Retail,,2024-02-29,"a, b"
4,30,Corp,400,2023-12-31,it's
5,20,SME,500,,¿qué?
6,40,,50,2024-03-01,first
"""
CLIENTS = "client_id,city\n10,Lima\n20,Bogotá\n30,\n"


def files(folder, loans=LOANS, clients=CLIENTS):
    (folder / "loans.csv").write_text(loans, encoding="utf-8")
    (folder / "clients.csv").write_text(clients, encoding="utf-8")
    return {"loans": str(folder / "loans.csv"), "clients": str(folder / "clients.csv")}


def asked(name, folder):
    """``(the workflow of a case, the arguments of its run and of its code)``."""
    folder.mkdir(parents=True, exist_ok=True)
    given = files(folder)
    workflow = CASES[name].make(folder)
    sources = {node["config"]["source"] for node in workflow.nodes if node["kind"] == "source"}
    return workflow, {"inputs": {called: given[called] for called in sources}, "base_dir": folder,
                      **CASES[name].options}


def direct(workflow, options, engine=None):
    with custom.trusted():
        result = wf.run_workflow(workflow, **options, **({"engine": engine} if engine else {}))
    assert result.status == "success", {node.node_id: (node.status, node.message) for node in result.nodes.values()}
    return result


def code_of(workflow, language, options, **more):
    with custom.trusted():
        return wf.workflow_code(workflow, language, **options, **more)


def expected(workflow, result, code):
    """What each variable of a script is to be: ``(what it is, where it is from, the value or the table)``. Nothing for
    those of the branches that did not run."""
    kinds = {node["id"]: node["kind"] for node in workflow.nodes}
    found = {}
    for node_id, names in code.variables.items():
        node = result.nodes[node_id]
        for port, name in names.items():
            place = f"{node_id}.{port}"
            if node.status == "skipped":
                found[name] = "nothing", place, None
            elif kinds[node_id] == "value":
                found[name] = "value", place, node.value
            elif node.outputs and node.outputs.get(port, {}).get("type", "dataset") != "dataset":
                found[name] = "collection", place, result.collection(node_id, port)
            elif kinds[node_id] in ("for_each", "assert"):
                try:
                    found[name] = "table", place, result.data(node_id, port=port)
                except KeyError:
                    found[name] = "nothing", place, None
            else:
                found[name] = "table", place, result.data(node_id)
    return found


def said_by(result):
    return [node.shown["text"] for node in result.nodes.values() if node.shown and node.shown.get("text")]


# -- Python ---------------------------------------------------------------------------------------------------------

def executed(text, folder):
    """``(the variables that a script of Python leaves, what it says)``."""
    file = folder / f"script_{len(list(folder.glob('script_*.py')))}.py"
    file.write_text(text, encoding="utf-8")  # the functions in it are read from there
    space, said, before = {"__name__": "__main__"}, io.StringIO(), os.getcwd()
    try:
        os.chdir(folder)
        with contextlib.redirect_stdout(said), warnings.catch_warnings(), pl.Config():  # which the script changes
            warnings.simplefilter("ignore")
            exec(compile(text, str(file), "exec"), space)  # the code under test
    finally:
        os.chdir(before)
    return space, said.getvalue()


def types_of(table):
    return [re.sub(r"\[\w+\]", "", str(dtype)) for dtype in table.dtypes]  # not the unit of the dates


def check_python(workflow, language, options, folder):
    """The script does what the workflow does, node by node and with the same types. Returns its code."""
    code = code_of(workflow, language, options)
    space, said = executed(code.code, folder)
    result = direct(workflow, options, language if language in ("pandas", "polars") else None)
    wanted = expected(workflow, result, code)
    assert wanted, "the script has no variables to compare"
    for name, (what, place, value) in wanted.items():
        got = space.get(name)  # one that is only used in the branch that did not run is not even there
        if what == "nothing":
            assert got is None, f"{place} is there"
        elif what == "table":
            assert got is not None, f"{place} is not there"
            assert normalize(got) == normalize(value), place
            assert types_of(got) == types_of(value), place
        else:
            got = got.isoformat() if isinstance(got, datetime.date) else got
            assert got == value and type(got) is type(value), f"{place}: {got!r} != {value!r}"
    for text in said_by(result):
        assert text in said
    return code


# -- R ----------------------------------------------------------------------------------------------------------------

def rscript():
    found = os.environ.get("DATABROOM_RSCRIPT") or shutil.which("Rscript")
    return found or next(iter(sorted(glob.glob("C:/Program Files/R/R-*/bin/Rscript.exe"), reverse=True)), None)


def r_has(*packages):
    if not rscript():
        return False
    test = " && ".join(f"requireNamespace('{name}', quietly = TRUE)" for name in packages)
    done = subprocess.run([rscript(), "-e", f"quit(status = if ({test}) 0 else 1)"], capture_output=True)
    return done.returncode == 0


#: Runs the script of each folder and writes what is in the variables of its ``wanted.json``.
DRIVER = r"""
suppressPackageStartupMessages({library(tidyverse); library(jsonlite)})
plain <- function(v) {
  if (inherits(v, "POSIXct")) v <- format(v, "%Y-%m-%dT%H:%M:%S")
  if (inherits(v, "Date")) v <- format(v, "%Y-%m-%dT%H:%M:%S")
  if (is.factor(v)) v <- as.character(v)
  if (inherits(v, "vctrs_unspecified")) v <- rep(NA, length(v))
  I(unclass(v))
}
said_of <- function(x) {
  if (is.null(x)) return(list(what = "nothing"))
  if (is.data.frame(x)) return(list(what = "table", names = I(names(x)), rows = nrow(x),
                                    columns = unname(lapply(as.list(ungroup(x)), plain))))
  list(what = "value", value = if (inherits(x, c("Date", "POSIXct"))) format(x, "%Y-%m-%d") else x)
}
for (folder in readLines(commandArgs(trailingOnly = TRUE)[1], encoding = "UTF-8")) {
  setwd(folder)
  env <- new.env(parent = globalenv()); fail <- NULL
  said <- capture.output(tryCatch(
    suppressWarnings(source("script.R", local = env, encoding = "UTF-8")),
    error = function(e) fail <<- conditionMessage(e)))
  wanted <- fromJSON("wanted.json", simplifyVector = TRUE)
  made <- lapply(setNames(nm = wanted), function(name) said_of(get0(name, envir = env, inherits = FALSE)))
  text <- toJSON(list(fail = fail, said = I(said), made = made), auto_unbox = TRUE, na = "null", null = "null",
                 digits = NA)
  writeLines(text, "result.json", useBytes = TRUE)
}
"""


def run_r(folders, work):
    """Run the ``script.R`` of each folder, all of them in one process: each leaves its ``result.json``."""
    (work / "driver.R").write_text(DRIVER, encoding="utf-8")
    (work / "folders.txt").write_text("".join(f"{folder.as_posix()}\n" for folder in folders), encoding="utf-8")
    done = subprocess.run([rscript(), str(work / "driver.R"), str(work / "folders.txt")], capture_output=True)
    assert done.returncode == 0, done.stderr.decode("utf-8", "replace")[-2000:]


def write_r(workflow, options, folder, **more):
    """Write the script of R in a folder. Returns its code and what it is to give."""
    code = code_of(workflow, "r", options, **more)
    (folder / "script.R").write_text(code.code, encoding="utf-8")
    result = direct(workflow, options, "pandas")
    wanted = expected(workflow, result, code)
    (folder / "wanted.json").write_text(json.dumps(list(wanted)), encoding="utf-8")
    return code, wanted, said_by(result)


def _same_cell(value, got):
    if value is None or got is None:
        return value is None and got in (None, "NaN")
    if isinstance(value, bool) or isinstance(got, bool):
        return float(value) == float(got)
    if isinstance(value, datetime.datetime):
        return str(got)[:10] == value.isoformat()[:10] and (len(got) == 10 or got[:19] == value.isoformat()[:19])
    if isinstance(value, (int, float)):
        return isinstance(got, (int, float)) and math.isclose(value, got, rel_tol=1e-9, abs_tol=1e-9)
    return value == got


def _as_list(value):
    return value if isinstance(value, list) else [value]


def check_r(folder, wanted, texts=()):
    """What the script of a folder gave is what it was to give."""
    result = json.loads((folder / "result.json").read_text(encoding="utf-8"))
    assert not result["fail"], result["fail"]
    for name, (what, place, value) in wanted.items():
        got = result["made"][name]
        if what == "table":
            assert got["what"] == "table", f"{place}: {got}"
            columns, rows = normalize(value)
            assert (_as_list(got["names"]), got["rows"]) == (columns, len(rows)), place
            for number, (column, cells) in enumerate(zip(columns, got["columns"])):
                wrong = [(row[number], cell) for row, cell in zip(rows, _as_list(cells))
                         if not _same_cell(row[number], cell)]
                assert not wrong, f"{place}, {column}: {wrong}"
        else:
            assert got["what"] == what, f"{place}: {got}"
            assert what == "nothing" or _same_cell(value, got["value"]), f"{place}: {got['value']!r} != {value!r}"
    for text in texts:
        assert text in "\n".join(result["said"])


# -- SQL Server -------------------------------------------------------------------------------------------------------

def run_batches(cursor, script):
    """The tables that a script gives, in order."""
    found = []
    for batch in re.split(r"^\s*GO\s*$", script, flags=re.MULTILINE):  # as SSMS and sqlcmd
        cursor.execute(batch)
        while True:
            if cursor.description is not None:
                found.append(pd.DataFrame.from_records([tuple(row) for row in cursor.fetchall()],
                                                       columns=[column[0] for column in cursor.description]))
            if not cursor.nextset():
                break
    return found


def load_sources(cursor, tables):
    """Put each table in the server, with a column "row" that says the order of its rows. Returns their names."""
    for name, table in tables.items():
        load_frame(cursor, table, f"#in_{name}", row_id="row")
    return {name: f"#in_{name}" for name in tables}


def _same_tables(wanted, got):
    (columns, rows), (own, found) = normalize(wanted), normalize(got)
    return columns == own and len(rows) == len(found) and all(
        _same_cell(value, cell) if not isinstance(value, datetime.datetime) else value == cell
        for row, cells in zip(rows, found) for value, cell in zip(row, cells))


def check_tsql(workflow, options, tables, connection):
    """The script does in SQL Server what the workflow does, node by node. ``tables``: its data, by source."""
    cursor = connection.cursor()
    code = code_of(workflow, "tsql", options, sql_tables=load_sources(cursor, tables), sql_order_column="row")
    result = direct(workflow, options, "pandas")
    wanted = expected(workflow, result, code)
    values = {name: item for name, item in wanted.items() if item[0] == "value"}
    script = code.code + ("SELECT " + ", ".join(f"{name} AS [{name}]" for name in values) + ";\n" if values else "")
    given = run_batches(cursor, script)
    last = given.pop() if values else None
    for name, (_, place, value) in values.items():
        got = last[name].iloc[0]
        got = got.isoformat() if isinstance(got, datetime.date) else got.item() if hasattr(got, "item") else got
        assert _same_cell(value, got), f"{place}: {got!r} != {value!r}"
    for name, (what, place, table) in wanted.items():
        if what == "table":
            cursor.execute(f"SELECT * FROM {name} ORDER BY [_db_row]")
            got = pd.DataFrame.from_records([tuple(row) for row in cursor.fetchall()],
                                            columns=[column[0] for column in cursor.description])
            assert _same_tables(table, got.drop(columns="_db_row")), f"{place}: {normalize(got)}"
    outputs = [table for table in (result.data(node["id"]) for node in workflow.nodes
                                   if node["kind"] == "output" and node["id"] in result.nodes)]
    assert len(given) == len(outputs) or not outputs
    assert all(any(_same_tables(table, own) for own in given) for table in outputs)
    return code
