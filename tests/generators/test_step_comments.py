"""CORE-101-003: the Markdown comment of a step travels with it (pipelines, histories) and is written in the generated
code, as comment lines, and in the notebooks, in a cell of its own. It never changes what the steps do."""

import ast
import json
import re
import subprocess

import pandas as pd
import pytest

from databroom import Broom
from databroom.core import history as history_tools
from databroom.core.execution import StepExecutionError, check_steps, run_steps
from databroom.core.pipeline_io import PipelineFormatError, build_document, clean_step, load_pipeline_document, migrate
from databroom.generators.base import CodeGenerator
from databroom.generators.emitters import tsql
from tests.generators.test_step_spans import (
    DATA,
    LANGUAGES,
    PYTHON_LANGUAGES,
    R_READY,
    RSCRIPT,
    _cells_as_script,
    _run_python,
)

NOTE = "**Why**: the empty column\n\n- agreed with *finance*\n- see [the note](https://example.com)"
#: Text that would run, end a comment or break a file if it were not written as comment lines
NASTY = ("\n\nimport os; os._exit(3)\r\n\"\"\"\n'''\nraise SystemExit\rquit(status = 3)\u2028stop('x')\x0bstop('y')\x85"
         "THROW 50001, 'x', 1;\n*/ SELECT 1 INTO #evil\nGO\nends with \\\n{{ steps }} {% raw %} $SRC $DST"
         "\x00\x1b[0m \ud800\n\n")

STEPS = [
    {"function": "remove_empty_cols", "kwargs": {}, "comment": NOTE},
    {"function": "clean_columns", "kwargs": {"remove_empty": False, "remove_accents": False}},
    {"function": "filter_rows", "kwargs": {"where": "importe > 3"}, "comment": "Only what counts"},
    {"function": "sort_rows", "kwargs": {"by": ["importe"], "descending": True}},
    {"function": "rename_columns", "kwargs": {"mapping": {"ciudad_nombre": "ciudad"}}, "comment": NASTY},
]


def without(steps):
    return [{key: value for key, value in step.items() if key != "comment"} for step in steps]


@pytest.fixture
def data_file(tmp_path):
    path = tmp_path / "ventas.csv"
    DATA.to_csv(path, index=False)
    return path


def _generator(language, path, steps):
    gen = CodeGenerator(language)
    gen.load_history(run_steps(Broom.from_csv(str(path), engine="pandas"), steps).get_history())
    return gen


# ---------------------------------------------------------------------------
# Pipelines and histories
# ---------------------------------------------------------------------------

def test_a_pipeline_keeps_the_comments(data_file, tmp_path):
    broom = run_steps(Broom.from_csv(str(data_file)), STEPS[:4])
    path = tmp_path / "pipeline.json"
    broom.save_pipeline(str(path))
    saved = load_pipeline_document(str(path))
    assert saved["version"] == 2
    assert [step.get("comment") for step in saved["steps"]] == [NOTE, None, "Only what counts", None]
    assert "comment" not in saved["steps"][1]

    again = Broom.from_csv(str(data_file))
    again.run_pipeline(path=str(path))
    assert build_document(again.get_history())["steps"] == saved["steps"]
    assert again.get_df().equals(run_steps(Broom.from_csv(str(data_file)), without(STEPS[:4])).get_df())


@pytest.mark.parametrize("blank", [None, "", "  \n\t "])
def test_a_blank_comment_is_none(blank):
    step = {"function": "remove_empty_cols", "args": [], "kwargs": {}}
    assert clean_step({**step, "comment": blank}) == step
    assert migrate([{**step, "comment": blank}])["steps"] == [step]
    record = run_steps(Broom(DATA), [{**step, "comment": blank}]).get_history()[0]
    assert "comment" not in record


def test_a_comment_must_be_text():
    step = {"function": "remove_empty_cols", "comment": ["a"]}
    with pytest.raises(PipelineFormatError, match="Step 1 .'remove_empty_cols'.: The comment of a step must be text"):
        migrate([step])
    with pytest.raises(StepExecutionError, match="must be text"):
        run_steps(Broom(DATA), [step])
    assert not check_steps(DATA, [step]).ok


def test_a_comment_runs_nothing_again():
    changed = [dict(step) for step in STEPS]
    changed[1]["comment"] = "New"
    assert history_tools.first_difference(STEPS, changed) == len(STEPS)
    replaced = history_tools.replace_step(STEPS, 0, {"function": "remove_empty_cols", "kwargs": {"threshold": 0.5}})
    assert replaced.steps[0]["comment"] == NOTE


# ---------------------------------------------------------------------------
# Scripts
# ---------------------------------------------------------------------------

def _comment_lines(text, mark):
    return [line for line in text.split("\n") if line.startswith(mark)]


@pytest.mark.parametrize("language", LANGUAGES)
def test_the_comment_is_above_the_code_of_its_step(data_file, language):
    gen = _generator(language, data_file, STEPS)
    lines = gen.render_script(data_file.as_posix()).split("\n")
    assert [step for step, _, _ in gen.step_spans] == [1, 2, 3, 4, 5]
    texts = {step: lines[first - 1:last] for step, first, last in gen.step_spans}
    mark = "--" if language == "sql" else "#"
    titled = language in ("pandas", "polars", "sql")
    written = [f"{mark} **Why**: the empty column", mark, f"{mark} - agreed with *finance*",
               f"{mark} - see [the note](https://example.com)"]
    assert texts[1][int(titled):int(titled) + 4] == written
    assert not texts[1][int(titled) + 4].startswith(mark)  # then its code
    assert texts[3][int(titled)] == f"{mark} Only what counts"
    for step in (2, 4):
        assert len(_comment_lines("\n".join(texts[step]), mark)) == int(titled)
    if not titled:  # a commented step is a statement of its own
        start = "df <- df" if language == "r" else "df = df"
        assert all(texts[step][0].startswith(start) for step in (2, 4))
        assert "filter" not in "\n".join(texts[4])


@pytest.mark.parametrize("language", LANGUAGES)
def test_without_comments_the_code_is_the_same(data_file, language):
    gen = _generator(language, data_file, STEPS)
    plain = _generator(language, data_file, without(STEPS)).generate_code()
    mark = "--" if language == "sql" else "#"
    commented = gen.generate_code()
    if language in ("pandas", "polars", "sql"):
        kept = [line for line in commented.split("\n") if not line.startswith(mark) or f"{mark} Step " in line]
        assert "\n".join(kept) == plain
    else:
        assert plain.count("df <- df" if language == "r" else "df = df") == 1  # one chain, as always


@pytest.mark.parametrize("language", PYTHON_LANGUAGES)
def test_nothing_in_a_comment_runs_in_python(data_file, tmp_path, language):
    with_text = _generator(language, data_file, STEPS).render_script(data_file.as_posix())
    plain = _generator(language, data_file, without(STEPS)).render_script(data_file.as_posix())
    if language != "python":  # the same program, comments aside
        assert ast.dump(ast.parse(with_text)) == ast.dump(ast.parse(plain))
    with_text.encode("utf-8")
    pd.testing.assert_frame_equal(_run_python(with_text, tmp_path, "a"), _run_python(plain, tmp_path, "b"))


@pytest.mark.skipif(not R_READY, reason="R with the tidyverse is not installed")
def test_nothing_in_a_comment_runs_in_r(data_file, tmp_path):
    out, results = tmp_path / "out.csv", []
    for steps in (STEPS, without(STEPS)):
        script = tmp_path / "script.R"
        script.write_text(_generator("r", data_file, steps).render_script(data_file.as_posix())
                          + f"\nwrite_csv(df_cleaned, {json.dumps(out.as_posix())})\n", encoding="utf-8")
        done = subprocess.run([RSCRIPT, str(script)], capture_output=True, text=True, encoding="utf-8", timeout=300)
        assert done.returncode == 0, done.stderr
        results.append(pd.read_csv(out))
        out.unlink()
    pd.testing.assert_frame_equal(*results)


def test_nothing_in_a_comment_runs_in_tsql(data_file):
    gen = _generator("sql", data_file, STEPS)
    script = gen.render_script("t.csv")
    assert not re.search(r"^\s*(GO|THROW 50001, 'x'.*|\*/.*)$", script.split("SET NOCOUNT ON;")[-1], flags=re.MULTILINE)
    assert "#evil" not in script.split("GO")[0]  # not one of the tables it drops
    code = "\n".join(line for line in gen.generate_code().split("\n") if not line.startswith("--"))
    plain = _generator("sql", data_file, without(STEPS)).generate_code()
    assert code == "\n".join(line for line in plain.split("\n") if not line.startswith("--"))
    assert tsql.SRC in script and "\x00" not in script  # the comment's own text is left as it is


@pytest.mark.parametrize("language", ["pandas", "r"])
def test_a_step_of_several_operations_says_it_once(data_file, language):
    step = {"function": "clean_columns", "kwargs": {}, "comment": "Names and empty columns"}
    code = _generator(language, data_file, [step, STEPS[3]]).generate_code()
    assert code.count("Names and empty columns") == 1
    if language == "r":
        assert re.search(r"# Names and empty columns\ndf <- df %>%\n  select\(.*\n  rename_with\(.*\n\ndf <- df", code)


def test_a_macro_says_it_once(data_file):
    definition = {"format": "databroom-macro", "version": 1, "name": "tidy", "title": "Tidy",
                  "fields": [], "steps": [{"function": "remove_empty_cols", "kwargs": {}},
                                          {"function": "sort_rows", "kwargs": {"by": ["Importe"]}}]}
    step = {"function": "macro", "kwargs": {"definition": definition}, "comment": "The usual"}
    for language in ("pandas", "r", "sql"):
        code = _generator(language, data_file, [step]).generate_code()
        assert code.count("The usual") == 1


def test_a_step_that_writes_no_code_keeps_its_comment(data_file):
    steps = [{"function": "remove_n_rows", "kwargs": {"n": 0}, "comment": "Nothing yet"}, STEPS[0]]
    gen = _generator("r", data_file, steps)
    assert gen.generate_code().startswith("# Nothing yet\n")
    gen.render_script("t.csv")
    assert [step for step, _, _ in gen.step_spans] == [1, 2]


# ---------------------------------------------------------------------------
# Notebooks
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("language", ["python", "pandas", "polars", "r"])
def test_the_notebook_has_a_cell_for_the_comment(data_file, language):
    gen = _generator(language, data_file, STEPS)
    cells = [(cell["cell_type"], "".join(cell["source"]))
             for cell in json.loads(gen.render_notebook(data_file.as_posix()))["cells"]]
    first = next(i for i, (_, text) in enumerate(cells) if text.startswith("## Step 1"))
    assert [kind for kind, _ in cells[first:first + 5]] == ["markdown", "markdown", "code", "markdown", "code"]
    assert cells[first + 1] == ("markdown", NOTE)  # as it was written
    assert "Why" not in cells[first][1]
    assert cells[first + 3][1].startswith("## Step 2")
    code = "\n".join(text for kind, text in cells if kind == "code")
    for text in ("finance", "Only what counts", "os._exit"):
        assert text not in code
    # without comments, the notebook has the cells it always had
    plain = json.loads(_generator(language, data_file, without(STEPS)).render_notebook(data_file.as_posix()))["cells"]
    kept = [cell for cell in cells if cell[1] not in (NOTE, "Only what counts") and "os._exit" not in cell[1]]
    assert len(kept) == len(plain) == len(cells) - 3


@pytest.mark.parametrize("language", PYTHON_LANGUAGES)
def test_the_notebook_gives_what_the_script_gives(data_file, tmp_path, language):
    gen = _generator(language, data_file, STEPS)
    notebook = json.loads(gen.render_notebook(data_file.as_posix()))
    script = gen.render_script(data_file.as_posix())
    pd.testing.assert_frame_equal(_run_python(_cells_as_script(notebook), tmp_path, "a"),
                                  _run_python(script, tmp_path, "b"))
