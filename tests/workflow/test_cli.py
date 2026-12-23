"""``databroom workflow run``."""

import pandas as pd
import pytest
from typer.testing import CliRunner

from databroom import workflow as wf
from databroom.cli.main import app
from tests.workflow.graphs import edge, flow, operation, output, source
from tests.workflow.runs import chain, files, records, totals

runner = CliRunner()


def saved(tmp_path, workflow):
    path = tmp_path / "flow.json"
    wf.save_workflow(workflow, path)
    return str(path)


def run(*args):
    return runner.invoke(app, ["workflow", "run", *map(str, args)])


def test_it_runs_and_writes_the_outputs(tmp_path):
    inputs = files(tmp_path)
    path = saved(tmp_path, totals())
    done = run(path, "--input", f"loans={inputs['loans']}", "--input", f"clients={inputs['clients']}",
               "--output", f"out_totals={tmp_path / 'totals.csv'}", "--engine", "polars")
    assert done.exit_code == 0, done.output
    written = pd.read_csv(tmp_path / "totals.csv")
    assert records(written, "segment", "total") == [("Commercial", 200), ("Retail", 400)]
    assert "by_segment" in done.output


@pytest.mark.parametrize("case", ["unresolved", "failed", "unknown_output", "not_a_workflow", "bad_pair"])
def test_it_ends_with_an_error_and_writes_nothing(tmp_path, case):
    inputs = files(tmp_path)
    target = tmp_path / "out.csv"
    args = ["--input", f"loans={inputs['loans']}", "--output", f"out={target}"]
    workflow = chain()
    if case == "unresolved":
        args = args[2:]
    elif case == "failed":
        workflow = chain(operation("bad", "filter_rows", where="nope > 1"))
    elif case == "unknown_output":
        args[-1] = f"nope={target}"
    elif case == "bad_pair":
        args[1] = "loans"
    path = saved(tmp_path, workflow)
    if case == "not_a_workflow":
        path = inputs["loans"]
    done = run(path, *args)
    assert done.exit_code != 0 and not target.exists(), done.output


def test_an_existing_output_is_refused_before_running(tmp_path):
    inputs = files(tmp_path)
    target = tmp_path / "out.csv"
    target.write_text("old\n", encoding="utf-8")
    path = saved(tmp_path, chain())
    args = [path, "--input", f"loans={inputs['loans']}", "--output", f"out={target}"]
    refused = run(*args)
    assert refused.exit_code != 0 and target.read_text(encoding="utf-8") == "old\n"
    assert run(*args, "--overwrite").exit_code == 0 and "loan_id" in target.read_text(encoding="utf-8")


def test_part_of_it_can_be_run(tmp_path):
    inputs = files(tmp_path)
    path = saved(tmp_path, totals())
    done = run(path, "--input", f"loans={inputs['loans']}", "--scope", "until", "--target", "positive")
    assert done.exit_code == 0, done.output
    assert "positive" in done.output and "joined" not in done.output


def test_a_history_with_your_own_functions_runs_only_when_you_trust_it(tmp_path):
    files(tmp_path)
    code = "import pandas as pd\n\n\ndef double(df: pd.DataFrame):\n    return df.assign(balance=df['balance'] * 2)\n"
    node = source("s", "loans")
    node["config"]["definition"] = {"path": "loans.csv", "steps": [
        {"function": "custom_function", "kwargs": {"name": "double", "source": code, "params": {}}}]}
    path = saved(tmp_path, flow([node, output("out")], [edge("s", "out")]))
    target = tmp_path / "out.csv"
    refused = run(path, "--output", f"out={target}")
    assert refused.exit_code == 1 and not target.exists()
    assert run(path, "--output", f"out={target}", "--trust-code").exit_code == 0
    assert list(pd.read_csv(target)["balance"]) == [200, 400, 600]


def test_it_says_when_a_history_runs_on_the_file_given(tmp_path):
    inputs = files(tmp_path)
    node = source("s", "loans")
    node["config"]["definition"] = {"path": "loans.csv", "steps": [{"function": "drop_duplicates"}]}
    path = saved(tmp_path, flow([node, output("out")], [edge("s", "out")]))
    done = run(path, "--input", f"loans={inputs['loans']}")
    assert done.exit_code == 0 and "1 step" in done.output


def test_the_conversions_between_engines_are_listed(tmp_path):
    document = totals().document
    next(node for node in document["definition"]["nodes"] if node["id"] == "joined")["config"]["engine"] = "polars"
    path, given = saved(tmp_path, wf.parse_workflow(document)), files(tmp_path)
    result = run(path, "--input", f"loans={given['loans']}", "--input", f"clients={given['clients']}",
                 "--engine", "pandas")
    assert result.exit_code == 0
    assert "2 rows of 'unique' converted from pandas to polars" in result.output
