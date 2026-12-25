"""``databroom workflow run``."""

import json

import pandas as pd
import pytest
from typer.testing import CliRunner

from databroom import workflow as wf
from databroom.cli.main import app
from tests.workflow.branching import ROWS, assert_, branch, by_conditions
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


def branches(tmp_path):
    """A branch that fails and one that does not, saved with their data."""
    workflow = flow([source("s", "loans"), operation("bad", "filter_rows", where="nope > 1"), output("out_bad"),
                     output("out_good")], [edge("s", "bad"), edge("bad", "out_bad"), edge("s", "out_good")])
    return saved(tmp_path, workflow), f"loans={files(tmp_path)['loans']}"


def test_the_branches_that_finished_are_written_only_when_asked(tmp_path):
    path, given = branches(tmp_path)
    good, bad = tmp_path / "good.csv", tmp_path / "bad.csv"
    args = [path, "-i", given, "-o", f"out_good={good}", "-o", f"out_bad={bad}", "--error-policy", "fail_branch"]
    assert run(*args).exit_code == 1 and not good.exists()
    done = run(*args, "--allow-partial")
    assert done.exit_code == 1 and good.exists() and not bad.exists()
    assert "partial" in done.output and "Not written: 'out_bad' has no result" in done.output
    assert run(*args[:-1], "ignore").exit_code == 1


def test_the_report_is_written_also_when_it_fails(tmp_path):
    path, given = branches(tmp_path)
    report = tmp_path / "run.json"
    assert run(path, "-i", given, "--report", report).exit_code == 1
    written = json.loads(report.read_text(encoding="utf-8"))
    assert written["status"] == "failed" and written["artifacts"] == []
    assert [node["status"] for node in written["nodes"]][:2] == ["success", "failed"]
    again = run(path, "-i", given, "--report", report)
    assert again.exit_code == 1 and "file_exists" in again.output
    done = run(path, "-i", given, "-o", f"out_good={tmp_path / 'good.csv'}", "--scope", "until", "--target", "out_good",
               "--report", report, "--overwrite")
    assert done.exit_code == 0, done.output
    artifact = json.loads(report.read_text(encoding="utf-8"))["artifacts"][0]
    assert artifact["path"] == str(tmp_path / "good.csv")


def test_the_report_never_replaces_a_file_of_the_run(tmp_path):
    path, given = branches(tmp_path)
    before = (tmp_path / "loans.csv").read_bytes()
    for other in (path, tmp_path / "loans.csv"):
        done = run(path, "-i", given, "--report", other, "--overwrite")
        assert done.exit_code == 1 and "protected_path" in done.output
    assert (tmp_path / "loans.csv").read_bytes() == before


def test_a_step_passed_over_is_said(tmp_path):
    workflow = chain({**operation("bad", "filter_rows", where="nope > 1"), "on_error": {"fallback": "input"}})
    done = run(saved(tmp_path, workflow), "-i", f"loans={files(tmp_path)['loans']}")
    assert done.exit_code == 0 and "failed 1 time, 's' is used in its place" in " ".join(done.output.split())


def test_results_are_kept_in_a_folder_between_runs_when_it_is_given(tmp_path):
    inputs, folder = files(tmp_path), tmp_path / "kept"
    document = totals().document
    document["execution"] = {"cache_policy": "disk"}
    path = saved(tmp_path, wf.parse_workflow(document))
    given = [path, "--input", f"loans={inputs['loans']}", "--input", f"clients={inputs['clients']}"]
    assert "Not computed again" not in run(*given).output and not folder.exists()
    first = run(*given, "--cache-dir", folder, "--parallel", "1")
    assert first.exit_code == 0 and list(folder.glob("*.parquet")), first.output
    report = tmp_path / "run.json"
    again = run(*given, "--cache-dir", folder, "--report", report)
    assert again.exit_code == 0 and "Not computed again: 6 of 8 nodes" in again.output, again.output
    nodes = {node["node_id"]: node for node in json.loads(report.read_text(encoding="utf-8"))["nodes"]}
    assert nodes["by_segment"]["cached_in"] == "disk" and nodes["sLoans"]["cached_in"] is None
    # without room on disk, nothing is taken from it
    none = run(*given, "--cache-dir", folder, "--disk-mb", "0")
    assert none.exit_code == 0 and "Not computed again" not in none.output


@pytest.mark.parametrize("option", [("--parallel", "0"), ("--parallel", "99"), ("--memory-mb", "-1"),
                                    ("--disk-mb", "-1")])
def test_a_wrong_limit_is_refused(tmp_path, option):
    inputs = files(tmp_path)
    done = run(saved(tmp_path, chain()), "--input", f"loans={inputs['loans']}", *option)
    assert done.exit_code != 0


def test_the_limits_of_a_folder_need_the_folder(tmp_path):
    inputs = files(tmp_path)
    done = run(saved(tmp_path, chain()), "--input", f"loans={inputs['loans']}", "--disk-mb", "100")
    assert done.exit_code == 2 and "--cache-dir" in done.output


def test_an_input_without_a_name_says_how_to_give_it(tmp_path):
    done = run(saved(tmp_path, chain()), "--input", "loans.csv")
    assert done.exit_code == 2 and "--input 'loans.csv'" in done.output and "NAME=PATH" in done.output


def test_it_says_which_nodes_give_their_snapshot(tmp_path):
    inputs = files(tmp_path)
    result = wf.run_workflow(totals(), inputs=inputs)
    kept = wf.set_snapshot(totals(), "joined", wf.take_snapshot(result, "joined", tmp_path / "kept", base_dir=tmp_path))
    wf.save_workflow(kept, tmp_path / "flow.json")
    (tmp_path / "loans.csv").unlink()  # what it was made from is not needed
    done = run(tmp_path / "flow.json", "-o", f"out_totals={tmp_path / 'totals.csv'}")
    assert done.exit_code == 0, done.output
    assert "Node 'joined': its snapshot of 20" in done.output and (tmp_path / "totals.csv").is_file()
    snapshot = next(node for node in kept.nodes if node["id"] == "joined")["snapshot"]
    over = run(tmp_path / "flow.json", "-o", f"out_totals={tmp_path / snapshot['path']}", "--overwrite")
    assert over.exit_code == 1 and "protected_path" in over.output  # the results are never written over it


def with_a_parameter(tmp_path, **more):
    from tests.workflow.bound import declared, filtered

    return saved(tmp_path, filtered(declared("min_balance", **more), declared("until", "date", nullable=True),
                                    declared("exact", "bool", default=False), declared("name", "string", default="x")))


def written(tmp_path, *args, **more):
    inputs, target = files(tmp_path), tmp_path / "out.csv"
    done = run(with_a_parameter(tmp_path, **more), "--input", f"loans={inputs['loans']}", "--output", f"out={target}",
               "--overwrite", *args)
    return done, list(pd.read_csv(target)["loan_id"]) if done.exit_code == 0 else None


def test_parameters_are_given_by_their_name(tmp_path):
    assert written(tmp_path, "--param", "min_balance=150")[1] == [2, 3]
    assert written(tmp_path, "--param", "min_balance=-1.5e0", "--param", "until=2024-01-31", "--param", "exact=true",
                   "--param", "name=a=b")[1] == [1, 2, 3]
    done, rows = written(tmp_path, "--param", "until=null", "--param", "name=150", default=250)
    assert rows == [3] and "min_balance" in done.output and "250" in done.output


def test_parameters_are_given_in_a_file(tmp_path):
    values = tmp_path / "may.json"
    values.write_text(json.dumps({"min_balance": 150, "until": "2024-05-31"}), encoding="utf-8")
    assert written(tmp_path, "--params-file", str(values))[1] == [2, 3]
    # the option is nearer
    assert written(tmp_path, "--params-file", str(values), "--param", "min_balance=250")[1] == [3]
    before = values.read_text(encoding="utf-8")
    done = run(with_a_parameter(tmp_path, default=1), "--input", f"loans={tmp_path / 'loans.csv'}", "--output",
               f"out={values}", "--params-file", values, "--overwrite")
    assert done.exit_code != 0 and values.read_text(encoding="utf-8") == before


@pytest.mark.parametrize("args, said", [
    ([], "missing_parameter"), (["--param", "min_balance"], "--param"),
    (["--param", "min_balance=abc"], "incompatible_type"),
    (["--param", "min_balance=nan"], "incompatible_type"), (["--param", "nope=1"], "unknown_parameter"),
    (["--param", "min_balance=1", "--param", "min_balance=2"], "--param"),
    (["--param", "min_balance=1", "--param", "exact=yes"], "incompatible_type"),
    (["--param", "min_balance=1", "--param", "until=31/01/2024"], "incompatible_type"),
    (["--param", "min_balance=null"], "incompatible_type"),
])
def test_a_wrong_value_ends_with_an_error(tmp_path, args, said):
    done, _ = written(tmp_path, *args)
    assert done.exit_code != 0 and said in done.output, done.output


def test_a_file_that_does_not_hold_values_is_refused(tmp_path):
    values = tmp_path / "may.json"
    for text in ("[1]", "{", '{"min_balance": "150"}'):
        values.write_text(text, encoding="utf-8")
        assert written(tmp_path, "--params-file", str(values))[0].exit_code != 0


def test_the_report_says_the_values(tmp_path):
    written(tmp_path, "--param", "min_balance=150", "--report", str(tmp_path / "run.json"))
    report = json.loads((tmp_path / "run.json").read_text(encoding="utf-8"))
    assert report["parameters"][0] == {"id": "min_balance", "type": "float", "value": 150, "level": "run"}


def test_it_says_what_the_decisions_chose_and_does_not_write_what_they_left_out(tmp_path):
    inputs, kept = files(tmp_path), tmp_path / "small.csv"
    kept.write_text("old\n", encoding="utf-8")
    cases = by_conditions("size", {"n_rows": ROWS}, big="n_rows > 1", any="n_rows > 0")
    cases["config"]["cases"][0]["label"] = "Many loans"
    path = saved(tmp_path, flow([source("s", "loans"), cases, operation("few"), output("big"),
                                 output("small")],
                                [edge("s", "size"), branch("size", "case:big", "big"),
                                 branch("size", "other", "few"), edge("few", "small")]))
    done = run(path, "-i", f"loans={inputs['loans']}", "-o", f"big={tmp_path / 'big.csv'}", "-o", f"small={kept}",
               "--overwrite", "--report", tmp_path / "run.json")
    assert done.exit_code == 0, done.output
    assert "Node 'size': it chose 'Many loans' (also met: 'any'). Left out: few, small" in done.output
    assert "Not written: 'small' is in a branch that 'size' did not choose" in done.output
    assert "stays as it was" in done.output and kept.read_text(encoding="utf-8") == "old\n"
    assert (tmp_path / "big.csv").exists()
    said = json.loads((tmp_path / "run.json").read_text(encoding="utf-8"))
    assert said["skipped_outputs"] == {"small": "small"} and [item["name"] for item in said["artifacts"]] == ["big"]


@pytest.mark.parametrize("limits, code", [({"warning": 0}, 0), ({"info": 0}, 0), ({"critical": 0}, 1)])
def test_it_says_the_rules_that_are_not_met(tmp_path, limits, code):
    inputs, target = files(tmp_path), tmp_path / "out.csv"
    rule = {"type": "range", "column": "balance", "min": 150, "name": "enough", "limits": limits}
    rules = assert_("rules", rule, {"type": "table", "expr": "n_rows > 0"}, n_rows=ROWS)
    path = saved(tmp_path, flow([source("s", "loans"), rules, output("out")],
                                [edge("s", "rules"), edge("rules", "out", source_port="data")]))
    done = run(path, "-i", f"loans={inputs['loans']}", "-o", f"out={target}")
    assert done.exit_code == code and target.exists() == (code == 0), done.output
    assert "Node 'rules': 1 of 2 rules met" in done.output
    assert ("Warnings: 1" in done.output) == ("warning" in limits)
    assert "'enough' (" in done.output
