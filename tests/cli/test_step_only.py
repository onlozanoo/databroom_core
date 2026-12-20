"""`databroom clean` with only --step does not say that no operation was given."""

import pandas as pd
import pytest
from typer.testing import CliRunner

from databroom.cli.main import app

NOTHING = "No cleaning operations specified"


@pytest.fixture
def source(tmp_path):
    path = tmp_path / "data.csv"
    pd.DataFrame({"amount": [1, 5, 9]}).to_csv(path, index=False)
    return path


def run(source, *options):
    out = source.with_name("out.csv")
    result = CliRunner().invoke(app, ["clean", str(source), "--output-file", str(out), *options])
    assert result.exit_code == 0, result.output
    return result.output, pd.read_csv(out)


def test_only_steps(source):
    output, data = run(source, "--step", 'filter_rows={"where": "amount > 3"}')
    assert NOTHING not in output and list(data["amount"]) == [5, 9]


def test_flags_and_steps(source):
    output, data = run(source, "--rename-column", "--rename-column-old", "amount", "--rename-column-new", "total",
                       "--step", 'filter_rows={"where": "total > 3"}')
    assert NOTHING not in output and list(data["total"]) == [5, 9]


def test_nothing_to_do_is_still_reported(source):
    output, data = run(source)
    assert NOTHING in output and len(data) == 3
