"""databroom run with a pipeline that carries a user's own Python function."""

import pandas as pd
import pytest
from typer.testing import CliRunner

from databroom import Broom
from databroom.cli.main import app

SOURCE = '''import pandas as pd
open({marker!r}, "w").close()


def double(df: pd.DataFrame, column: str) -> pd.DataFrame:
    df[column] = df[column] * 2
    return df
'''


@pytest.fixture
def files(tmp_path):
    marker = tmp_path / "ran"
    data = pd.DataFrame({"n": [1, 2]})
    data.to_csv(tmp_path / "data.csv", index=False)
    broom = Broom(data).apply_function(SOURCE.format(marker=str(marker)), column="n")
    broom.save_pipeline(str(tmp_path / "p.json"))
    marker.unlink()
    return tmp_path, marker


def run(folder, *options):
    return CliRunner().invoke(app, ["run", str(folder / "data.csv"), str(folder / "p.json"),
                                    "-o", str(folder / "out.csv"), *options])


def test_code_is_refused_and_named(files):
    folder, marker = files
    result = run(folder)
    assert result.exit_code == 1
    assert "double (step 1, 7 lines" in result.output and "--trust-code" in result.output
    assert not marker.exists() and not (folder / "out.csv").exists()


def test_trusted_code_runs(files):
    folder, marker = files
    result = run(folder, "--trust-code", "-c", str(folder / "script.py"), "-l", "pandas")
    assert result.exit_code == 0, result.output
    assert pd.read_csv(folder / "out.csv")["n"].tolist() == [2, 4]
    assert marker.exists() and "def double(" in (folder / "script.py").read_text(encoding="utf-8")
