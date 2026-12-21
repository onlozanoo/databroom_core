"""The CLI works when its output is thrown away (> NUL on Windows, > /dev/null elsewhere).

On Windows the NUL device says it is a terminal, and rich used the console API on it, which fails: `databroom clean`
stopped before saving its file (seen in 0.9.3 and 1.0 release checks)."""

import os
import subprocess
import sys

import pandas as pd


def test_clean_saves_its_file_when_the_output_is_discarded(tmp_path):
    pd.DataFrame({"Order ID": [1, 2], "Amount": [5.0, None]}).to_csv(tmp_path / "in.csv", index=False)
    done = subprocess.run(
        [sys.executable, "-m", "databroom.cli.main", "clean", "in.csv", "--standardize-column-names",
         "--output-file", "out.json"],
        cwd=tmp_path, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, encoding="utf-8", errors="replace",
        env={key: value for key, value in os.environ.items() if key not in ("PYTHONIOENCODING", "PYTHONUTF8")},
    )
    assert done.returncode == 0, done.stderr[-2000:]
    assert (tmp_path / "out.json").exists()
