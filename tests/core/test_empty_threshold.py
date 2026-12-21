"""The threshold of "remove empty" is the share of filled values needed to be kept, and the texts say so."""

import pandas as pd
import polars as pl
import pytest
from typer.testing import CliRunner

from databroom import Broom
from databroom.cli.main import app
from databroom.core import guides, registry
from databroom.generators.base import CodeGenerator


@pytest.fixture
def frame():
    """20 rows; columns with 0%, 5%, 20% and 60% of missing values."""
    def column(missing):
        return [None] * missing + list(range(20 - missing))

    return pd.DataFrame({"full": column(0), "miss5": column(1), "miss20": column(4), "miss60": column(12)})


@pytest.mark.parametrize("threshold, kept", [
    (0.9, ["full", "miss5"]),
    (0.5, ["full", "miss5", "miss20"]),
    (0.1, ["full", "miss5", "miss20", "miss60"]),
])
def test_a_lower_threshold_keeps_more_columns(frame, threshold, kept):
    assert list(Broom(frame.copy()).clean_columns(empty_threshold=threshold).get_df().columns) == kept
    assert list(Broom(frame.copy()).remove_empty_cols(threshold=threshold).get_df().columns) == kept


@pytest.mark.parametrize("lang, filled, missing", [("en", "share of filled values", "more than 10% missing"),
                                                   ("es", "valores presentes", "más de un 10 % de faltantes")])
def test_help_describes_what_the_threshold_does(lang, filled, missing):
    param = {p.name: p for p in registry.get("clean_columns").params}["empty_threshold"]
    text = guides.param_help(param, lang)
    assert filled in text and missing in text


@pytest.mark.parametrize("operation", ["remove_empty_rows", "remove_empty_cols"])
def test_half_filled_example_is_not_called_stricter(operation):
    labels = {scenario.params.get("threshold"): scenario.label for scenario in guides.get_guide(operation).scenarios}
    assert labels[0.5] == "Keep if at least half is filled"


# -- clean_rows, clean_all and the command line ------------------------------------------------------------

@pytest.fixture
def gaps():
    """10 rows and 10 columns: the first row and the last column have half of their values; the others, 9 or 10."""
    frame = pd.DataFrame([[f"x{column}" for column in range(10)]] * 10, columns=[f"c{i}" for i in range(10)])
    frame.loc[0, "c4":"c8"] = None
    frame.loc[5:, "c9"] = None
    return frame


@pytest.mark.parametrize("engine", ["pandas", "polars"])
@pytest.mark.parametrize("threshold, rows", [(0.9, 9), (0.4, 10)])
def test_clean_rows_uses_its_threshold(gaps, engine, threshold, rows):
    data = pl.from_pandas(gaps) if engine == "polars" else gaps
    assert len(Broom(data).clean_rows(empty_threshold=threshold).get_df()) == rows


@pytest.mark.parametrize("engine", ["pandas", "polars"])
@pytest.mark.parametrize("threshold, shape", [(0.9, (9, 9)), (0.4, (10, 10))])
def test_clean_all_uses_one_threshold_for_columns_and_rows(gaps, engine, threshold, shape):
    data = pl.from_pandas(gaps) if engine == "polars" else gaps
    result = Broom(data).clean_all(empty_threshold=threshold)
    by_hand = Broom(data).clean_columns(empty_threshold=threshold).clean_rows(empty_threshold=threshold)
    assert result.get_df().shape == by_hand.get_df().shape == shape


def test_the_default_threshold_is_not_recorded(gaps):
    """Pipelines without it still run in versions whose clean_rows and clean_all do not have the parameter."""
    broom = Broom(gaps).clean_rows().clean_all()
    assert all("empty_threshold" not in step["kwargs"] for step in broom.get_history())
    assert Broom(gaps).clean_all(empty_threshold=0.5).get_history()[0]["kwargs"] == {"empty_threshold": 0.5}


@pytest.mark.parametrize("operation", ["clean_rows", "clean_all"])
@pytest.mark.parametrize("language", ["pandas", "polars"])
def test_scripts_use_the_threshold(gaps, operation, language):
    data = pl.from_pandas(gaps) if language == "polars" else gaps
    broom = getattr(Broom(data), operation)(empty_threshold=0.4)
    assert broom.get_df().shape == (10, 10)
    generator = CodeGenerator(language)
    generator.load_history(broom.get_history())
    space = {"df": data}
    exec(compile(_steps_only(generator), "script", "exec"), space)
    assert space["df"].shape == broom.get_df().shape


def _steps_only(generator):
    """The generated script with the table already loaded."""
    lines = generator.render_script(data_filename="x.csv").split("\n")
    return "\n".join(line for line in lines if not line.startswith("df = missing_integers_as_float(read_data("))


@pytest.mark.parametrize("flag, shape", [
    ("--clean-rows", (9, 10)),
    ("--clean-all", (9, 9)),
    ("--clean-columns", (10, 9)),
    ("--remove-empty-cols", (10, 9)),
    ("--remove-empty-rows", (9, 10)),
])
def test_the_command_line_threshold_reaches_every_flag(gaps, tmp_path, flag, shape):
    source, target = tmp_path / "in.csv", tmp_path / "out.csv"
    gaps.to_csv(source, index=False)

    def clean(*options):
        result = CliRunner().invoke(app, ["clean", str(source), flag, *options, "-o", str(target)])
        assert result.exit_code == 0, result.output
        return pd.read_csv(target).shape

    assert clean() == shape
    assert clean("--empty-threshold", "0.4") == (10, 10)
    if flag == "--remove-empty-cols":  # its old option still wins
        assert clean("--empty-threshold", "0.4", "--remove-empty-cols-threshold", "0.9") == shape
