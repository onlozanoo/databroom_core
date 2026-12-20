"""The threshold of "remove empty" is the share of filled values needed to be kept, and the texts say so."""

import pandas as pd
import pytest

from databroom import Broom
from databroom.core import guides, registry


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
