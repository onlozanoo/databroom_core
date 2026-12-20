# databroom/core/backends/polars/custom.py
"""What a user's own polars function returned, checked (also copied into the generated scripts)."""

import polars as pl


def own_polars_table(result):
    """The table a function returned (a LazyFrame is collected)."""
    if result is None:
        raise ValueError("the function returned nothing: end it with 'return df'")
    if isinstance(result, pl.LazyFrame):
        result = result.collect()
    if not isinstance(result, pl.DataFrame):
        raise ValueError(f"the function must return a polars DataFrame, not {type(result).__name__}")
    return result
