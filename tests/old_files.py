"""To compare what this version gives with what an earlier one left in tests/fixtures/."""

import io

import pandas as pd


def comparable(df):
    """The data without what depends on the pandas version that holds it, not on Databroom: the time unit of dates
    (pandas 3 reads microseconds) and how text is stored (``object`` or the ``str`` dtype of pandas 3)."""
    columns = {}
    for name in df.columns:
        column = df[name]
        if pd.api.types.is_datetime64_any_dtype(column):
            column = column.astype("datetime64[ns]")
        elif column.dtype == object or isinstance(column.dtype, pd.StringDtype):
            column = column.astype(object).where(column.notna(), None)
        columns[name] = column
    return pd.DataFrame(columns)


def through_parquet(df):
    """As the expected data, which stores a missing text as None (NaN in memory)."""
    buffer = io.BytesIO()
    df.reset_index(drop=True).to_parquet(buffer, index=False)
    return pd.read_parquet(buffer)
