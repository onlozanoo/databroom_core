# databroom/core/backends/pandas/custom.py
"""What a user's own pandas function returned, checked (also copied into the generated scripts)."""

import pandas as pd


def own_pandas_table(result, before):
    """The table a function returned. Nothing may be lost on the way: repeated or unnamed columns and an index
    with labels (as ``groupby`` leaves) are errors that say what to do."""
    if result is None:
        raise ValueError("the function returned nothing: end it with 'return df'")
    if not isinstance(result, pd.DataFrame):
        raise ValueError(f"the function must return a pandas DataFrame, not {type(result).__name__}")
    repeated = list(dict.fromkeys(str(c) for c in result.columns[result.columns.duplicated()]))
    if repeated:
        raise ValueError(f"the function returned repeated column names: {repeated}")
    unnamed = [c for c in result.columns if not isinstance(c, str) and c not in before.columns]
    if unnamed:
        raise ValueError(f"column names must be text, not {unnamed[:5]}: use "
                         "df.columns = [str(c) for c in df.columns]")
    index = result.index
    if isinstance(index, pd.RangeIndex) and index.start == 0 and index.step == 1 and index.name is None:
        return result
    labels = [str(name) for name in index.names if name is not None]
    if labels or not pd.api.types.is_integer_dtype(index.dtype):
        if list(index.names) == list(before.index.names) and index.dtype == before.index.dtype:
            return result  # the data already had an index of its own
        raise ValueError(f"the function returned a table with {labels or 'labels'} in its index, and they would be "
                         "lost: end it with .reset_index()")
    return result.reset_index(drop=True)
