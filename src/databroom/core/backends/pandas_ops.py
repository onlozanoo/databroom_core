# databroom/core/backends/pandas_ops.py
"""pandas implementations of the primitive cleaning operations."""

from typing import List

import pandas as pd

from databroom.core.backends._text import (
    clean_text_value,
    coerce_columns_list,
    transform_column_names,
)
from databroom.core.engine import copy_df


def remove_empty_cols(df: pd.DataFrame, threshold: float = 0.9) -> pd.DataFrame:
    """Remove columns with fewer than threshold * n_rows non-null values."""
    thresh = int(threshold * len(df))
    return df.dropna(axis=1, thresh=thresh)


def remove_empty_rows(df: pd.DataFrame, threshold: float = 0.9) -> pd.DataFrame:
    """Remove rows with fewer than threshold * n_cols non-null values."""
    thresh_count = int(threshold * df.shape[1])
    return df.dropna(axis=0, thresh=thresh_count).reset_index(drop=True)


def clean_columns(df: pd.DataFrame,
                  remove_empty: bool = True,
                  empty_threshold: float = 0.9,
                  snake_case: bool = True,
                  remove_accents: bool = True) -> pd.DataFrame:
    """Remove empty columns, strip accents and snake_case column names."""
    result_df = copy_df(df)
    if remove_empty:
        result_df = remove_empty_cols(result_df, threshold=empty_threshold)
    result_df.columns = transform_column_names(result_df.columns, remove_accents, snake_case)
    return result_df


def clean_rows(df: pd.DataFrame,
               remove_empty: bool = True,
               clean_text: bool = True,
               remove_accents: bool = True,
               snakecase: bool = True,
               empty_threshold: float = 0.9) -> pd.DataFrame:
    """Remove empty rows and clean text values."""
    result_df = copy_df(df)
    if remove_empty:
        result_df = remove_empty_rows(result_df, threshold=empty_threshold)
    if clean_text:
        result_df = result_df.map(
            lambda val: clean_text_value(val, remove_accents=remove_accents, snakecase=snakecase)
        )
    return result_df


def rename_column(df: pd.DataFrame, old: str, new: str) -> pd.DataFrame:
    """Rename a single column."""
    return copy_df(df).rename(columns={old: new})


def reorder_columns(df: pd.DataFrame, columns: List[str]) -> pd.DataFrame:
    """Move the given columns to the front, keeping the rest in order."""
    desired_order = coerce_columns_list(columns)
    remaining = [col for col in df.columns if col not in desired_order]
    result_df = df[desired_order + remaining]
    return copy_df(result_df)


def drop_columns(df: pd.DataFrame, columns: List[str]) -> pd.DataFrame:
    """Drop the given columns."""
    result_df = df.drop(columns=coerce_columns_list(columns))
    return copy_df(result_df)


def keep_columns(df: pd.DataFrame, columns: List[str]) -> pd.DataFrame:
    """Keep only the given columns, in the given order."""
    result_df = df[coerce_columns_list(columns)]
    return copy_df(result_df)


def promote_headers(df: pd.DataFrame, row_index: int = 0, drop_promoted_row: bool = True) -> pd.DataFrame:
    """Use a row as the column headers."""
    result_df = copy_df(df)
    result_df.columns = result_df.iloc[row_index].astype(str).tolist()
    if drop_promoted_row:
        result_df = result_df.drop(result_df.index[row_index]).reset_index(drop=True)
    return result_df


def remove_n_rows(df: pd.DataFrame, n: int, last: bool = False) -> pd.DataFrame:
    """Remove the first or last n rows."""
    if n == 0:
        return copy_df(df)
    if last:
        return df.iloc[:-n].copy()
    return df.iloc[n:].copy()
