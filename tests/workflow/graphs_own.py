"""Custom, macro and subpipeline nodes for the workflow tests."""

DOUBLE = '''import pandas as pd

def double(df: pd.DataFrame, factor: int = 2) -> pd.DataFrame:
    df["balance"] = df["balance"] * factor
    return df
'''

TIDY = {"format": "databroom-macro", "version": 1, "name": "tidy",
        "steps": [{"function": "filter_rows", "kwargs": {"where": "balance > 0"}}],
        "fields": [{"name": "condition", "default": "balance > 0", "targets": [{"step": 0, "param": "where"}]}]}


def custom(node_id, source=DOUBLE, name="double", **params):
    return {"id": node_id, "kind": "custom",
            "config": {"operation": "custom_function", "kwargs": {"name": name, "source": source, "params": params}}}


def macro(node_id, definition=TIDY, **params):
    return {"id": node_id, "kind": "custom",
            "config": {"operation": "macro", "kwargs": {"definition": definition, "params": params}}}


def pipeline(*steps, **datasets):
    return {"format": "databroom-pipeline", "version": 2, "datasets": datasets,
            "steps": [{"function": name, "kwargs": kwargs} for name, kwargs in steps]}


def subpipeline(node_id, document):
    return {"id": node_id, "kind": "subpipeline", "config": {"pipeline": document}}
