"""Macros: several steps saved as one operation."""

import copy
import json

import pandas as pd
import polars as pl
import pytest

from databroom import Broom
from databroom.core import execution, macros, registry

STEPS = [
    {"function": "remove_empty_rows", "kwargs": {"threshold": 0.5}},
    {"function": "filter_rows", "kwargs": {"where": "amount > 0"}},
    {"function": "rename_column", "kwargs": {"old": "city", "new": "town"}},
    {"function": "sort_rows", "kwargs": {"by": ["town"]}},
]
MACRO = {
    "format": "databroom-macro", "version": 1, "name": "clean_sales", "title": "Clean sales",
    "description": "What every sales file needs", "steps": STEPS,
    "fields": [
        {"name": "place", "label": "Place", "targets": [{"step": 2, "param": "old"}]},
        {"name": "condition", "label": "Condition", "default": "amount > 0",
         "targets": [{"step": 1, "param": "where"}]},
        {"name": "new_name", "default": "town", "targets": [{"step": 2, "param": "new"}, {"step": 3, "param": "by"}]},
    ],
}


@pytest.fixture
def sales():
    return pd.DataFrame({"city": ["Cali", "Bogotá", None, "Armenia"], "amount": [5, -1, None, 7]})


def changed(**values):
    return {**copy.deepcopy(MACRO), **values}


def test_a_macro_is_one_step(sales):
    broom = Broom(sales).apply("macro", definition=MACRO, params={"place": "city"})
    assert broom.get_df().to_dict("list") == {"town": ["Armenia", "Cali"], "amount": [7.0, 5.0]}
    (record,) = broom.get_history()
    assert record["function"] == "macro" and record["kwargs"]["params"] == {"place": "city"}
    assert [r["function"] for r in record["resolved"]["records"]] == [step["function"] for step in STEPS]
    broom.step_back()
    assert broom.get_df().equals(sales)


@pytest.mark.parametrize("engine", ["pandas", "polars"])
def test_it_gives_what_its_steps_give(sales, engine):
    data = sales if engine == "pandas" else pl.from_pandas(sales)
    params = {"place": "city", "condition": "amount < 100", "new_name": "where"}
    macro = Broom(data).apply("macro", definition=MACRO, params=params)
    loose = Broom(data)
    for function, kwargs in macros.read_macro(MACRO).expand(params):
        loose.apply(function, **kwargs)
    assert macro.engine == engine and macro.get_df().equals(loose.get_df())
    assert list(macro.get_df().columns) == ["where", "amount"]  # one field for two parameters


def test_no_permission_is_needed_and_it_survives_a_pipeline(sales, tmp_path):
    path = str(tmp_path / "p.json")
    broom = Broom(sales).apply("macro", definition=MACRO, params={"place": "city"})
    broom.save_pipeline(path)
    assert Broom(sales).run_pipeline(path=path).get_df().equals(broom.get_df())


def test_description_for_the_form():
    definition = macros.read_macro(MACRO)
    described = definition.describe()
    assert json.loads(json.dumps(described)) == described
    assert (described["name"], described["title"], described["description"]) == \
        ("clean_sales", "Clean sales", "What every sales file needs")
    place, condition, new_name = described["params"]
    assert (place["kind"], place["required"], place["must_exist"], place["ui"]["label"]) == \
        ("column", True, False, "Place")
    assert (condition["kind"], condition["required"], condition["default"]) == ("condition", False, "amount > 0")
    assert new_name["default"] == "town" and new_name["ui"]["label"] == "new_name"
    assert described["steps"] == STEPS


def test_the_document_kept_has_only_what_is_known():
    document = macros.read_macro(changed(extra=1, author="x")).document
    assert set(document) == {"format", "version", "name", "title", "description", "steps", "fields"}
    assert macros.read_macro(document).document == document


def test_a_failing_step_is_named(sales):
    broom = Broom(sales)
    with pytest.raises(macros.MacroError, match=r"step 3 of the macro \(rename_column\).*nope"):
        broom.apply("macro", definition=MACRO, params={"place": "nope"})
    assert broom.get_history() == [] and broom.get_df().equals(sales)


@pytest.mark.parametrize("params, message", [
    ({}, "Missing required parameter 'place'"),
    ({"place": "city", "other": 1}, "Unknown parameter"),
    ({"place": "city", "new_name": ""}, "new_name"),
])
def test_fields_are_checked_before_anything_runs(sales, params, message):
    with pytest.raises(registry.OperationError, match=message):
        Broom(sales).apply("macro", definition=MACRO, params=params)


@pytest.mark.parametrize("document, message", [
    (3, "not a Databroom macro"),
    ({"format": "databroom-pipeline", "steps": []}, "not a Databroom macro"),
    (changed(version=2), "newer version"),
    (changed(name="bad name"), "'name'"),
    (changed(steps=[]), "no steps"),
    (changed(steps=[{"function": "nope"}]), "not available"),
    (changed(steps=[{"function": "macro", "kwargs": {}}]), "own operation"),
    (changed(steps=[{"function": "custom_function", "kwargs": {}}]), "own operation"),
    (changed(steps=[{"function": "edit_cells", "kwargs": {"edits": []}}]), "position"),
    (changed(steps=[{"function": "join", "kwargs": {"other": "b", "on": ["id"]}}]), "another dataset"),
    (changed(steps=[{"function": "filter_rows", "kwargs": {"nope": 1}}]), "Unknown parameter"),
    (changed(fields=[{"name": "a", "targets": []}]), "not used"),
    (changed(fields=[{"name": "a", "targets": [{"step": 9, "param": "old"}]}]), "does not exist"),
    (changed(fields=[{"name": "a", "targets": [{"step": 0, "param": "old"}]}]), "does not exist"),
    (changed(fields=[MACRO["fields"][0], MACRO["fields"][0]]), "different 'name'"),
    (changed(fields=[MACRO["fields"][0], {"name": "b", "targets": [{"step": 2, "param": "old"}]}]), "same parameter"),
    (changed(fields=[{"name": "a", "targets": [{"step": 0, "param": "threshold"}, {"step": 1, "param": "where"}]}]),
     "different types"),
    (changed(fields=[{"name": "a", "default": None, "targets": [{"step": 1, "param": "where"}]}]), "empty by default"),
])
def test_unusable_documents(document, message):
    with pytest.raises(macros.MacroError if "Unknown" not in message else registry.OperationError, match=message):
        macros.read_macro(document)


def test_steps_that_cannot_be_part_of_a_macro():
    problem = macros.step_problem
    assert problem({"function": "filter_rows", "kwargs": {"where": "a > 1"}}) is None
    assert problem({"function": "aggregate", "kwargs": {"group_by": ["a"], "aggs": [], "output": "t"}}) == "output"
    assert problem({"function": "concat", "kwargs": {"others": ["b"]}}) == "datasets"
    assert problem({"function": "edit_cells", "kwargs": {}}) == "cells"
    assert problem({"function": "custom_function", "kwargs": {}}) == "own"
    assert problem({"function": "nope"}) == "unknown"
    assert set(macros.PROBLEMS) == {"unknown", "own", "cells", "datasets", "output"}


def test_proposed_fields_ask_for_the_columns_once(sales):
    fields = macros.propose_fields(STEPS + [{"function": "drop_columns", "kwargs": {"columns": ["town"]}},
                                            {"function": "keep_columns", "kwargs": {"columns": ["amount", "x"]}}])
    by_value = {repr(f["value"]): f for f in fields if f["ask"]}
    town = by_value["'town'"] if "'town'" in by_value else by_value["['town']"]
    assert len(town["targets"]) >= 2  # sort_rows.by and drop_columns.columns at least
    assert by_value["['amount', 'x']"]["kind"] == "columns"
    condition = next(f for f in fields if f["targets"] == [{"step": 1, "param": "where"}])
    assert (condition["ask"], condition["value"]) == (False, "amount > 0")
    assert len({f["name"] for f in fields}) == len(fields)
    # what is proposed is always accepted
    document = changed(steps=STEPS, fields=[
        {"name": f["name"], "targets": [t for t in f["targets"] if t["step"] < len(STEPS)]}
        for f in fields if f["ask"] and f["targets"][0]["step"] < len(STEPS)])
    macros.read_macro(document)


def test_every_operation_can_be_proposed_and_read_back():
    """The fields proposed for any step of the catalog make a valid macro."""
    from databroom.core import guides

    checked = 0
    for name, guide in guides.GUIDES.items():
        for scenario in guide.scenarios:
            step = {"function": name, "kwargs": scenario.params}
            if macros.step_problem(step) is not None:
                continue
            fields = [{"name": f["name"], "targets": f["targets"],
                       **({} if f["ask"] or f["value"] is None else {"default": f["value"]})}
                      for f in macros.propose_fields([step])]
            definition = macros.read_macro({"name": "m", "steps": [step], "fields": fields})
            values = {f["name"]: f["value"] for f in macros.propose_fields([step]) if f["value"] is not None}
            empty = {p.name: None for p in definition.params if p.required}
            (function, kwargs), = definition.expand({**empty, **values})
            assert function == name and scenario.params.items() <= kwargs.items()
            checked += 1
    assert checked > 80


def test_preview_is_exact_only_when_every_step_is(sales):
    rows = pd.concat([sales] * 3, ignore_index=True)
    row_wise = {"name": "m", "steps": STEPS[:3]}
    assert not execution.preview_step(rows, "macro", kwargs={"definition": row_wise}, sample_rows=4).approximate
    assert execution.preview_step(rows, "macro", kwargs={"definition": {"name": "m", "steps": STEPS}},
                                  sample_rows=4).approximate
