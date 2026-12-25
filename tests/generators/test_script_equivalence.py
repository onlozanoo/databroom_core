"""Steps whose script did something else than the step, or did not run, until the code of workflows compared them all:
the script gives what the step gives, in Python, R and SQL Server."""

import datetime
import json

import pandas as pd
import pytest

from databroom import Broom
from databroom.core.expr import parse_expression
from databroom.core.expr.nodes import columns_used
from databroom.generators.base import CodeGenerator
from databroom.generators.emitters import UntranslatableStepError
from tests.codegen_support import normalize, run_engine, run_python, run_tsql
from tests.sql_support import mssql_connection
from tests.workflow import coding

DATA = pd.DataFrame({
    "loan_id": [1, 2, 3, 4, 5], "balance": [100.0, 0.0, None, 400.0, 500.0],
    "segment": ["b", "B", None, "ä", "a"], "day": pd.to_datetime(["2024-02-28", "2024-02-29", None, "2024-03-01",
                                                                  "2024-02-29"]),
    "ok": [True, False, True, False, True]})
OTHER = pd.DataFrame({"city": ["x", "y", "z", "w", "v"]})
KEYS = pd.DataFrame({"loan_id": [1, 3, 9]})


def derive(**expressions):
    return "derive", {"expressions": expressions}


def where(text, keep=True):
    return "filter_rows", {"where": text, "keep": keep}


KNOWN = "handle_missing", {"strategy": "value", "value": "-", "columns": ["segment"]}

# name -> (the steps, the other tables, the languages that cannot say it)
STEPS = {
    "a_division_by_a_number": ([derive(x="balance / 10")], {}, ()),
    "a_division_by_a_column": ([derive(x="loan_id / balance", y="10 / balance")], {}, ()),
    "without_the_first_rows": ([("remove_n_rows", {"n": 2})], {}, ()),
    "without_the_last_rows": ([("remove_n_rows", {"n": 2, "last": True})], {}, ()),
    "without_more_rows_than_there_are": ([("remove_n_rows", {"n": 9})], {}, ()),
    "tables_side_by_side": ([("concat", {"others": ["other"], "how": "horizontal"})], {"other": OTHER}, ()),
    "a_join_with_a_table_of_keys": ([("join", {"other": "other", "on": ["loan_id"], "how": "inner"})],
                                    {"other": KEYS}, ()),
    "what_is_not_in_a_table_of_keys": ([("join", {"other": "other", "on": ["loan_id"], "how": "anti"})],
                                       {"other": KEYS}, ()),
    "a_condition_without_columns": ([where("1 < 2")], {}, ()),
    "a_condition_that_nobody_meets": ([where("1 > 2")], {}, ()),
    "the_order_of_the_texts": ([derive(x="segment > 'B'", y="between(segment, 'B', 'b')")], {}, ()),
    "the_least_and_the_greatest_text": ([KNOWN, derive(x="least(segment, 'a')", y="greatest('Z', segment)")], {}, ()),
    "the_first_and_the_last_text": ([KNOWN, ("aggregate", {"aggs": [
        {"column": "segment", "func": "min", "alias": "first"}, {"column": "segment", "func": "max", "alias": "last"}],
        "group_by": ["ok"]})], {}, ()),
    "the_rows_by_a_text": ([("sort_rows", {"by": ["segment"]})], {}, ()),
    "the_rows_by_a_text_down": ([("sort_rows", {"by": ["segment", "loan_id"], "descending": True})], {}, ()),
    "the_groups_by_a_text": ([("aggregate", {"aggs": [{"column": "balance", "func": "sum", "alias": "total"}],
                                             "group_by": ["segment"], "sort_by": ["segment"]})], {}, ()),
    "the_first_of_each_by_a_text": ([("drop_duplicates", {"subset": ["ok"], "order_by": ["segment"]})], {}, ()),
    "the_last_of_each_by_a_text": ([("drop_duplicates", {"subset": ["ok"], "order_by": ["segment"],
                                                         "keep": "last"})], {}, ()),
    "the_first_of_each_by_a_number": ([("drop_duplicates", {"subset": ["ok"], "order_by": ["balance"]})], {}, ()),
    "the_last_of_each_by_a_number": ([("drop_duplicates", {"subset": ["ok"], "order_by": ["balance"],
                                                           "keep": "last"})], {}, ()),
    "filled_with_the_one_before": ([("handle_missing", {
        "strategy": "ffill", "columns": ["segment"], "order_by": ["balance"]})], {}, ()),
    "filled_with_the_one_after": ([("handle_missing", {
        "strategy": "bfill", "columns": ["segment"], "order_by": ["balance"]})], {}, ()),
    "a_number_filled_with_the_one_before": ([("handle_missing", {
        "strategy": "ffill", "columns": ["balance"], "order_by": ["segment"]})], {}, ()),
    "a_number_filled_with_the_one_after": ([("handle_missing", {
        "strategy": "bfill", "columns": ["balance"], "order_by": ["segment"]})], {}, ()),
    "added_up_in_the_order_of_a_text": ([("cumulative_sum", {
        "column": "loan_id", "order_by": ["segment"], "alias": "total"})], {}, ()),
    "the_groups_by_a_text_down": ([("aggregate", {
        "aggs": [{"column": "loan_id", "func": "sum", "alias": "total"}], "group_by": ["segment"],
        "sort_by": ["segment"], "descending": True})], {}, ()),
    "the_place_of_a_text": ([("window", {"column": "segment", "func": "rank", "alias": "place"})], {}, ()),
    "a_text_and_the_one_before": ([("lag", {"column": "loan_id", "order_by": ["segment"], "alias": "before"})], {}, ()),
    "the_same_text_in_capitals": ([("drop_duplicates", {"subset": ["segment"]}), where("segment in ['b', 'A']"),
                                   derive(x="segment == 'B'")], {}, ()),
    "how_many_of_each_text": ([("value_counts", {"columns": ["segment"]})], {}, ()),
    "a_join_by_a_text": ([("join", {"other": "other", "on": ["segment"], "how": "left"})],
                         {"other": pd.DataFrame({"segment": ["B", "a", "A"], "n": [1, 2, 3]})}, ()),
    "a_text_for_another": ([("replace_values", {"columns": ["segment"], "mapping": {"b": "x", "ä": "y"}})], {}, ()),
    "a_date_and_a_text": ([derive(x="day >= '2024-02-29'", y="day == '2024-02-29'", z="day in ['2024-02-29']",
                                  w="between(day, '2024-02-29', '2024-03-01')")], {}, ("polars",)),
    "the_days_from_one": ([where("day >= '2024-02-29'")], {}, ("polars",)),
    "the_days_until_one": ([where("day <= '2024-02-29'")], {}, ("polars",)),
    "a_date_and_another": ([derive(x="day >= date('2024-02-29')", y="day == date('2024-02-29')"),
                            where("day <= date('2024-02-29')")], {}, ()),
    "the_names_of_the_months": ([derive(x="format_date(day, '%B %d')")], {}, ("tsql",)),
    "a_rule_about_repeated_values": ([("validate", {"checks": [
        {"type": "unique", "columns": ["segment"]}, {"type": "unique", "columns": ["loan_id", "segment"]}],
        "mode": "flag"})], {}, ()),
    "a_rule_about_true_and_false": ([("validate", {"checks": [{"type": "rule", "expr": "ok or balance > 100"}],
                                                   "mode": "flag"})], {}, ()),
    "a_backtick_in_a_text": ([derive(x="concat(segment, ' `a` ')")], {}, ()),
}


def steps_of(name):
    steps, others, cannot = STEPS[name]
    return steps, {alias: table.copy() for alias, table in others.items()}, cannot


@pytest.mark.parametrize("name", [name for name in STEPS if "polars" not in STEPS[name][2]])
def test_both_engines_give_the_same(name):
    steps, others, _ = steps_of(name)
    one, other = (normalize(run_engine(DATA, steps, engine, others).get_df()) for engine in ("pandas", "polars"))
    assert one == other


@pytest.mark.parametrize("name,language", [
    (name, language) for name in STEPS for language in ("pandas", "polars") if language not in STEPS[name][2]])
def test_the_python_script_gives_the_same(name, language):
    steps, others, _ = steps_of(name)
    broom = run_engine(DATA, steps, language, others)
    found, _ = run_python(broom, language, DATA, others)
    assert normalize(found) == normalize(broom.get_df())


@pytest.mark.parametrize("name", [name for name in STEPS if "tsql" not in STEPS[name][2]])
def test_the_sql_script_gives_the_same(name):
    steps, others, _ = steps_of(name)
    connection = mssql_connection()
    try:
        broom = run_engine(DATA, steps, "pandas", others)
        tables, script = run_tsql(connection, broom, DATA, others)
    finally:
        connection.close()
    assert coding._same_tables(broom.get_df(), tables[0]), script


@pytest.fixture(scope="module")
def in_r(tmp_path_factory):
    if not coding.r_has("tidyverse", "readxl", "jsonlite"):
        pytest.skip("Rscript with tidyverse, readxl and jsonlite not available")
    work, folders, wanted = tmp_path_factory.mktemp("scripts"), {}, {}
    text = DATA.assign(day=DATA["day"].dt.strftime("%Y-%m-%d"))
    for name in STEPS:
        steps, others, _ = steps_of(name)
        folder = folders[name] = work / name
        folder.mkdir()
        text.to_csv(folder / "data.csv", index=False)
        broom = Broom(text.copy())
        for alias, table in others.items():
            table.to_csv(folder / f"{alias}.csv", index=False)
            broom.add_dataset(alias, folder / f"{alias}.csv")
        broom.cast_types(types={"day": "datetime"})
        for function, params in steps:
            broom.apply(function, **params)
        generator = CodeGenerator("r")
        generator.load_history(broom.get_history(), datasets=broom.pipeline.datasets.sources())
        (folder / "script.R").write_text(generator.render_script("data.csv"), encoding="utf-8")
        (folder / "wanted.json").write_text(json.dumps(["df"]), encoding="utf-8")
        wanted[name] = {"df": ("table", name, broom.get_df())}
    coding.run_r(list(folders.values()), work)
    return folders, wanted


@pytest.mark.parametrize("name", [name for name in STEPS if "r" not in STEPS[name][2]])
def test_the_r_script_gives_the_same(in_r, name):
    folders, wanted = in_r
    coding.check_r(folders[name], wanted[name])


@pytest.mark.parametrize("language", ["r", "sql"])
@pytest.mark.parametrize("text", ["segment", "day", "if_else(ok, segment, 'x')", "not segment", "ok and segment"])
def test_a_text_or_a_date_is_not_a_condition(language, text):
    """R and SQL Server would give an error, or something else, only when the script is run."""
    broom = Broom(DATA.copy())
    try:
        broom.filter_rows(where=text)
    except Exception:
        broom = Broom(DATA.copy())
        broom.filter_rows(where="ok")
        broom.pipeline.history[-1]["kwargs"]["where"] = text
    generator = CodeGenerator(language)
    generator.load_history(broom.get_history())
    with pytest.raises(UntranslatableStepError):
        generator.render_script("data.csv")


def test_a_backtick_in_a_text_is_not_a_column():
    node = parse_expression("concat(`a b`, ' `c d` ', \"`e`\")")
    assert set(columns_used(node)) == {"a b"}
    assert [item.value for item in node.args[1:]] == [" `c d` ", "`e`"]


def test_the_dates_of_a_parquet_file_are_of_their_day_in_r():
    generator = CodeGenerator("r")
    broom = Broom(DATA.copy())
    broom.filter_rows(where="ok")
    generator.load_history(broom.get_history())
    script = generator.render_script("data.parquet")
    assert "arrow::read_parquet(" in script and 'with_tz(.x, "UTC")' in script
    assert "with_tz" not in generator.render_script("data.csv")


def test_a_date_literal_is_a_date():
    assert parse_expression("date('2024-02-29')").value == datetime.date(2024, 2, 29)
