"""Reading datasets, and the structure, types and profile layers (stage V02), on pandas, polars and across them."""

import datetime as dt
import json
import math
import random
from decimal import Decimal
from fractions import Fraction

import numpy as np
import pandas as pd
import polars as pl
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from databroom import validation as v
from databroom.validation import profiling

PAIRS = [("pandas", "pandas"), ("polars", "polars"), ("pandas", "polars"), ("polars", "pandas")]
ENGINES = ["pandas", "polars"]
UTC = dt.timezone.utc
REFERENCE = {"id": ["A", "B", "C"], "date": [dt.date(2026, 1, 31), dt.date(2026, 2, 28), dt.date(2026, 3, 31)],
             "lgd": [.45, .38, .60]}
WORKING = {"id": ["C", "A", "D"], "date": [dt.date(2026, 3, 31), dt.date(2026, 1, 31), dt.date(2026, 3, 31)],
           "lgd": [.60, .45005, .20]}


def table(data, engine):
    return pl.DataFrame(data, strict=False) if engine == "polars" else pd.DataFrame(data)


def handle(data, engine):
    return v.open_dataset(table(data, engine))


def metrics(layer, column=None):
    return {metric.id: metric.value for metric in layer.metrics if metric.scope.column == column}


def profile_of(values, engine="polars", **options):
    data = values if isinstance(values, (pd.DataFrame, pl.DataFrame)) else table({"x": values}, engine)
    return metrics(v.profile_dataset(v.open_dataset(data), **options), "x")


def diagnostics(layer, code):
    return [item.to_dict()["details"] for item in layer.diagnostics if item.code == code]


def types_of(dataset):
    return {column.id: column.logical_dtype for column in dataset.schema()}


def rules(**fields):
    return v.ValidationProfile("p", global_rule=v.ToleranceOverride(**fields))


STRICT = v.ValidationProfile("strict")


# -- structure ----------------------------------------------------------------

@pytest.mark.parametrize("left, right", PAIRS)
def test_disjoint_schema(left, right):
    reference, working = handle({"a": [1, 2], "date": [3, 4]}, left), handle({"b": [1], "date2": [2]}, right)
    layer = v.compare_structure(reference, working)
    found = metrics(layer)
    assert (found["structure.columns.missing"], found["structure.columns.extra"]) == (2, 2)
    assert [found[f"structure.rows.{name}"] for name in ("reference", "working", "delta")] == [2, 1, -1]
    assert found["structure.columns.common"] == 0 and layer.equivalence == "rejected"
    assert diagnostics(layer, "missing_columns") == [{"columns": ["a", "date"], "count": 2}]
    assert diagnostics(layer, "extra_columns") == [{"columns": ["b", "date2"], "count": 2}]
    types = v.compare_types(reference, working, None, STRICT)
    assert (types.excluded, types.coverage, types.equivalence) == (True, "not_evaluated", "undetermined")
    assert types.diagnostics[0].code == "no_common_columns"
    both = v.compare_profiles(v.profile_dataset(reference), v.profile_dataset(working), v.ColumnMap())
    assert metrics(both, "a")["profile.sum.reference"] == 3 and metrics(both, "b")["profile.sum.extra"] == 1


@pytest.mark.parametrize("left, right", PAIRS)
def test_the_same_structure_is_exact(left, right):
    layer = v.compare_structure(handle(REFERENCE, left), handle(WORKING, right))
    assert (layer.equivalence, layer.coverage, layer.execution) == ("exact", "full", "completed")


def test_the_order_of_the_columns_is_told_apart():
    reference = handle({"a": [1], "b": [1], "c": [1]}, "pandas")
    working = handle({"c": [1], "a": [1], "b": [1]}, "polars")
    layer = v.compare_structure(reference, working)
    assert layer.equivalence == "rejected" and metrics(layer)["structure.columns.order_equal"] is False
    assert v.compare_structure(reference, working, profile=rules(order_required=False)).equivalence == "accepted"
    more = handle({"a": [1], "new": [1], "b": [1], "c": [1]}, "polars")  # an extra column moves nothing
    assert metrics(v.compare_structure(reference, more))["structure.columns.order_equal"] is True


@pytest.mark.parametrize("left, right", PAIRS)
def test_mapping_is_not_rename(left, right):
    reference, working = handle({"LGD": [1.0], "id": [1]}, left), handle({"lgd": [1.0], "id": [1]}, right)
    layer = v.compare_structure(reference, working, v.ColumnMap([("LGD", "lgd"), ("id", "id")]))
    found = metrics(layer)
    assert (found["structure.columns.missing"], found["structure.columns.extra"]) == (0, 0)
    assert found["structure.columns.renamed"] == 1 and layer.equivalence == "rejected"
    assert diagnostics(layer, "renamed_columns") == [{"columns": [["LGD", "lgd"]], "count": 1}]
    assert [column.name for column in working.schema()] == ["lgd", "id"]
    for pair in (("other", "lgd"), ("LGD", "other")):
        with pytest.raises(v.ValidationError) as error:
            v.compare_structure(reference, working, v.ColumnMap([pair]))
        assert error.value.code == "invalid_mapping" and "other" in str(error.value)


def test_columns_with_the_same_name_are_not_guessed():
    repeated = pd.DataFrame([[1, "x", 2, 0]], columns=["a", "b", "a", "a#1"])
    dataset = v.open_dataset(repeated)
    ids = [column.id for column in dataset.schema()]
    assert len(set(ids)) == 4 and ids[1] == "b" and ids[3] == "a#1" and "a" not in ids
    assert next(dataset.iter_batches([ids[2]], 10)).to_pydict() == {ids[2]: [2]}
    layer = v.compare_structure(dataset, handle({"a": [1], "b": ["x"]}, "polars"))
    assert metrics(layer)["structure.columns.duplicated.reference"] == 1
    assert metrics(layer)["structure.columns.common"] == 1 and layer.equivalence == "rejected"
    # even with the same names on both sides, which is which has to be said
    assert v.compare_structure(dataset, v.open_dataset(repeated)).equivalence == "rejected"
    blank = v.open_dataset(pd.DataFrame([[1, 2]], columns=["", 3]))
    assert [column.name for column in blank.schema()] == ["", "3"] and all(c.id.strip() for c in blank.schema())
    assert v.compare_structure(blank, blank).equivalence == "exact"


# -- types --------------------------------------------------------------------

def test_physical_logical():
    reference, working = handle({"n": [1, 2]}, "pandas"), handle({"n": [1, 2]}, "polars")
    assert (reference.schema()[0].physical_dtype, working.schema()[0].physical_dtype) == ("int64", "Int64")
    layer = v.compare_types(reference, working, None, STRICT)
    found = metrics(layer, "n")
    assert layer.equivalence == "exact" and found["types.status"] == "same"
    assert (found["types.physical.reference"], found["types.physical.working"]) == ("int64", "Int64")
    assert found["types.logical.reference"] == found["types.logical.working"] == "integer"


@pytest.mark.parametrize("values, logical", [
    ([1, "a"], "mixed"), (["a", None], "text"), ([True, None], "boolean"), ([1, None], "integer"),
    ([1.5, None], "float"), ([1, 1.5], "mixed"), ([True, 1], "mixed"), ([None, None], "null"),
    ([Decimal("1.10"), None], "decimal"), ([dt.date(2026, 1, 1), None], "date"),
    ([dt.datetime(2026, 1, 1), None], "datetime"),
    ([dt.date(2026, 1, 1), dt.datetime(2026, 1, 1, 5)], "mixed"),  # Arrow would drop the time
    ([dt.datetime(2026, 1, 1, tzinfo=UTC), dt.datetime(2026, 1, 1, tzinfo=dt.timezone(dt.timedelta(hours=2)))],
     "mixed"),
    ([dt.datetime(2026, 1, 1, tzinfo=UTC), dt.datetime(2026, 1, 1)], "mixed"),
    ([dt.time(1), None], "time"), ([dt.timedelta(1), None], "duration"), ([b"a", None], "binary"),
    ([[1], [2]], "nested"), ([{"a": 1}, None], "nested"), ([2 ** 70, 1], "other"), ([object()], "mixed"),
    ([dt.time(1, tzinfo=UTC), dt.time(1)], "mixed"), ([dt.time(1, tzinfo=UTC)], "other"),
    ([[dt.date(2026, 1, 1), dt.datetime(2026, 1, 1, 5)]], "mixed"), ([{"a": 1}, {"a": "x"}], "mixed"),
    ([[1], {"a": 1}], "mixed"), ([[pd.Timestamp(1)]], "other"),
])
def test_what_an_object_column_holds_is_looked_at(values, logical):
    column = v.open_dataset(pd.DataFrame({"x": pd.Series(values, dtype=object)})).schema()[0]
    assert (column.physical_dtype, column.logical_dtype) == ("object", logical)
    assert ("not_evaluable" in column.metadata) == (logical in ("mixed", "other"))


@pytest.mark.parametrize("engine", ENGINES)
def test_mixed_values_are_counted_and_not_converted(engine):
    values = [1, "a", None, 2.5]
    data = pd.DataFrame({"x": pd.Series(values, dtype=object)}) if engine == "pandas" else pl.DataFrame(
        {"x": pl.Series(values, dtype=pl.Object)})
    dataset = v.open_dataset(data)
    assert types_of(dataset) == {"x": "mixed"}
    layer = v.profile_dataset(dataset)
    found = metrics(layer, "x")
    assert (found["profile.count"], found["profile.nulls"], found["profile.distinct"]) == (4, 1, None)
    assert "profile.min" not in found and diagnostics(layer, "not_evaluated")[0]["column"] == "x"
    with pytest.raises(v.ValidationError) as error:
        dataset.iter_batches(["x"], 10)
    assert error.value.code == "unsupported_capability"
    layer = v.compare_types(dataset, dataset, None, rules(allow_compatible_dtype=True))
    assert layer.equivalence == "undetermined" and metrics(layer, "x")["types.status"] == "not_evaluable"
    assert metrics(layer)["types.not_evaluable"] == 1


@pytest.mark.parametrize("engine", ENGINES)
def test_null_timezone_decimal(engine):
    moment = dt.datetime(2026, 1, 1, 12, tzinfo=UTC)
    dataset = handle({"when": [moment, None], "money": [Decimal("1.10"), None],
                      "plain": [moment.replace(tzinfo=None), None]}, engine)
    columns = {column.id: column for column in dataset.schema()}
    assert columns["when"].metadata["timezone"] == "UTC" and columns["plain"].metadata["timezone"] is None
    assert columns["money"].logical_dtype == "decimal" and columns["money"].metadata["scale"] == 2
    found = v.profile_dataset(dataset)
    assert metrics(found, "money")["profile.sum"] == "1.10" and metrics(found, "money")["profile.nulls"] == 1
    assert metrics(found, "when")["profile.min"] == "2026-01-01T12:00:00Z"
    assert metrics(found, "plain")["profile.min"] == "2026-01-01T12:00:00"
    # a time without a zone is not a moment: never compatible with one that has it
    layer = v.compare_types(dataset, dataset, v.ColumnMap([("when", "plain")]), rules(allow_compatible_dtype=True))
    assert layer.equivalence == "rejected" and metrics(layer, "when")["types.status"] == "different"


def typed(dtype, engine="polars"):
    return v.open_dataset(pl.DataFrame({"x": pl.Series([], dtype=dtype)}))


@pytest.mark.parametrize("left, right, status", [
    (pl.Int64, pl.Int32, "compatible"), (pl.Int64, pl.UInt64, "compatible"), (pl.Int64, pl.Float64, "compatible"),
    (pl.Decimal(10, 2), pl.Decimal(12, 4), "compatible"), (pl.Decimal(10, 2), pl.Float64, "compatible"),
    (pl.String, pl.Categorical, "compatible"), (pl.Date, pl.Datetime("us"), "compatible"),
    (pl.Date, pl.Datetime("us", "UTC"), "different"), (pl.Datetime("us"), pl.Datetime("ns"), "compatible"),
    (pl.Datetime("us", "UTC"), pl.Datetime("us", "America/Bogota"), "compatible"), (pl.Null, pl.Int8, "compatible"),
    (pl.String, pl.Int64, "different"), (pl.Boolean, pl.Int8, "different"), (pl.Date, pl.String, "different"),
    (pl.List(pl.Int8), pl.List(pl.Int8), "same"), (pl.List(pl.Int8), pl.List(pl.Int16), "different"),
    (pl.Int128, pl.Int128, "not_evaluable"),
])
def test_compatible_types_are_still_differences(left, right, status):
    layer = v.compare_types(typed(left), typed(right), None, STRICT)
    assert metrics(layer, "x")["types.status"] == status
    strict = {"same": "exact", "not_evaluable": "undetermined"}.get(status, "rejected")
    assert layer.equivalence == strict
    allowed = v.compare_types(typed(left), typed(right), None, rules(allow_compatible_dtype=True)).equivalence
    assert allowed == ("accepted" if status == "compatible" else strict)


def test_the_most_specific_rule_decides_about_a_type():
    reference = v.open_dataset(pl.DataFrame({"a": [1], "b": [1]}))
    working = v.open_dataset(pl.DataFrame({"a": [1.0], "b": [1.0]}))
    allow, refuse = v.ToleranceOverride(allow_compatible_dtype=True), v.ToleranceOverride(allow_compatible_dtype=False)
    for profile, expected in (
            (v.ValidationProfile("p", type_overrides={"integer": allow}), "accepted"),
            (v.ValidationProfile("p", type_overrides={"float": allow}), "rejected"),  # the type of the reference
            (v.ValidationProfile("p", global_rule=allow, type_overrides={"integer": refuse}), "rejected"),
            (v.ValidationProfile("p", type_overrides={"integer": refuse}, column_overrides={"a": allow, "b": allow}),
             "accepted"),
            (v.ValidationProfile("p", column_overrides={"a": allow}), "rejected")):
        assert v.compare_types(reference, working, None, profile).equivalence == expected


# -- profile ------------------------------------------------------------------

@pytest.mark.parametrize("left, right", PAIRS)
def test_date_bounds(left, right):
    both = v.compare_profiles(v.profile_dataset(handle(REFERENCE, left)), v.profile_dataset(handle(WORKING, right)),
                              v.exact_name_mapping(handle(REFERENCE, left), handle(WORKING, right)))
    dates = metrics(both, "date")
    assert (dates["profile.min.reference"], dates["profile.max.reference"]) == ("2026-01-31", "2026-03-31")
    assert (dates["profile.min.working"], dates["profile.max.working"]) == ("2026-01-31", "2026-03-31")
    assert dates["profile.min.equal"] is True and dates["profile.range.reference"] == 59
    assert (dates["profile.distinct.reference"], dates["profile.distinct.working"]) == (3, 2)
    assert dates["profile.distinct.delta"] == -1
    lgd = metrics(both, "lgd")
    assert lgd["profile.max.delta"] == 0 and lgd["profile.min.delta"] == pytest.approx(-.18)
    assert both.equivalence == "undetermined" and both.coverage == "full"


@pytest.mark.parametrize("engine", ENGINES)
def test_profile_metrics(engine):
    layer = v.profile_dataset(handle({"x": [1, 2, 3, None], "t": ["a", "", "ñandú", None],
                                      "b": [True, False, True, None]}, engine))
    found = metrics(layer, "x")
    expected = {"count": 4, "nulls": 1, "sum": 6, "mean": 2, "min": 1, "max": 3, "median": 2, "std": 1, "p25": 1.5,
                "p75": 2.5, "distinct": 3, "duplicates": 0, "uniqueness": 1}
    assert {name: found[f"profile.{name}"] for name in expected} == expected
    by_id = {metric.id: metric for metric in layer.metrics if metric.scope.column == "x"}
    assert (by_id["profile.nulls"].denominator, by_id["profile.mean"].denominator) == (4, 3)
    text = metrics(layer, "t")
    assert (text["profile.length_min"], text["profile.length_max"], text["profile.length_mean"]) == (0, 5, 2)
    assert text["profile.empty"] == 1 and text["profile.distinct"] == 3
    flags = metrics(layer, "b")
    assert (flags["profile.true"], flags["profile.false"], flags["profile.nulls"]) == (2, 1, 1)
    assert metrics(layer) == {"profile.rows": 4, "profile.columns": 3}
    assert all(metric.exactness == "exact" for metric in layer.metrics)
    json.dumps(layer.to_dict(), allow_nan=False)


def test_categories_are_told_with_their_frequency():
    values = pd.Categorical(["x", "y", "y", None], categories=["x", "y", "unused"])
    reference = v.open_dataset(pd.DataFrame({"c": values}))
    working = v.open_dataset(pl.DataFrame({"c": ["y", "z", "y"]}))
    left, right = v.profile_dataset(reference), v.profile_dataset(working)
    assert diagnostics(left, "frequencies") == [
        {"column": "c", "values": [{"value": "y", "count": 2}, {"value": "x", "count": 1}], "distinct": 2,
         "complete": True}]
    both = v.compare_profiles(left, right, v.ColumnMap([("c", "c")]))
    found = metrics(both, "c")
    assert (found["profile.categories.missing"], found["profile.categories.extra"]) == (1, 1)
    assert diagnostics(both, "categories") == [{"column": "c", "missing": ["x"], "extra": ["z"]}]
    many = v.profile_dataset(v.open_dataset(pl.DataFrame({"c": [str(i % 300) for i in range(900)]})))
    detail = diagnostics(many, "frequencies")[0]
    assert (detail["complete"], detail["distinct"], len(detail["values"])) == (False, 300, 10)
    not_known = metrics(v.compare_profiles(left, many, v.ColumnMap([("c", "c")])), "c")
    assert not_known["profile.categories.missing"] is None


def test_nan_infinite_and_empty_are_not_zero():
    found = profile_of([1.0, math.nan, None, math.inf], "polars")
    assert (found["profile.nulls"], found["profile.nan"], found["profile.infinite"]) == (1, 1, 1)
    assert found["profile.sum"] == math.inf and found["profile.max"] == math.inf and math.isnan(found["profile.std"])
    assert found["profile.distinct"] == 2
    for values in ([], [None]):
        found = profile_of(pl.DataFrame({"x": pl.Series(values, dtype=pl.Float64)}))
        assert found["profile.sum"] == 0 and found["profile.distinct"] == 0
        assert all(found[f"profile.{name}"] is None for name in ("min", "max", "mean", "median", "std", "uniqueness"))
    assert profile_of([-0.0, 0.0])["profile.distinct"] == 1
    assert profile_of([5])["profile.std"] is None  # one value has no sample deviation


@pytest.mark.parametrize("values", [
    [0.1] * 10 + [1e16, -1e16, 3.3], [1e308, 1e308, -1e308], [5e-324, 1.0, -1.0],
    [2 ** 62, 2 ** 62, 2 ** 62, -5], [2 ** 53 + 1, 1],
    [Decimal("0.10"), Decimal("99999999999999999999.99"), Decimal("-0.05")],
])
def test_sums_are_exact_and_do_not_depend_on_the_order(values):
    exact = sum(map(Fraction, values))
    shuffled = values[::-1][3:] + values[::-1][:3]
    first, second = profile_of(values), profile_of(shuffled)
    assert first == second
    total = first["profile.sum"]
    assert Fraction(Decimal(total)) == exact if isinstance(total, str) else total == (
        exact if isinstance(values[0], int) else float(exact))
    variance = sum((Fraction(x) - exact / len(values)) ** 2 for x in values) / (len(values) - 1)
    try:
        expected = math.sqrt(variance)
    except OverflowError:
        return
    assert first["profile.std"] == pytest.approx(expected, rel=1e-15)


def test_random_numbers_against_exact_fractions(monkeypatch):
    chance = random.Random(11)
    extremes = {pl.Int64: [-2 ** 63, 2 ** 63 - 1, 0], pl.UInt64: [2 ** 64 - 1, 0], pl.Float32: [1.5, -0.0, 2.0 ** 127],
                pl.Float64: [5e-324, -5e-324, 1.7e308, -1.7e308, 2.2250738585072014e-308]}
    for turn in range(120):
        kind = chance.choice(list(extremes))
        small = [chance.gauss(0, 1) if kind == pl.Float64 else chance.randint(0, 9) for _ in range(4)]
        values = [kind_of(chance.choice(extremes[kind] + small)) for kind_of in
                  [float if kind.is_float() else int] * chance.randint(2, 30)]
        monkeypatch.setattr(profiling, "BATCH_ROWS", chance.choice([1, 3, 1000]))
        found = profile_of(pl.DataFrame({"x": pl.Series(values, dtype=kind)}))
        exact = [Fraction(value) for value in values]
        total, middle = sum(exact), sorted(exact)
        median = (middle[(len(exact) - 1) // 2] + middle[len(exact) // 2]) / 2
        assert found["profile.sum"] == (total if not kind.is_float() else rounded(total)), (turn, values)
        assert found["profile.mean"] == rounded(total / len(exact)) and found["profile.distinct"] == len(set(exact))
        assert found["profile.median"] in (median, rounded(median)), (turn, values)


def rounded(value):
    try:
        return float(value)
    except OverflowError:
        return math.inf if value > 0 else -math.inf


@pytest.mark.parametrize("engine", ENGINES)
def test_it_agrees_with_numpy_whatever_the_size_of_the_batches(engine, monkeypatch):
    values = np.random.default_rng(3).normal(size=5000).round(2)
    results = []
    for rows in (7, 1000, 10 ** 6):
        monkeypatch.setattr(profiling, "BATCH_ROWS", rows)
        results.append(profile_of(list(values), engine))
    assert results[0] == results[1] == results[2]
    found = results[0]
    for name, expected in (("std", values.std(ddof=1)), ("mean", values.mean()), ("median", np.median(values)),
                           ("p25", np.quantile(values, .25)), ("p75", np.quantile(values, .75))):
        assert found[f"profile.{name}"] == pytest.approx(expected, rel=1e-12)
    assert found["profile.distinct"] == len(np.unique(values))


def test_what_does_not_fit_is_not_made_up():
    data = pl.DataFrame({"x": np.random.default_rng(1).random(300_000), "y": [1] * 300_000})
    context = v.ExecutionContext(budget=v.ResourceBudget(memory_bytes=1_000_000))
    layer = v.profile_dataset(v.open_dataset(data), context=context)
    found = {metric.id: metric for metric in layer.metrics if metric.scope.column == "x"}
    for name in ("distinct", "duplicates", "uniqueness", "median", "p25", "p75"):
        assert (found[f"profile.{name}"].value, found[f"profile.{name}"].exactness) == (None, "not_evaluated")
    assert found["profile.mean"].value == pytest.approx(.5, abs=.01) and found["profile.std"].exactness == "exact"
    assert diagnostics(layer, "not_evaluated")[0]["reason"] == "memory"
    assert metrics(layer, "y")["profile.distinct"] == 1  # each column has its own chance
    same = v.compare_profiles(layer, layer, v.ColumnMap([("x", "x")]))
    assert {m.id: m for m in same.metrics}["profile.median.delta"].exactness == "not_evaluated"


def test_a_profile_can_be_cancelled_and_tells_how_it_goes():
    seen, asked = [], []
    data = v.open_dataset(pl.DataFrame({"a": [1], "b": [2]}))
    v.profile_dataset(data, context=v.ExecutionContext(progress=lambda event: seen.append(dict(event))))
    assert [(event["done"], event["total"]) for event in seen] == [(1, 2), (2, 2)] and seen[0]["layer"] == "profile"
    context = v.ExecutionContext(cancel_token=v.CancelToken(lambda: bool(asked)),
                                 progress=lambda event: asked.append(1))
    with pytest.raises(v.ValidationError) as error:
        v.profile_dataset(data, context=context)
    assert error.value.code == "cancelled"


def test_a_sum_out_of_range_is_not_exact():
    layer = v.profile_dataset(v.open_dataset(pl.DataFrame({"x": [-1.7e308, -1.7e308]})))
    found = {metric.id: metric for metric in layer.metrics}
    assert (found["profile.sum"].value, found["profile.sum"].exactness) == (-math.inf, "approximate")
    assert found["profile.mean"].value == -1.7e308 and found["profile.infinite"].value == 0


@pytest.mark.skipif(not hasattr(pa, "decimal64"), reason="this pyarrow has no short decimals")
def test_short_decimals_are_added_right(tmp_path):
    values = [Decimal("1.10"), Decimal("-2.20"), Decimal("5.00")]
    for kind in (pa.decimal32(5, 2), pa.decimal64(12, 2)):
        array = pa.array(values, kind)
        pq.write_table(pa.table({"x": array}), tmp_path / "x.parquet")
        for data in (pd.DataFrame({"x": pd.arrays.ArrowExtensionArray(array)}), tmp_path / "x.parquet"):
            assert metrics(v.profile_dataset(v.open_dataset(data)), "x")["profile.sum"] == "3.90"


def test_nanoseconds_of_python_objects_are_kept():
    left = v.open_dataset(pd.DataFrame({"x": pd.Series([pd.Timedelta(1501), pd.Timedelta(3)], dtype=object)}))
    assert next(left.iter_batches(None, 9)).column(0).cast(pa.int64()).to_pylist() == [1501, 3]
    right = v.open_dataset(pd.DataFrame({"x": pd.Series([pd.Timedelta(1000), pd.Timedelta(3)], dtype=object)}))
    both = v.compare_profiles(v.profile_dataset(left), v.profile_dataset(right))
    assert metrics(both, "x")["profile.max.delta"] == pytest.approx(-501e-9)


def categories(values):
    return v.open_dataset(pd.DataFrame({"c": pd.Categorical(values)}))


def test_the_values_of_a_category_are_looked_at_too():
    for values in ([dt.date(2026, 1, 1), dt.datetime(2026, 1, 1, 5)], [1, "a"]):
        column = v.open_dataset(pd.DataFrame({"c": pd.Categorical.from_codes([0, 1], pd.Index(values, dtype=object))}))
        assert "not_evaluable" in column.schema()[0].metadata
    naive, zoned = categories(pd.to_datetime(["2026-01-01"])), categories(pd.to_datetime(["2026-01-01"], utc=True))
    assert metrics(v.compare_types(naive, zoned, None, STRICT), "c")["types.status"] == "different"
    profile = v.profile_dataset(zoned)
    assert diagnostics(profile, "frequencies")[0]["values"] == [{"value": "2026-01-01T00:00:00Z", "count": 1}]
    seconds = categories(pd.to_datetime(["2026-01-01"]).as_unit("s"))
    both = v.compare_profiles(v.profile_dataset(naive), v.profile_dataset(seconds))
    assert metrics(both, "c")["profile.categories.missing"] == 0
    for left, right in (([1, 0], [True, False]), ([20454], [dt.date(2026, 1, 1)]), ([1, 2], ["1", "2"])):
        both = v.compare_profiles(v.profile_dataset(categories(left)), v.profile_dataset(categories(right)))
        assert "profile.categories.missing" not in metrics(both, "c") and diagnostics(both, "incompatible_types")


@pytest.mark.parametrize("left, right", PAIRS)
def test_a_list_is_the_same_type_in_both_engines(left, right):
    data = {"l": [[1], [2]], "s": [{"a": "x"}, {"a": "y"}]}
    assert v.compare_types(handle(data, left), handle(data, right), None, STRICT).equivalence == "exact"


def test_dates_and_times_are_compared_in_the_same_unit():
    days = [dt.date(2026, 1, 1), dt.date(2026, 1, 3)]
    left = v.profile_dataset(v.open_dataset(pl.DataFrame({"x": days})))
    right = v.profile_dataset(v.open_dataset(pl.DataFrame({"x": pl.Series(days).cast(pl.Datetime("us"))})))
    found = metrics(v.compare_profiles(left, right), "x")
    assert found["profile.min.equal"] is True and found["profile.max.equal"] is True
    assert (found["profile.range.delta"], found["profile.categories.missing"]) == (0, 0)


def test_a_difference_is_rounded_once():
    def delta(left, right, name="max"):
        sides = [v.profile_dataset(v.open_dataset(pl.DataFrame({"x": values}))) for values in (left, right)]
        found = {metric.id: metric for metric in v.compare_profiles(*sides).metrics}[f"profile.{name}.delta"]
        return found.value, found.exactness
    assert delta([2 ** 53 + 1], [float(2 ** 53)]) == (-1, "exact")
    assert delta([Decimal("9007199254740993.00")], [float(2 ** 53)]) == (-1, "exact")
    assert delta([1e308], [-1e308]) == (-math.inf, "approximate")
    assert delta([1], pl.Series([None], dtype=pl.Null), "sum") == (None, "not_evaluated")  # told, not left out


def test_a_profile_that_lost_metrics_is_partial():
    data = v.open_dataset(pl.DataFrame({"x": list(range(1000))}))
    small = v.profile_dataset(data, context=v.ExecutionContext(budget=v.ResourceBudget(memory_bytes=1000)))
    assert (small.coverage, v.profile_dataset(data).coverage) == ("partial", "full")
    assert v.compare_profiles(small, v.profile_dataset(data)).coverage == "partial"
    mixed = v.open_dataset(pd.DataFrame({"x": pd.Series([1, "a"], dtype=object)}))
    assert v.compare_types(mixed, mixed, None, STRICT).coverage == "partial"


def test_the_median_next_to_infinity():
    assert profile_of([-math.inf, 1.0])["profile.median"] == -math.inf
    assert profile_of([1.0, math.inf])["profile.median"] == math.inf
    assert math.isnan(profile_of([-math.inf, math.inf])["profile.median"])


def test_different_types_have_no_difference_between_their_values():
    left = v.profile_dataset(v.open_dataset(pl.DataFrame({"x": [1, 2]})))
    right = v.profile_dataset(v.open_dataset(pl.DataFrame({"x": ["1", "2"]})))
    both = v.compare_profiles(left, right, v.ColumnMap([("x", "x")]))
    found = metrics(both, "x")
    assert found["profile.sum.reference"] == 3
    assert "profile.sum.delta" not in found and "profile.sum.working" not in found
    assert found["profile.nulls.delta"] == 0 and diagnostics(both, "incompatible_types")[0]["column"] == "x"
    decimals = v.profile_dataset(v.open_dataset(pl.DataFrame({"x": [Decimal("1.5"), Decimal("2")]})))
    assert metrics(v.compare_profiles(left, decimals, v.ColumnMap([("x", "x")])), "x")["profile.sum.delta"] == "0.5"
    with pytest.raises(v.ValidationError) as error:
        v.compare_profiles(left, right, v.ColumnMap([("x", "nope")]))
    assert error.value.code == "invalid_mapping"


def test_a_column_without_reference_is_not_mixed_with_the_one_of_its_name():
    left = v.profile_dataset(v.open_dataset(pl.DataFrame({"a": [1]})))
    right = v.profile_dataset(v.open_dataset(pl.DataFrame({"b": [2], "a": [3]})))
    found = metrics(v.compare_profiles(left, right, v.ColumnMap([("a", "b")])), "a")
    assert (found["profile.sum.reference"], found["profile.sum.working"], found["profile.sum.extra"]) == (1, 2, 3)


# -- reading ------------------------------------------------------------------

@pytest.mark.parametrize("engine", ENGINES)
def test_read_only_batches(engine):
    data = table(REFERENCE, engine)
    before = data.copy() if engine == "pandas" else data.clone()
    dataset = v.open_dataset(data)
    assert isinstance(dataset, v.DatasetHandle) and (dataset.engine, dataset.row_count()) == (engine, 3)
    batches = list(dataset.iter_batches(["lgd", "id"], 2))
    assert [batch.num_rows for batch in batches] == [2, 1] and batches[0].schema.names == ["lgd", "id"]
    assert [value for batch in batches for value in batch.column("id").to_pylist()] == ["A", "B", "C"]
    other = v.open_dataset(table(WORKING, engine))
    v.compare_structure(dataset, other)
    v.compare_types(dataset, other, None, STRICT)
    v.compare_profiles(v.profile_dataset(dataset), v.profile_dataset(other), v.exact_name_mapping(dataset, other))
    assert data.equals(before) and list(data.columns) == list(before.columns)
    assert dataset.identity() is None  # nothing tells when a table in memory changes
    for columns, rows in ((["nope"], 1), ([], 1), (None, 0), (["id", "id"], 1), ("id", 1)):
        with pytest.raises(v.ValidationError):  # at once, not when the first batch is read
            dataset.iter_batches(columns, rows)


@pytest.mark.parametrize("engine", ENGINES)
def test_both_engines_give_batches_of_the_same_types(engine):
    data = {"t": ["a"], "n": [1], "f": [1.5], "b": [True], "d": [dt.date(2026, 1, 1)], "m": [Decimal("1.10")]}
    batch = next(handle(data, engine).iter_batches(None, 10))
    assert [str(kind) for kind in batch.schema.types[:5]] == ["large_string", "int64", "double", "bool", "date32[day]"]
    assert batch.to_pydict() == data


def test_what_the_index_of_a_pandas_table_holds_is_data():
    named = pd.DataFrame({"x": [1, 2]}, index=pd.Index(["a", "b"], name="key"))
    assert types_of(v.open_dataset(named)) == {"x": "integer", "key": "text"} and list(named.columns) == ["x"]
    filtered = pd.DataFrame({"x": [1, 2, 3]}).query("x > 1")
    assert types_of(v.open_dataset(filtered)) == {"x": "integer"}


@pytest.fixture
def files(tmp_path):
    data = pl.DataFrame({"id": [1, 2, None], "name": ["a", None, "ñ"], "day": [dt.date(2026, 1, d) for d in (1, 2, 3)]})
    data.write_parquet(tmp_path / "data.parquet", row_group_size=2)
    data.write_csv(tmp_path / "data.csv")
    return tmp_path


def test_a_parquet_file_is_read_where_it_is(files, monkeypatch):
    from databroom.core import file_io
    monkeypatch.setattr(file_io, "read_file", lambda *a, **k: pytest.fail("the file was loaded"))
    dataset = v.open_dataset(files / "data.parquet")
    assert (dataset.engine, dataset.row_count()) == ("polars", 3) and "streaming" in dataset.capabilities
    assert [column.physical_dtype for column in dataset.schema()] == ["Int64", "String", "Date"]
    assert [batch.num_rows for batch in dataset.iter_batches(["name"], 2)] in ([2, 1], [1, 2])
    assert max(batch.num_rows for batch in dataset.iter_batches(None, 1)) == 1
    loaded = v.open_dataset(pl.read_parquet(files / "data.parquet"))
    assert loaded.schema() == dataset.schema() and "streaming" not in loaded.capabilities
    assert v.profile_dataset(loaded) == v.profile_dataset(dataset)


@pytest.mark.parametrize("name", ["data.csv", "data.parquet"])
@pytest.mark.parametrize("engine", ["auto", "pandas", "polars"])
def test_a_file_is_known_by_its_contents(files, name, engine):
    path = files / name
    dataset = v.open_dataset(str(path), engine=engine)
    assert dataset.row_count() == 3 and (engine == "auto" or dataset.engine == engine)
    copy = files / f"other_{name}"
    copy.write_bytes(path.read_bytes())
    assert dataset.identity() == v.open_dataset(copy, engine=engine).identity()
    assert dataset.identity().startswith("sha256:")


def test_the_identity_covers_how_a_file_is_read(files):
    path = files / "data.csv"
    plain = v.open_dataset(path, engine="pandas")
    assert plain.identity() != v.open_dataset(path, engine="pandas", read_options={"sep": ";"}).identity()
    assert v.open_dataset(path, engine="pandas", read_options={"converters": {"name": str}}).identity() is None


@pytest.mark.parametrize("name", ["data.csv", "data.parquet"])
def test_a_file_that_changes_is_not_taken_for_the_one_opened(files, name):
    dataset = v.open_dataset(files / name)
    (files / name).write_bytes((files / name).read_bytes() + b"\n4,x,2026-01-04\n")
    with pytest.raises(v.ValidationError) as error:
        dataset.identity()
    assert error.value.code == "missing_state"
    if name.endswith("parquet"):
        with pytest.raises(v.ValidationError):
            list(dataset.iter_batches(None, 10))


def test_sources_that_cannot_be_opened(files):
    for source, options, code in ((files / "nope.csv", {}, "missing_state"), (42, {}, "invalid_spec"),
                                  (files / "data.csv", {"engine": "spark"}, "invalid_spec"),
                                  *((files / "data.csv", {"read_options": options}, "invalid_spec") for options in (
                                      {"nrows": 1}, {"skipfooter": 1}, {"skiprows": [1]}, {"on_bad_lines": "skip"},
                                      {"chunksize": 1}, {"iterator": True}, {"engine": "python"})),
                                  (files / "data.parquet", {"read_options": {"filters": [("id", ">", 1)]}},
                                   "invalid_spec"),
                                  (pl.DataFrame({"a": [1]}), {"engine": "pandas"}, "invalid_spec"),
                                  (pl.DataFrame({"a": [1]}).lazy(), {}, "invalid_spec"),
                                  (pl.DataFrame({"a": [1]}), {"read_options": {"sep": ","}}, "invalid_spec")):
        with pytest.raises(v.ValidationError) as error:
            v.open_dataset(source, **options)
        assert error.value.code == code
    assert v.open_dataset(files / "data.csv", read_options={"skiprows": 0}).row_count() == 3  # titles over the table
    (files / "broken.parquet").write_bytes(b"PAR1 not really")
    with pytest.raises(v.ValidationError):
        v.open_dataset(files / "broken.parquet")
    pd.DataFrame({"a": [1]}).to_pickle(files / "data.pkl")
    with pytest.raises(ValueError, match="(?i)pickle"):  # it can run code: only when it is trusted
        v.open_dataset(files / "data.pkl")


def test_a_category_can_be_null():
    values = pa.DictionaryArray.from_arrays(pa.array([0, 1, None], pa.int32()), pa.array(["a", None]))
    found = metrics(v.profile_dataset(v.open_dataset(pd.DataFrame({"c": pd.arrays.ArrowExtensionArray(values)}))), "c")
    assert (found["profile.count"], found["profile.nulls"], found["profile.distinct"]) == (3, 2, 1)


def test_a_repeated_name_in_a_parquet_file_hides_no_column(tmp_path):
    path = tmp_path / "twice.parquet"
    pq.write_table(pa.Table.from_arrays([pa.array([1, 3]), pa.array([2, 4])], names=["a", "a"]), path)
    dataset = v.open_dataset(path)
    assert [column.id for column in dataset.schema()] == ["a#1", "a#2"]
    assert next(dataset.iter_batches(["a#2"], 10)).to_pydict() == {"a#2": [2, 4]}
    assert v.compare_structure(dataset, v.open_dataset(pl.DataFrame({"a": [1, 3]}))).equivalence == "rejected"
    with pytest.raises(v.ValidationError) as error:
        v.open_dataset(path, engine="pandas")
    assert error.value.code == "unsupported_capability"


def test_a_parquet_file_has_the_same_types_in_place_and_loaded(tmp_path):
    moment = dt.datetime(2026, 1, 1)
    data = pa.table({
        "time": pa.array([dt.time(1)], pa.time64("us")),
        "offset": pa.array([moment], pa.timestamp("us", "+02:00")), "list": pa.array([[1]]),
        "struct": pa.array([{"a": "x", "b": 1.5}]), "map": pa.array([[("a", 1)]], pa.map_(pa.string(), pa.int64())),
        "number": pa.array([5]).dictionary_encode(), "text": pa.array(["a"]).dictionary_encode()})
    pq.write_table(data, tmp_path / "t.parquet")
    streamed, loaded = v.open_dataset(tmp_path / "t.parquet"), v.open_dataset(pl.read_parquet(tmp_path / "t.parquet"))
    assert v.compare_types(streamed, loaded, None, STRICT).equivalence == "exact"
    assert next(streamed.iter_batches(None, 9)).schema.equals(next(loaded.iter_batches(None, 9)).schema)
    offset = pd.DataFrame({"offset": pd.to_datetime(["2026-01-01T00:00:00+02:00"]).as_unit("us")})
    assert v.compare_types(v.open_dataset(offset), loaded, None, STRICT).equivalence == "exact"


def test_a_text_that_cannot_be_read_does_not_stop_the_profile():
    data = pd.DataFrame({"bad": pd.Series(["\ud800"], dtype="string[python]"), "good": [1]})
    layer = v.profile_dataset(v.open_dataset(data))
    assert metrics(layer, "bad")["profile.distinct"] is None and metrics(layer, "good")["profile.sum"] == 1
    assert metrics(layer, "bad")["profile.count"] == 1 and layer.coverage == "partial"


def test_an_offset_that_polars_does_not_know(tmp_path):
    zone = dt.timezone(dt.timedelta(hours=5, minutes=30))
    moment = pa.array([dt.datetime(2026, 1, 1)], pa.timestamp("us", "+05:30"))
    pq.write_table(pa.table({"x": moment}), tmp_path / "z.parquet")
    table_ = pd.DataFrame({"x": pd.to_datetime(["2026-01-01"], utc=True).tz_convert(zone).as_unit("us")})
    for source in (table_, tmp_path / "z.parquet"):
        dataset = v.open_dataset(source)
        assert dataset.schema()[0].metadata["timezone"] == "+05:30"
        assert metrics(v.profile_dataset(dataset), "x")["profile.min"] == "2026-01-01T00:00:00Z"


def test_seconds_that_do_not_fit_are_not_zero():
    data = pd.DataFrame({"x": np.array([0, 2 ** 61], "timedelta64[s]")})
    layer = v.profile_dataset(v.open_dataset(data))
    assert metrics(layer, "x").get("profile.max") is None and layer.coverage == "partial"


# -- suggestions --------------------------------------------------------------

def test_suggestions_need_to_be_confirmed():
    reference = handle({"ID": [1], "Fecha de corte": [dt.date(2026, 1, 1)], "LGD": [.1], "zzz": ["q"]}, "pandas")
    working = handle({"id": [1], "fecha_corte": [dt.date(2026, 1, 1)], "lgd_final": [.1], "other": [True]}, "polars")
    found = v.suggest_column_maps(reference, working)
    best = {candidate.reference: candidate.working for candidate in reversed(found)}
    assert best == {"ID": "id", "Fecha de corte": "fecha_corte", "LGD": "lgd_final"}
    assert all(0 < candidate.score <= 1 and candidate.reasons for candidate in found)
    assert v.exact_name_mapping(reference, working).pairs == ()  # nothing was mapped by suggesting it
    assert v.suggest_column_maps(reference, working, limit=1)[0].to_dict()["requires_confirmation"] is True
    with pytest.raises(v.ValidationError):
        v.suggest_column_maps(reference, working, limit=0)


def test_a_tie_is_not_decided():
    reference = handle({"amount": [1.0], "same": [1]}, "pandas")
    working = handle({"amount_1": [1.0], "amount_2": [1.0], "same": [1]}, "polars")
    found = v.suggest_column_maps(reference, working)
    assert {candidate.working for candidate in found} == {"amount_1", "amount_2"}
    assert all(candidate.ambiguous for candidate in found)
    assert [candidate.ambiguous for candidate in v.suggest_column_maps(reference, working, limit=1)] == [True]
    one = handle({"amount_1": [1.0]}, "polars")
    assert [candidate.ambiguous for candidate in v.suggest_column_maps(reference, one)] == [False]
    two = handle({"amount_a": [1.0], "amount_b": [1.0]}, "polars")  # one column for two of the reference
    assert all(candidate.ambiguous for candidate in v.suggest_column_maps(two, handle({"amount": [1.0]}, "polars")))


def test_statistics_break_a_tie_when_there_are_some():
    reference = handle({"amount": [1.0, 2.0, 3.0]}, "polars")
    working = handle({"amount_1": [900.0, 800.0, None], "amount_2": [1.0, 2.0, 3.0]}, "polars")
    found = v.suggest_column_maps(reference, working, reference_profile=v.profile_dataset(reference),
                                  working_profile=v.profile_dataset(working))
    assert found[0].working == "amount_2" and not found[0].ambiguous and "statistics" in found[0].reasons
    assert v.suggest_column_maps(reference, handle({"amount_1": ["a"]}, "polars")) == []  # another type
