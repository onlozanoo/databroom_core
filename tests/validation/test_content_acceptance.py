"""Comparing values, the hierarchy of tolerances and the acceptance rules (stage V04)."""

import datetime as dt
import json
import math
import random
from dataclasses import replace
from decimal import Decimal
from fractions import Fraction

import numpy as np
import pandas as pd
import polars as pl
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from databroom import validation as v
from databroom.validation import content, semantics
from databroom.validation import matching as matching_module

PAIRS = [("pandas", "pandas"), ("polars", "polars"), ("pandas", "polars"), ("polars", "pandas")]
NAN, INF = math.nan, math.inf
ID = (("id", "id"),)
KEY = v.MatchingConfig("key", ID)
POSITION = v.MatchingConfig("positional")
STRICT = v.ValidationProfile("strict")
REFERENCE = {"id": ["A", "B", "C"], "lgd": [.45, .38, .60]}
WORKING = {"id": ["C", "A", "D"], "lgd": [.60, .45005, .20]}


def handle(data, engine="polars"):
    if isinstance(data, dict):
        data = pl.DataFrame(data, strict=False) if engine == "polars" else pd.DataFrame(data)
    return v.open_dataset(data)


def rules(*acceptance, types=None, columns=None, **general):
    return v.ValidationProfile("p", global_rule=v.ToleranceOverride(**general), type_overrides=types or {},
                               column_overrides=columns or {}, acceptance_rules=acceptance)


def compare(reference, working, profile=STRICT, config=KEY, engines=("polars", "polars"), mapping=None, matching=None,
            **options):
    left, right = handle(reference, engines[0]), handle(working, engines[1])
    matching = matching or v.match_records(left, right, config, mapping)
    return v.compare_content(left, right, matching, mapping, profile, **options)


def values(layer, column=None):
    return {metric.id[len("content."):]: metric.value for metric in layer.metrics if metric.scope.column == column}


def counts(layer, column=None):
    found = values(layer, column)
    return tuple(found[name] for name in ("compared", "exact", "accepted", "rejected"))


def codes(layer):
    return {item.code: item.to_dict()["details"] for item in layer.diagnostics}


def one(reference, working, logical="float", **rule):
    return v.compare_value(reference, working, v.ToleranceRule(**rule), logical)


# -- values -------------------------------------------------------------------

@pytest.mark.parametrize("engines", PAIRS)
def test_exact_accepted_rejected(engines):
    strict = compare(REFERENCE, WORKING, engines=engines)
    assert (strict.coverage, strict.equivalence) == ("full", "rejected") and counts(strict) == (2, 1, 0, 1)
    tolerant = compare(REFERENCE, WORKING, rules(atol=.0001), engines=engines)
    assert (tolerant.coverage, tolerant.equivalence) == ("full", "accepted") and counts(tolerant) == (2, 1, 1, 0)
    same = compare(REFERENCE, REFERENCE, rules(atol=.0001), engines=engines)
    assert same.equivalence == "exact" and counts(same) == (3, 3, 0, 0)
    assert one(.45, .45005).status == "rejected" and one(.60, .60).status == "exact"
    found = one(.45, .45005, atol=.0001)
    assert found.status == "accepted" and found.delta == pytest.approx(.00005)


def test_relative_zero():
    assert one(0.0, 1e-9, rtol=.5).status == "rejected"
    assert one(0.0, 1e-9, rtol=.5, atol=1e-8).status == "accepted"
    assert one(100.0, 101.0, rtol=.01).status == "accepted"
    assert one(100.0, 99.0, rtol=.01).status == "accepted" and one(100.0, 101.1, rtol=.01).status == "rejected"
    # the reference is the base: 1 % of 101 would be enough
    assert one(100.0, 101.005, rtol=.01).status == "rejected" and one(101.005, 100.0, rtol=.01).status == "accepted"
    assert one(0.0, -0.0).status == "exact"


def test_hierarchy():
    override = v.ToleranceOverride
    profile = rules(atol=.01, types={"float": override(atol=.001, rtol=.5)}, columns={"lgd": override(atol=.0001)})
    rule = v.resolve_tolerance(override(atol=1, case_sensitive=False), profile, "float", "lgd")
    assert (rule.atol, rule.rtol, rule.case_sensitive) == (.0001, .5, False)
    assert v.resolve_tolerance(None, profile, "float", "other").atol == .001
    assert v.resolve_tolerance(None, profile, "integer", "other").atol == .01
    # an override can also take a tolerance away
    assert v.resolve_tolerance(None, rules(atol=.01, columns={"x": override(atol=0)}), "float", "x").atol == 0
    assert v.resolve_tolerance(override(atol=1), STRICT, "float", "lgd") == v.ToleranceRule()
    data, moved = {"id": [1], "a": [1.0], "b": [1.0]}, {"id": [1], "a": [1.005], "b": [1.005]}
    layer = compare(data, moved, rules(atol=.01, columns={"b": override(atol=.001)}))
    assert counts(layer, "a") == (1, 0, 1, 0) and counts(layer, "b") == (1, 0, 0, 1)


def test_the_effective_profile_gives_the_same_rules():
    project = v.ToleranceOverride(atol=.5, rtol=.1, extra={"new": 1})
    profile = rules(rtol=.2, types={"float": v.ToleranceOverride(atol=.25)})
    resolved = v.effective_profile(project, profile)
    for logical in ("float", "integer"):
        assert v.resolve_tolerance(None, resolved, logical, "x") == v.resolve_tolerance(project, profile, logical, "x")
    assert v.effective_profile(project, STRICT) is STRICT and v.effective_profile(None, profile) is profile
    v.ValidationSpec(v.ValidationBinding("b", v.StateRef("w"), v.StateRef("r"), "p"), resolved)


def test_nonfinite_nulls():
    assert one(None, None).status == "exact" and one(NAN, NAN) == v.ValueComparison("exact")
    for left, right in [(None, NAN), (NAN, None)]:
        assert one(left, right, atol=1e300).status == "rejected"
        assert one(left, right, null_equivalence=True).status == "accepted"
    for left, right in [(None, 0.0), (0.0, None), (NAN, 0.0), (0.0, NAN), (INF, NAN), (INF, -INF), (INF, 1.0),
                        (1.0, INF), (None, INF)]:
        found = one(left, right, atol=1e300, rtol=1.0, null_equivalence=True)
        assert (found.status, found.delta) == ("rejected", None), (left, right)
    assert one(INF, INF) == v.ValueComparison("exact") and one(-INF, -INF).status == "exact"
    assert one(None, "", "text", null_equivalence=True).status == "rejected"


def test_differences_that_no_float_can_hold():
    assert one(1.7e308, -1.7e308, atol=1.7e308).status == "rejected"
    found = one(1.7e308, -1.7e308, rtol=2.0)
    assert (found.status, found.delta) == ("accepted", -INF)
    layer = compare({"id": [1, 2], "x": [1.7e308, 1.0]}, {"id": [1, 2], "x": [-1.7e308, 1.0]})
    exactness = {metric.id: metric.exactness for metric in layer.metrics if metric.scope.column == "x"}
    assert exactness["content.error.max_abs"] == "approximate" and exactness["content.error.rmse"] == "not_evaluated"
    json.dumps(layer.to_dict(), allow_nan=False)  # it can be written


def test_whole_numbers_do_not_go_through_a_float():
    big = 2 ** 53
    assert one(big, big + 1, "integer").status == "rejected" and one(big, big + 1, "integer").delta == 1
    assert one(big, big + 1, "integer", atol=.5).status == "rejected"
    assert one(big + 1, float(big), "integer", atol=.5, allow_compatible_dtype=True).status == "rejected"
    assert one(big + 1, float(big), "integer") == v.ValueComparison("rejected", -1.0)
    assert one(float(big), big + 1) == v.ValueComparison("rejected", 1.0)
    assert one(3, 3.0, "integer").status == "exact" and one(3, 3.5, "integer", atol=.5).status == "accepted"
    left = pl.DataFrame({"x": pl.Series([2 ** 64 - 1, 0], dtype=pl.UInt64)})
    right = pl.DataFrame({"x": pl.Series([-1, 0], dtype=pl.Int64)})
    assert counts(compare(left, right, config=POSITION)) == (2, 1, 0, 1)


def test_decimals():
    assert one(Decimal("0.45"), Decimal("0.450"), "decimal").status == "exact"
    assert one(Decimal("0.1"), Decimal("0.4"), "decimal", atol=.3).status == "accepted"
    long = Decimal("12345678901234567890.12"), Decimal("12345678901234567890.13")
    assert one(*long, "decimal").status == "rejected" and one(*long, "decimal").delta == .01
    # half is the same number in both types, and 0.45 is not
    assert one(Decimal("0.5"), .5, "decimal").status == "exact" and one(2.5, Decimal("2.50")).status == "exact"
    assert one(Decimal("0.45"), .45, "decimal").status == "rejected"
    assert one(Decimal("0.45"), .45, "decimal", atol=1e-12).status == "accepted"
    assert one(Decimal("0.45"), .45, "decimal", allow_compatible_dtype=True).status == "accepted"
    assert one(Decimal("0.45"), .46, "decimal", allow_compatible_dtype=True).status == "rejected"
    assert one(Decimal("0.1234567890123456789"), float("0.1234567890123456789"), "decimal",
               allow_compatible_dtype=True).status == "accepted"
    assert one(3, Decimal("3.00"), "integer").status == "exact"


def test_decimal_overflow():
    huge, small = Decimal(10 ** 37), Decimal("0.0000000001")
    found = one(huge, small, "decimal")
    assert (found.status, found.delta) == ("rejected", -1e37)
    left = pl.DataFrame({"x": pl.Series([10 ** 37, 5, None], dtype=pl.Decimal(38, 0))})
    right = pl.DataFrame({"x": pl.Series([Decimal(1), Decimal(5), None], dtype=pl.Decimal(38, 10))})
    layer = compare(left, right, config=POSITION)
    assert counts(layer) == (3, 2, 0, 1) and layer.coverage == "full"
    top = Decimal("9" * 38), Decimal("-" + "9" * 38)
    assert one(*top, "decimal", rtol=1.9).status == "rejected"
    assert one(*top, "decimal", rtol=2.1).status == "accepted"
    beyond = one(Decimal("1" * 39), Decimal(1), "decimal")
    assert beyond.status == "not_comparable" and "cannot be read" in beyond.reason


def decimals(*values, scale):
    return pl.DataFrame({"x": pl.Series([Decimal(value) for value in values], dtype=pl.Decimal(38, scale))})


@pytest.mark.parametrize("left, right, scale, real, small", [
    ("950000000000000000000000000000000000.00", "950000000000000000000000000000000000.01", 2, .01, .001),
    ("-950000000000000000000000000000000000.00", "-950000000000000000000000000000000000.01", 2, .01, .001),
    ("0.95", "0.9500000000000000001", 38, 1e-19, 1e-25), ("9.1", "9.1000000000000000001", 37, 1e-19, 1e-25),
    ("0.9", "-0.9", 38, 1.8, 1.7)])
def test_decimals_of_38_digits(left, right, scale, real, small):
    sides = decimals(left, scale=scale), decimals(right, scale=scale)
    strict = compare(*sides, rules(atol=small), config=POSITION)
    assert strict.equivalence == "rejected" and values(strict, "x")["error.max_abs"] == pytest.approx(real, rel=1e-12)
    assert compare(*sides, rules(atol=real * 1.001), config=POSITION).equivalence == "accepted"
    assert compare(sides[0], sides[0], config=POSITION).equivalence == "exact"


@pytest.mark.parametrize("value", [9e37, -9e37, 2. ** 126, 1.5 * 2. ** 125])
def test_the_largest_whole_numbers(value):
    for sides in ((Decimal(int(value)), value), (value, Decimal(int(value)))):
        assert (one(*sides).status, one(*sides).delta) == ("exact", 0)
    near = one(Decimal(int(value) + 1), value)
    assert near.status == "rejected" and near.delta == -1


def test_opposite_numbers_of_38_digits():
    far = one(Decimal(int(9e37)), -9e37)
    assert (far.status, far.delta) == ("rejected", -1.8e38) and one(-9e37, Decimal(int(9e37))).delta == 1.8e38


def test_the_nearest_float_of_a_long_decimal():
    chance = random.Random(4)
    texts = ["0." + "".join(chance.choice("0123456789") for _ in range(30)) for _ in range(3000)]
    layer = compare(decimals(*texts, scale=30), {"x": [float(text) for text in texts]},
                    rules(allow_compatible_dtype=True), config=POSITION)
    assert counts(layer) == (3000, 0, 3000, 0)


def test_a_difference_is_never_told_as_none():
    # 0.45 is not a float, and the nearest one is told as the same number when it is rounded
    layer = compare(decimals("0.45", "0.5", scale=2), {"x": [.45, .5]}, config=POSITION)
    found = values(layer, "x")
    assert counts(layer) == (2, 1, 0, 1) and 0 < found["error.max_abs"] < 1e-15
    assert accept([layer], rule("content.error.max_abs", "<=", 0, column="x")).status == "rejected"
    assert accept([layer], rule("content.error.max_abs", "<=", 1e-9, column="x")).status == "passed"
    assert 0 < one(Decimal("0.45"), .45).delta < 1e-15 and one(.5, Decimal("0.5")).delta == 0
    # neither has a common scale of 38 digits
    whole = compare({"x": [1]}, decimals("0." + "9" * 38, scale=38), config=POSITION)
    assert whole.equivalence == "rejected" and 0 < values(whole, "x")["error.max_abs"] < 1e-15


def test_a_relative_error_over_zero_is_infinite():
    layer = compare({"x": [0., 1., 0.]}, {"x": [1000., 1., 0.]}, config=POSITION)
    metric = next(item for item in layer.metrics if item.id == "content.error.max_relative")
    assert (metric.value, metric.denominator, metric.exactness) == (INF, 3, "exact")
    assert accept([layer], rule("content.error.max_relative", "<=", .01, column="x")).status == "rejected"
    same = compare({"x": [0., 2.]}, {"x": [0., 3.]}, config=POSITION)
    assert values(same, "x")["error.max_relative"] == .5
    # it is not infinite: no float can hold it
    beyond = compare({"x": [5e-324]}, {"x": [1.]}, config=POSITION)
    assert next(item.exactness for item in beyond.metrics if item.id == "content.error.max_relative") == "approximate"


def test_signaling_nan():
    assert one(Decimal("sNaN"), Decimal(1), "decimal").status == "rejected"
    assert one(Decimal("sNaN"), NAN).status == "exact"


NESTED = {
    "text": (pl.List(pl.String), [None, [], [None], [""], ["a"], ["a", ""], ["", "a"], ["A"]]),
    "numbers": (pl.List(pl.Float64), [None, [], [None], [0.], [NAN], [NAN, None], [1.]]),
    "decimals": (pl.List(pl.Decimal(10, 2)), [None, [], [None], [Decimal("1.1")], [Decimal(0)]]),
    "categories": (pl.List(pl.Categorical), [None, [], [None], ["a"], ["b"], ["a", None]]),
    "objects": (pl.List(pl.Struct({"a": pl.Int64})),
                [None, [], [None], [{"a": None}], [{"a": 0}], [{"a": 1}], [{"a": 1}, None]]),
    "lists": (pl.List(pl.List(pl.Int64)), [None, [], [None], [[]], [[None]], [[1]], [[1], []], [[], [1]]]),
    "array": (pl.Array(pl.Int64, 2), [None, [None, None], [0, None], [None, 0], [0, 0], [1, 0]]),
    "object": (pl.Struct({"a": pl.Int64, "b": pl.List(pl.String)}),
               [None, {"a": None, "b": None}, {"a": 0, "b": None}, {"a": 0, "b": []}, {"a": 0, "b": ["x"]}]),
}


def nested(kind, *items):
    return pl.DataFrame({"x": pl.Series(items, dtype=kind)})


@pytest.mark.parametrize("name", NESTED)
def test_lists_and_objects(name):
    kind, items = NESTED[name]
    places = [(at, to) for at in range(len(items)) for to in range(len(items))]
    left, right = (nested(kind, *(items[pair[side]] for pair in places)) for side in (0, 1))
    layer = compare(left, right, config=POSITION)
    assert counts(layer) == (len(places), len(items), 0, len(places) - len(items))
    for at, to in places:  # and one by one, as a table can hide a mistake
        row = compare(nested(kind, items[at]), nested(kind, items[to]), config=POSITION)
        assert row.equivalence == ("exact" if at == to else "rejected"), (items[at], items[to])
    # against nothing but missing values
    empty = pl.DataFrame({"x": pl.Series([None] * len(places), dtype=pl.Null)})
    for sides in ((left, empty), (empty, left)):
        layer = compare(*sides, config=POSITION)
        assert counts(layer) == (len(places), len(items), 0, len(places) - len(items))
        assert values(layer, "x")["missing_in_one"] == len(places) - len(items)


def test_lists_of_a_file(tmp_path):
    items = [{"l": ["a", None], "m": {"k": 1}}, {"l": [], "m": {}}, {"l": None, "m": None}, {"l": ["b"], "m": {"k": 2}}]
    kinds = pa.schema([("l", pa.list_(pa.string())), ("m", pa.map_(pa.string(), pa.int64()))])
    table = pa.Table.from_pylist([{**item, "m": None if item["m"] is None else list(item["m"].items())}
                                  for item in items], kinds)
    other = table.take([3, 1, 2, 3])
    paths = [tmp_path / "a.parquet", tmp_path / "b.parquet"]
    for path, held in zip(paths, (table, other)):
        pq.write_table(held, path, row_group_size=2)
    sides = [v.open_dataset(path) for path in paths]
    layer = v.compare_content(sides[0], sides[1], v.match_records(*sides, POSITION, None), None, STRICT)
    assert counts(layer, "l") == counts(layer, "m") == (4, 3, 0, 1)
    assert v.compare_content(sides[0], sides[0], v.match_records(sides[0], sides[0], POSITION, None), None,
                             STRICT).equivalence == "exact"


@pytest.mark.parametrize("name", NESTED)
def test_lists_and_objects_by_blocks(name, monkeypatch):
    monkeypatch.setattr(matching_module, "BATCH_ROWS", 3)
    kind, items = NESTED[name]
    table = nested(kind, *(items[1:] * 3), None, *items[::-1], None)
    shifted = nested(kind, *(items[1:] * 3), None, *items[::-1], items[-1])
    for left, right in ((table, shifted), (table.tail(9), shifted.tail(9)), (table.slice(2, 8), table.slice(2, 8))):
        differs = 0 if left.equals(right) or len(left) == 8 else 1
        layer = compare(left, right, config=POSITION)
        assert counts(layer) == (len(left), len(left) - differs, 0, differs), codes(layer)


def test_categories_inside_lists_in_several_groups(tmp_path):
    path = tmp_path / "groups.parquet"
    kind = pa.list_(pa.dictionary(pa.int32(), pa.string()))
    table = pa.table({"id": range(10), "x": pa.array([["a", "b"], None, [], ["b"], [None]] * 2, kind)})
    pq.write_table(table, path, row_group_size=3)
    side = v.open_dataset(path)
    layer = v.compare_content(side, side, v.match_records(side, side, KEY, None), None, STRICT)
    assert layer.equivalence == "exact" and counts(layer, "x") == (10, 10, 0, 0)


def test_lists_of_nothing_in_a_file(tmp_path):
    path = tmp_path / "nulls.parquet"
    pq.write_table(pa.table({"x": pa.array([[None, None], [], None], pa.large_list(pa.null()))}), path)
    side = v.open_dataset(path)
    layer = v.compare_content(side, side, v.match_records(side, side, POSITION, None), None, STRICT)
    assert layer.equivalence == "exact"


@pytest.mark.parametrize("failure", [pa.ArrowInvalid, pa.ArrowNotImplementedError, pl.exceptions.PanicException])
def test_a_column_that_a_file_does_not_give(tmp_path, monkeypatch, failure):
    path = tmp_path / "x.parquet"
    pl.DataFrame({"id": [1, 2], "a": [[1], [2]], "b": [1, 2]}).write_parquet(path)
    side = v.open_dataset(path)
    matching = v.match_records(side, side, KEY, None)
    read = semantics.as_polars

    def fail(array):
        if pa.types.is_nested(array.type):
            raise failure("no")
        return read(array)
    monkeypatch.setattr(semantics, "as_polars", fail)
    layer = v.compare_content(side, side, matching, None, STRICT)
    assert (layer.coverage, layer.equivalence) == ("partial", "undetermined")
    assert counts(layer, "b") == (2, 2, 0, 0) and codes(layer)["not_comparable"]["column"] == "a"


def test_a_map_that_was_cut():
    table = pa.array([[("a", 1)], None, [], [("b", 2), ("c", None)], None], pa.map_(pa.string(), pa.int64()))
    for start in range(5):
        assert semantics.entries(table[start:]).to_pylist() == [
            None if item is None else [{"key": key, "value": value} for key, value in item]
            for item in table[start:].to_pylist()]


def test_a_mean_is_never_told_as_none():
    layer = compare({"x": [0.] * 3}, {"x": [0., 0., -5e-324]}, config=POSITION)
    found = values(layer, "x")
    assert found["error.mean_abs"] == 5e-324 and found["error.bias"] == -5e-324 and found["error.rmse"] > 0
    assert accept([layer], rule("content.error.mean_abs", "<=", 0, column="x")).status == "rejected"
    balanced = compare({"x": [1., 1.]}, {"x": [0., 2.]}, config=POSITION)
    assert values(balanced, "x")["error.bias"] == 0


def test_a_failure_of_the_engine_is_not_a_result(monkeypatch):
    def fail(*_):
        raise pl.exceptions.PanicException("not implemented")
    monkeypatch.setattr(content, "_align", fail)
    layer = compare({"x": ["a"]}, {"x": ["a"]}, config=POSITION)
    assert (layer.coverage, layer.equivalence) == ("partial", "undetermined")
    assert "not implemented" in codes(layer)["not_comparable"]["reason"]


def test_floats_of_32_bits():
    single = np.float32(.45)
    assert one(single, .45).status == "rejected"
    assert one(single, .45, allow_compatible_dtype=True).status == "accepted"
    assert one(np.float32(INF), 1e300, allow_compatible_dtype=True).status == "rejected"
    assert one(np.float32(.5), .5).status == "exact"


@pytest.mark.parametrize("left, right, logical", [("1", 1, "text"), (True, 1, "boolean"), (b"a", "a", "binary"),
                                                  (dt.date(2026, 1, 1), "2026-01-01", "date"),
                                                  (dt.datetime(2026, 1, 1), pd.Timestamp("2026-01-01", tz="UTC"),
                                                   "datetime"), (1, 1, "mixed")])
def test_incompatible_types(left, right, logical):
    found = one(left, right, logical, atol=10, allow_compatible_dtype=True)
    assert found.status == "not_comparable" and found.reason


def test_text_dates_and_the_rest():
    assert one("Ana", "ANA", "text").status == "rejected"
    assert one("Ana", "ANA", "text", case_sensitive=False).status == "accepted"
    assert one("Ana", "Ana", "text", case_sensitive=False).status == "exact"
    assert one("Ana", "Ana ", "text", case_sensitive=False).status == "rejected"
    assert one(None, "ANA", "text", case_sensitive=False).status == "rejected"
    day = dt.date(2026, 1, 31)
    assert one(day, dt.datetime(2026, 1, 31), "date").status == "exact"
    assert one(day, dt.datetime(2026, 1, 31, 1), "date", atol=1e9).status == "rejected"  # it is for numbers
    utc = dt.datetime(2026, 1, 1, 12, tzinfo=dt.timezone.utc)
    assert one(utc, utc.astimezone(dt.timezone(dt.timedelta(hours=2))), "datetime").status == "exact"
    assert one(True, True, "boolean").status == "exact" and one(True, None, "boolean").status == "rejected"
    assert one([1, None], [1, None], "nested").status == "exact" and one([1], [2], "nested").status == "rejected"
    assert one({"a": [NAN]}, {"a": [NAN]}, "nested").status == "exact"
    with pytest.raises(v.ValidationError):
        one(1, 1, "number")


def nearest(value):
    try:
        return float(value)
    except OverflowError:
        return INF if value > 0 else -INF


def judge(left, right, rule):
    """The rules written again, with fractions, value by value."""
    missing = [side is None for side in (left, right)]
    nan = [isinstance(side, float) and math.isnan(side) for side in (left, right)]
    if all(missing) or all(nan):
        return "exact"
    if any(missing) or any(nan):
        return "accepted" if rule.null_equivalence and all(a or b for a, b in zip(missing, nan)) else "rejected"
    if any(isinstance(side, float) and math.isinf(side) for side in (left, right)):
        return "exact" if left == right else "rejected"
    one_, other = Fraction(left), Fraction(right)
    if one_ == other:
        return "exact"
    if rule.atol or rule.rtol:
        size, limit = abs(other - one_), Fraction(rule.atol) + Fraction(rule.rtol) * abs(one_)
        if abs(size - limit) < max(size, limit) / 10 ** 13:
            return None  # right at the limit: the rounding decides
        if size <= limit:
            return "accepted"
    kinds = {type(side) for side in (left, right)}
    if rule.allow_compatible_dtype and kinds == {float, Decimal} and nearest(one_) == nearest(other):
        return "accepted"
    return "rejected"


KINDS = {
    "int": (pl.Int64, [0, 1, -1, 2 ** 53, 2 ** 53 + 1, 2 ** 63 - 1, -2 ** 63, 100]),
    "uint": (pl.UInt64, [0, 1, 2 ** 53 + 1, 2 ** 63, 2 ** 64 - 1, 100]),
    "small": (pl.Int8, [0, 1, -1, 100, -128]),
    "float": (pl.Float64, [0.0, -0.0, 1.0, -1.0, .1, .5, .45, 2.0 ** 53, 2.0 ** 63, 2.0 ** 64, 1e300, -1e300, 5e-324,
                           NAN, INF, -INF, 100.0, 100.5]),
    "decimal": (pl.Decimal(20, 2), [Decimal(text) for text in ("0", "1", "-1", "0.10", "0.50", "0.45", "100.00",
                                                               "9007199254740993.00", "999999999999999999.99")]),
    "long": (pl.Decimal(38, 25), [Decimal(text) for text in ("0", "1", "0.1", "0.5", "0.45", "100", "-9999999999999",
                                                             "0.1000000000000000055511151")]),
    "wide": (pl.Decimal(38, 0), [Decimal(value) for value in (0, 1, 100, 2 ** 64, 10 ** 38 - 1, 1 - 10 ** 38)]),
}


@pytest.mark.parametrize("left", KINDS)
@pytest.mark.parametrize("right", KINDS)
def test_numbers_against_fractions(left, right):
    chance = random.Random(f"{left}{right}")
    cells = [(a, b) for a in [*KINDS[left][1], None] for b in [*KINDS[right][1], None]]
    data = [pl.DataFrame({"x": pl.Series([cell[at] for cell in cells], dtype=KINDS[name][0])})
            for at, name in enumerate((left, right))]
    sides = [semantic.to_series(0) for semantic in data]
    for _ in range(12):
        rule = v.ToleranceRule(atol=chance.choice([0, 0, .05, 1, 1e18]), rtol=chance.choice([0, 0, .001, 2.5]),
                               allow_compatible_dtype=chance.random() < .5, null_equivalence=chance.random() < .5)
        status, _ = content._compare(*sides, rule)
        for cell, got in zip(cells, status):
            expected = judge(*cell, rule)
            assert expected in (None, content.COMPARISON[got]), (cell, rule, content.COMPARISON[got])


# -- columns ------------------------------------------------------------------

@pytest.mark.parametrize("engines", PAIRS)
def test_counts_denominators(engines):
    left, right = handle(REFERENCE, engines[0]), handle(WORKING, engines[1])
    matching = v.match_records(left, right, KEY, None)
    layer = v.compare_content(left, right, matching, None, rules(atol=.0001))
    metrics = {metric.id: metric for metric in layer.metrics if metric.scope.column is None}
    assert [(metrics[f"content.{name}"].value, metrics[f"content.{name}"].denominator)
            for name in ("exact", "accepted", "rejected")] == [(1, 2), (1, 2), (0, 2)]
    assert [metrics[f"content.rows.{name}"].value for name in ("compared", "exact", "accepted", "rejected")] == \
        [2, 1, 1, 0]
    assert (matching.missing, matching.extra) == (1, 1)  # told there, and not here
    assert v.matching_layer(matching).equivalence == "rejected"
    column = values(layer, "lgd")
    assert column["error.max_abs"] == pytest.approx(.00005) and column["error.bias"] == pytest.approx(.000025)
    assert column["error.rmse"] == pytest.approx(math.sqrt(.00005 ** 2 / 2)) and column["status"] == "accepted"
    assert column["error.max_relative"] == pytest.approx(.00005 / .45)
    assert "id" not in {metric.scope.column for metric in layer.metrics} and codes(layer)["key_columns"]["count"] == 1


def test_rows_and_columns():
    left = {"id": [1, 2, 3, 4], "x": [1.0, 2.0, 3.0, None], "t": ["a", "b", "c", "d"]}
    right = {"id": [4, 3, 2, 1], "x": [None, 3.5, 2.0, 1.0], "t": ["d", "C", "B", "a"]}
    layer = compare(left, right, rules(atol=.5, columns={"t": v.ToleranceOverride(case_sensitive=False)}))
    found = values(layer)
    assert counts(layer) == (8, 5, 3, 0) and found["rows.exact"] == 2 and found["rows.accepted"] == 2
    strict = compare(left, right)
    assert codes(strict)["rejected_values"]["columns"] == ["x", "t"] and values(strict)["rows.rejected"] == 2
    assert values(strict, "x")["missing_in_one"] == 0
    gone = compare(left, {**right, "x": [None, 3.5, None, 1.0]}, rules(atol=.5))
    assert values(gone, "x")["missing_in_one"] == 1 and counts(gone, "x") == (4, 2, 1, 1)


def test_the_order_of_the_rows_changes_nothing():
    chance = random.Random(3)
    rows = [(at, chance.gauss(0, 1e6), chance.gauss(0, 1e6)) for at in range(500)]
    results = []
    for _ in range(3):
        chance.shuffle(rows)
        other = rows[:]
        chance.shuffle(other)
        layer = compare({"id": [row[0] for row in rows], "x": [row[1] for row in rows]},
                        {"id": [row[0] for row in other], "x": [row[2] for row in other]})
        results.append(layer.metrics)
    assert results[0] == results[1] == results[2]


def test_columns_that_cannot_be_compared():
    left = {"id": [1, 2], "x": [1, 2], "y": [1.0, 2.0]}
    layer = compare(left, {"id": [1, 2], "x": ["1", "2"], "y": [1.0, 2.0]})
    assert (layer.coverage, layer.equivalence) == ("partial", "undetermined") and counts(layer) == (2, 2, 0, 0)
    found = values(layer)
    assert (found["not_comparable"], found["columns.not_comparable"], found["columns.compared"]) == (2, 1, 1)
    assert found["rows.exact"] is None and found["rows.rejected"] == 0  # nobody knows whether a row is the same
    assert values(layer, "x") == {"status": "not_comparable", "not_comparable": 2}
    assert codes(layer)["not_comparable"] == {"column": "x", "reason": "one is integer and the other text"}
    worse = compare(left, {"id": [1, 2], "x": ["1", "2"], "y": [1.0, 3.0]})
    assert (worse.coverage, worse.equivalence) == ("partial", "rejected")
    mixed = pd.DataFrame({"id": [1, 2], "x": [1, "a"]})
    assert compare(mixed, mixed).equivalence == "undetermined"


def test_other_names_and_keys():
    mapping = v.ColumnMap([("id", "code"), ("lgd", "loss")])
    right = {"code": WORKING["id"], "loss": WORKING["lgd"], "lgd": [9.0, 9.0, 9.0]}
    layer = compare(REFERENCE, right, config=v.MatchingConfig("key", [("id", "code")]), mapping=mapping)
    assert counts(layer, "lgd") == (2, 1, 0, 1)


@pytest.mark.parametrize("engines", PAIRS)
def test_columns_that_the_key_takes_from_their_names_are_not_certified(engines):
    # 'id' goes with 'code' as the key says: what 'id' and 'code' hold on the other side is not compared by anybody
    left, right = {"id": [1, 2], "code": [7, 8], "x": [1., 2.]}, {"id": [5, 6], "code": [1, 2], "x": [1., 2.]}
    layer = compare(left, right, config=v.MatchingConfig("key", [("id", "code")]), engines=engines)
    assert counts(layer) == (2, 2, 0, 0)
    assert (layer.coverage, layer.equivalence) == ("partial", "undetermined")
    assert codes(layer)["columns_not_compared"] == {"columns": ["id", "code"], "count": 2}
    right["x"] = [1., 3.]
    assert compare(left, right, config=v.MatchingConfig("key", [("id", "code")])).equivalence == "rejected"
    assert "columns_not_compared" not in codes(compare(left, left))


def test_ambiguous_rows_are_not_certified():
    data = {"id": ["A", "A", "B"], "x": [1, 2, 3]}
    layer = compare(data, data)
    assert (layer.coverage, layer.equivalence) == ("partial", "undetermined") and counts(layer) == (1, 1, 0, 0)


@pytest.mark.parametrize("strategy, keys", [("positional", ()), ("occurrence", ID)])
def test_pairs_by_order(strategy, keys):
    config = v.MatchingConfig(strategy, keys)
    data = {"id": ["A", "A", "B"], "x": [1, 2, 3]}
    assert compare(data, data, config=config).equivalence == "exact"
    assert counts(compare(data, {"id": ["A", "A", "B"], "x": [2, 1, 3]}, config=config), "x") == (3, 1, 0, 2)


@pytest.mark.parametrize("config", [v.MatchingConfig("multiset"), v.MatchingConfig("group", (("g", "g"),))])
def test_rows_put_together_by_what_they_hold(config):
    left, right = {"g": ["A"] * 4, "x": [100, 200, 300, 300]}, {"g": ["A"] * 4, "x": [300, 100, 210, 300]}
    layer = compare(left, right, rules(atol=50), config=config)
    assert counts(layer, "x") == (3, 3, 0, 0) and layer.equivalence == "exact"  # what is missing is in the matching
    assert "x" in codes(layer)["tolerances_not_used"]["columns"]
    assert compare(left, left, config=config).equivalence == "exact"
    assert "tolerances_not_used" not in codes(compare(left, left, config=config))


def test_nothing_to_compare():
    none = compare(REFERENCE, WORKING, config=v.MatchingConfig("none"))
    apart = compare({"id": [1], "x": [1]}, {"id": [2], "x": [1]})
    assert all(layer.excluded and layer.coverage == "not_evaluated" for layer in (none, apart))
    assert "no_matching" in codes(none) and "no_common_rows" in codes(apart)
    empty = {"id": pl.Series([], dtype=pl.Int64), "x": pl.Series([], dtype=pl.Float64)}
    layer = compare(pl.DataFrame(empty), pl.DataFrame(empty))
    assert (layer.coverage, layer.equivalence) == ("full", "exact") and values(layer)["rate.exact"] is None
    only = compare({"id": [1]}, {"id": [1]})
    assert only.equivalence == "exact" and "no_content" in codes(only)
    other = compare({"a": [1]}, {"b": [1]}, config=POSITION)
    assert other.excluded and "no_common_columns" in codes(other)


@pytest.mark.parametrize("config", [v.MatchingConfig("multiset"), v.MatchingConfig("group", (("a", "a"),))])
def test_rows_counted_without_a_column_do_not_certify_it(config):
    left, right = {"a": [1, 2], "b": [1, 2]}, {"a": [1, 2], "b": [9, 9]}
    only_a = v.match_records(handle(left), handle(right), config, v.ColumnMap([("a", "a")]))
    assert only_a.matched == 2
    with pytest.raises(v.ValidationError, match="'b'"):
        compare(left, right, matching=only_a)
    assert compare(left, left, matching=v.match_records(handle(left), handle(left), config, None),
                   mapping=v.ColumnMap([("a", "a")])).coverage == "full"


@pytest.mark.parametrize("config", [KEY, POSITION, v.MatchingConfig("multiset"), v.MatchingConfig("occurrence", ID)])
def test_a_matching_of_fewer_rows_is_refused(config):
    small = {"id": [1, 2], "x": [1, 2]}
    matching = v.match_records(handle(small), handle(small), config, None)
    with pytest.raises(v.ValidationError, match="other data"):
        compare({"id": [1, 2, 3], "x": [1, 2, 3]}, {"id": [1, 2, 3], "x": [1, 2, 9]}, matching=matching)


def test_a_matching_of_other_data_is_refused():
    matching = v.match_records(handle(REFERENCE), handle(REFERENCE), KEY, None)
    with pytest.raises(v.ValidationError, match="other data"):
        compare({"id": ["A"], "lgd": [1.0]}, REFERENCE, matching=matching)
    with pytest.raises(v.ValidationError, match="which rows"):
        compare(REFERENCE, REFERENCE, matching=replace(matching, handles={}))
    with pytest.raises(v.ValidationError, match="3 pairs"):
        compare(REFERENCE, REFERENCE, matching=replace(matching, matched=2))


def test_files_categories_and_nested(tmp_path):
    left = pl.DataFrame({"id": [1, 2, 3], "k": pl.Series(["a", "b", None], dtype=pl.Categorical),
                         "l": [[1], [2, None], None], "when": [dt.datetime(2026, 1, day) for day in (1, 2, 3)]})
    right = left.with_columns(pl.col("k").cast(pl.String), pl.col("when").cast(pl.Datetime("ns")))[::-1]
    paths = [tmp_path / "left.parquet", tmp_path / "right.parquet"]
    for table, path in zip((left, right), paths):
        table.write_parquet(path, row_group_size=2)
    sides = [v.open_dataset(path) for path in paths]
    layer = v.compare_content(*sides, v.match_records(*sides, KEY, None), None, STRICT)
    assert layer.equivalence == "exact" and counts(layer) == (9, 9, 0, 0)


def test_budget_progress_and_cancel():
    size = 2000
    data = {"id": list(range(size)), **{f"c{at}": [float(at)] * size for at in range(20)}}
    matching = v.match_records(handle(data), handle(data), KEY, None)
    seen = []
    # one column at a time: twenty of them need no more than one
    room = v.ExecutionContext(budget=v.ResourceBudget(memory_bytes=size * 700), progress=seen.append)
    assert compare(data, data, matching=matching, context=room).equivalence == "exact"
    assert {event["layer"] for event in seen} == {"content"}
    # what says which rows go together is held all the time: 32 000 bytes of pairs do not leave room for a column
    pairs = 4 * 2 * 8 * size + 80 * size
    tight = v.ExecutionContext(budget=v.ResourceBudget(memory_bytes=pairs + 200 * size))
    with pytest.raises(v.ValidationError, match="do not fit"):
        compare(data, data, matching=matching, context=tight)
    with pytest.raises(v.ValidationError) as caught:
        compare(data, data, matching=matching, context=v.ExecutionContext(budget=v.ResourceBudget(memory_bytes=1000)))
    assert caught.value.code == "resource_exhausted"
    with pytest.raises(v.ValidationError) as caught:
        compare(data, data, matching=matching, context=v.ExecutionContext(cancel_token=v.CancelToken(lambda: True)))
    assert caught.value.code == "cancelled"


def test_the_data_is_not_changed():
    left, right = pd.DataFrame(REFERENCE), pd.DataFrame(WORKING)
    copies = left.copy(deep=True), right.copy(deep=True)
    compare(left, right, rules(atol=.1))
    pd.testing.assert_frame_equal(left, copies[0])
    pd.testing.assert_frame_equal(right, copies[1])


def test_the_order_of_the_rows_is_told_apart():
    def ordered(working, config=KEY):
        result = v.match_records(handle(REFERENCE), handle(working), config, None)
        return next(metric.value for metric in result.metrics if metric.id == "matching.order_equal")
    assert ordered(REFERENCE) is True and ordered(WORKING) is False
    assert ordered({"id": ["Z"], "lgd": [1.0]}) is None
    assert ordered(WORKING, v.MatchingConfig("occurrence", ID)) is False


# -- acceptance ---------------------------------------------------------------

def rule(metric, operator, threshold, column=None, layer=None, critical=False):
    level = "column" if column is not None else "layer" if layer is not None else "global"
    return v.AcceptanceRule(metric, operator, threshold, v.Scope(level, layer, column), critical)


def accept(layers, *acceptance, scope=None):
    return v.evaluate_acceptance(layers, rules(*acceptance), scope)


def test_materiality():
    left = {"id": list(range(100)), "a": [1.0] * 100, "b": [1.0] * 100}
    layer = compare(left, {**left, "b": [1.0] * 99 + [2.0]})
    general = rule("content.rate.rejected", "<=", .01)
    assert accept([layer], general).status == "passed" and layer.equivalence == "rejected"
    critical = rule("content.rejected", "<=", 0, column="b", critical=True)
    result = accept([layer], general, critical)
    assert result.status == "rejected"
    assert [(item.rule.critical, item.status, item.value) for item in result.outcomes] == \
        [(True, "rejected", 1), (False, "passed", .005)]
    assert accept([layer], rule("content.rejected", "<=", 0, column="a", layer="content")).status == "passed"
    # an accepted difference can be too much
    tolerated = compare(left, {**left, "b": [1.0] * 99 + [2.0]}, rules(atol=1))
    assert accept([tolerated], rule("content.accepted", "==", 0)).status == "rejected"


def test_a_rule_without_its_metric_never_passes():
    layer = compare(REFERENCE, REFERENCE)
    good = rule("content.rejected", "<=", 0)
    for missing, reason in [(rule("content.nothing", "<=", 0), "metric_missing"),
                            (rule("structure.columns.missing", "<=", 0), "metric_missing"),
                            (rule("content.rejected", "<=", 0, column="nobody"), "metric_missing"),
                            (rule("content.rejected", "==", "no"), "type_mismatch"),
                            (rule("content.rejected", "==", False), "type_mismatch"),
                            (rule("content.status", "<=", 0, column="lgd"), "type_mismatch")]:
        result = accept([layer], good, missing)
        assert result.status == "undetermined"
        assert [item.reason for item in result.outcomes] == [None, reason], missing
    bad = rule("content.exact", "<", 1)
    assert accept([layer], bad, rule("content.nothing", "<=", 0)).status == "rejected"
    excluded = compare(REFERENCE, WORKING, config=v.MatchingConfig("none"))
    assert accept([excluded], good).outcomes[0].reason == "not_evaluated"
    empty = {"id": pl.Series([], dtype=pl.Int64), "x": pl.Series([], dtype=pl.Float64)}
    nothing = compare(pl.DataFrame(empty), pl.DataFrame(empty))
    assert accept([nothing], rule("content.rate.exact", ">=", .9)).outcomes[0].reason == "no_value"


def layer_with(*metrics, coverage="full", name="profile"):
    return v.LayerResult(name, "completed", coverage, metrics)


@pytest.mark.parametrize("operator, passed", [("<", (1, 0, 0)), ("<=", (1, 1, 0)), (">", (0, 0, 1)), (">=", (0, 1, 1)),
                                              ("==", (0, 1, 0)), ("!=", (1, 0, 1))])
def test_operators(operator, passed):
    for value, expected in zip((1, 2, 3), passed):
        result = accept([layer_with(v.Metric("profile.x", value))], rule("profile.x", operator, 2))
        assert result.status == ("passed" if expected else "rejected")


def test_kinds_of_values():
    layer = layer_with(v.Metric("profile.sum", "0.10", unit="decimal"), v.Metric("profile.type", "float"),
                       v.Metric("profile.nan", NAN), v.Metric("profile.inf", INF),
                       v.Metric("profile.over", INF, exactness="approximate"), v.Metric("profile.same", True))
    assert accept([layer], rule("profile.sum", "==", .1)).status == "passed"
    assert accept([layer], rule("profile.type", "==", "float")).status == "passed"
    assert accept([layer], rule("profile.same", "==", True)).status == "passed"
    assert accept([layer], rule("profile.nan", "!=", 1)).outcomes[0].reason == "no_value"
    assert accept([layer], rule("profile.inf", "<=", 1)).status == "rejected"
    assert accept([layer], rule("profile.over", ">", 1)).outcomes[0].reason == "approximate"


def test_decimal_thresholds():
    long = "0." + "1" * 30
    layer = layer_with(v.Metric("profile.sum", "0.10", unit="decimal"), v.Metric("profile.max", long, unit="decimal"))
    for operator, status in (("==", "passed"), ("!=", "rejected")):
        assert accept([layer], rule("profile.sum", operator, "0.1")).status == status
    assert accept([layer], rule("profile.max", "==", long)).status == "passed"
    assert accept([layer], rule("profile.max", "==", long[:-1] + "2")).status == "rejected"  # the same float
    for other in ("much", "1/0", "nan", True):
        assert accept([layer], rule("profile.sum", "==", other)).outcomes[0].reason == "type_mismatch"


def test_what_a_part_of_the_data_is_enough_for():
    matching = v.match_records(handle(REFERENCE), handle(REFERENCE), KEY, None)
    seen = compare(REFERENCE, {**REFERENCE, "lgd": [.45, .38, .7]}, matching=replace(matching, coverage="sampled"))

    def status(metric, operator, threshold, column=None):
        return accept([seen], rule(metric, operator, threshold, column=column)).status
    # what is over its limit stays over it
    for name in ("max_abs", "max_relative"):
        assert status(f"content.error.{name}", "<=", .01, "lgd") == "rejected"
        assert status(f"content.error.{name}", "<=", .9, "lgd") == "undetermined"
        assert status(f"content.error.{name}", ">", .9, "lgd") == "undetermined"
    assert status("content.error.mean_abs", "<=", .01, "lgd") == "undetermined"
    assert status("content.rejected", "==", 0) == "rejected"
    # and what is under it can still get there
    assert status("content.rejected", "==", 2) == status("content.rejected", ">", 1) == "undetermined"
    # nor is a difference between two counts one that only grows
    moved = layer_with(v.Metric("structure.rows.delta", 3, unit="rows"), coverage="partial", name="structure")
    assert accept([moved], rule("structure.rows.delta", "<=", 0)).outcomes[0].reason == "coverage"
    # a category that a sample does not have can be in the rest
    profile = layer_with(v.Metric("profile.categories.missing", 1, unit="values"), coverage="sampled")
    assert accept([profile], rule("profile.categories.missing", "<=", 0)).outcomes[0].reason == "coverage"


def test_a_rule_on_a_column_depends_on_that_column_only():
    left = {"id": [1, 2], "x": [1, 2], "y": [1.0, 2.0]}
    layer = compare(left, {"id": [1, 2], "x": ["1", "2"], "y": [1.0, 2.0]})
    assert (layer.coverage, layer.covered) == ("partial", ("y",))
    good = rule("content.rejected", "<=", 0, column="y"), rule("content.status", "==", "exact", column="y")
    result = accept([layer], *good)
    assert [item.status for item in result.outcomes] == ["passed", "passed"]
    # but nobody can say that the whole is good enough
    assert result.status == "undetermined" and result.diagnostics[0].code == "not_certified"
    assert v.AcceptanceResult.from_dict(json.loads(json.dumps(result.to_dict()))) == result
    assert accept([layer], *good, scope=v.Scope("layer", "content")).status == "undetermined"
    assert accept([layer], *good, scope=v.Scope("column", column="y")).status == "passed"
    # the column that was not compared, and the rules on the whole layer, stay as they were
    for unsure in (rule("content.status", "==", "exact", column="x"), rule("content.rejected", "<=", 0)):
        assert accept([layer], unsure).outcomes[0].reason == "coverage"
    worse = compare(left, {"id": [1, 2], "x": ["1", "2"], "y": [1.0, 3.0]})
    result = accept([worse], *good, rule("content.rate.exact", ">=", .5, column="y"))
    assert [item.status for item in result.outcomes] == ["rejected", "rejected", "passed"]
    assert result.status == "rejected" and result.diagnostics == ()


def test_rows_that_nobody_paired_are_of_every_column():
    data = {"id": ["A", "A", "B"], "x": [1, 2, 3]}
    layer = compare(data, data)
    assert (layer.coverage, layer.covered) == ("partial", ())
    assert accept([layer], rule("content.rejected", "<=", 0, column="x")).outcomes[0].reason == "coverage"
    sampled = replace(v.match_records(handle(REFERENCE), handle(REFERENCE), KEY, None), coverage="sampled")
    assert compare(REFERENCE, REFERENCE, matching=sampled).covered == ()
    assert compare(REFERENCE, REFERENCE).covered == ()  # with full coverage all of them are
    with pytest.raises(v.ValidationError):
        layer_with(coverage="full").from_dict({**layer_with().to_dict(), "covered": ["x"]})


def test_rules_on_the_types_and_the_profile_of_a_column():
    good, odd = {"id": [1, 2], "y": [1.0, 2.0]}, [1, "a"]
    left, right = (handle(pd.DataFrame({**good, "x": x})) for x in ([1, 2], odd))
    types = v.compare_types(left, right, None, STRICT)
    profile = v.compare_profiles(v.profile_dataset(left), v.profile_dataset(right))
    assert (types.coverage, types.covered) == (profile.coverage, profile.covered) == ("partial", ("id", "y"))
    for layer, metric, value in ((types, "types.status", "same"), (profile, "profile.mean.delta", 0)):
        assert accept([layer], rule(metric, "==", value, column="y")).outcomes[0].status == "passed"
        assert accept([layer], rule(metric, "==", value, column="y")).status == "undetermined"
    assert accept([types], rule("types.status", "==", "same", column="x")).outcomes[0].reason == "coverage"
    # two parts of the data are not the whole
    sampled = replace(v.profile_dataset(left), coverage="sampled")
    assert v.compare_profiles(sampled, v.profile_dataset(right)).covered == ()


def test_the_effective_profile_keeps_what_the_project_says():
    resolved = v.effective_profile(v.ToleranceOverride(atol=.5, null_equivalence=True), rules(rtol=.2))
    general = resolved.global_rule
    assert (general.atol, general.rtol, general.null_equivalence) == (.5, .2, True)


def test_sample_not_certified():
    matching = v.match_records(handle(REFERENCE), handle(REFERENCE), KEY, None)
    sampled = compare(REFERENCE, REFERENCE, matching=replace(matching, coverage="sampled"))
    assert (sampled.coverage, sampled.equivalence) == ("sampled", "undetermined")
    none = rule("content.rejected", "<=", 0)
    assert accept([sampled], none).outcomes[0].reason == "coverage"
    other = {**REFERENCE, "lgd": [.45, .38, .7]}
    seen = compare(REFERENCE, other, matching=replace(matching, coverage="sampled"))
    assert seen.equivalence == "rejected" and accept([seen], none).status == "rejected"
    # too few rows, or too high a rate, in a part of the data say nothing of the whole
    for unsure in (rule("content.compared", ">=", 10), rule("content.rate.rejected", "<=", .1)):
        assert accept([seen], unsure).outcomes[0].reason == "coverage"
    # a row that is not in a sample can be in the rest
    missing = layer_with(v.Metric("matching.missing", 3, unit="rows"), coverage="sampled", name="matching")
    assert accept([missing], rule("matching.missing", "<=", 0)).status == "undetermined"
    assert accept([replace(missing, coverage="partial")], rule("matching.missing", "<=", 0)).status == "rejected"


def test_without_rules_the_comparison_is_the_rule():
    left = handle(REFERENCE)

    def layers(right, profile=STRICT):
        matching = v.match_records(left, right, KEY, None)
        return [v.compare_structure(left, right), v.compare_types(left, right, None, profile),
                v.matching_layer(matching), v.compare_content(left, right, matching, None, profile)]
    result = v.evaluate_acceptance(layers(left), STRICT)
    assert result.status == "passed" and result.diagnostics[0].code == "no_rules"
    assert v.evaluate_acceptance(layers(left)[:3], STRICT).status == "undetermined"
    moved = handle({**REFERENCE, "lgd": [.45, .38, .61]})
    assert v.evaluate_acceptance(layers(moved), STRICT).status == "rejected"
    assert v.evaluate_acceptance(layers(moved, rules(atol=.1)), rules(atol=.1)).status == "passed"
    assert v.evaluate_acceptance(layers(moved), STRICT, v.Scope("layer", "types")).status == "passed"
    assert v.evaluate_acceptance(layers(moved), STRICT, v.Scope("layer", "profile")).status == "undetermined"


def test_scopes():
    layer = compare(REFERENCE, {**REFERENCE, "lgd": [.45, .38, .7]})
    both = rule("content.rejected", "<=", 0, column="lgd"), rule("content.compared", ">=", 1)
    assert accept([layer], *both).status == "rejected"
    assert len(accept([layer], *both, scope=v.Scope("column", column="lgd")).outcomes) == 1
    assert len(accept([layer], *both, scope=v.Scope("layer", "content")).outcomes) == 2
    assert accept([layer], *both, scope=v.Scope("layer", "types")).outcomes == ()


def test_reevaluate_without_compare(monkeypatch):
    kept = json.loads(json.dumps(compare(REFERENCE, WORKING).to_dict(), allow_nan=False))
    for name in ("_compare", "_load", "compare_content"):
        monkeypatch.setattr(content, name, None)
    layer = v.LayerResult.from_dict(kept)
    assert accept([layer], rule("content.rejected", "<=", 0)).status == "rejected"
    assert accept([layer], rule("content.rejected", "<=", 1)).status == "passed"
    assert layer.to_dict() == kept  # and the evidence is as it was


def test_acceptance_documents():
    result = accept([layer_with(v.Metric("profile.x", INF))], rule("profile.x", "<=", 1), rule("profile.y", "<=", 1))
    document = json.loads(json.dumps(result.to_dict(), allow_nan=False))
    assert v.AcceptanceResult.from_dict(document) == result
    with pytest.raises(v.ValidationError):
        replace(result, status="passed")
    with pytest.raises(v.ValidationError):
        v.RuleOutcome(rule("profile.x", "<=", 1), "undetermined")
