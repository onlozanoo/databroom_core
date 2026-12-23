"""Putting the rows of two datasets together, and analysing keys (stage V03), on pandas, polars and across them."""

import datetime as dt
import random
from collections import Counter
from decimal import Decimal

import numpy as np
import pandas as pd
import polars as pl
import pytest

from databroom import validation as v
from databroom.validation import matching

PAIRS = [("pandas", "pandas"), ("polars", "polars"), ("pandas", "polars"), ("polars", "pandas")]
JAN, FEB, MAR = dt.date(2026, 1, 31), dt.date(2026, 2, 28), dt.date(2026, 3, 31)
REFERENCE = {"id": ["A", "B", "C"], "date": [JAN, FEB, MAR], "lgd": [.45, .38, .60]}
WORKING = {"id": ["C", "A", "D"], "date": [MAR, JAN, MAR], "lgd": [.60, .45005, .20]}
ID = (("id", "id"),)


def table(data, engine):
    return pl.DataFrame(data, strict=False) if engine == "polars" else pd.DataFrame(data)


def handle(data, engine="polars"):
    return v.open_dataset(data if isinstance(data, (pd.DataFrame, pl.DataFrame)) else table(data, engine))


def match(reference, working, strategy, keys=(), mapping=None, engines=("polars", "polars"), **options):
    return v.match_records(handle(reference, engines[0]), handle(working, engines[1]),
                           v.MatchingConfig(strategy, keys), mapping, **options)


def rows(result, name):
    """The rows of a handle, as tuples."""
    return [row for batch in result.handles[name].iter_batches(None, 2) for row in zip(*batch.to_pydict().values())]


def counts(result):
    return result.matched, result.missing, result.extra, result.ambiguous


def values(result):
    return {metric.id[len("matching."):]: metric.value for metric in result.metrics}


def codes(result):
    return {item.code: item.to_dict()["details"] for item in result.diagnostics}


# -- by key -------------------------------------------------------------------

@pytest.mark.parametrize("engines", PAIRS)
def test_key_reorder_missing_extra(engines):
    result = match(REFERENCE, WORKING, "key", ID, engines=engines)
    assert counts(result) == (2, 1, 1, 0) and (result.coverage, result.order_dependent) == ("full", False)
    assert rows(result, "pairs") == [(0, 1), (2, 0)]
    assert rows(result, "missing") == [(1, "B")] and rows(result, "extra") == [(2, "D")]
    again = match({name: column[::-1] for name, column in REFERENCE.items()}, WORKING, "key", ID, engines=engines)
    assert counts(again) == counts(result)
    layer = v.matching_layer(result)
    assert (layer.layer_id, layer.coverage, layer.equivalence, layer.excluded) == ("matching", "full", "rejected",
                                                                                 False)
    assert v.matching_layer(match(REFERENCE, REFERENCE, "key", ID, engines=engines)).equivalence == "exact"
    found = values(result)
    assert (found["rows.reference"], found["rows.working"], found["rate.reference"]) == (3, 3, pytest.approx(2 / 3))


@pytest.mark.parametrize("engines", PAIRS)
def test_duplicate_null_invalid_key(engines):
    reference = {"id": ["A", "A", "B", None, "E", "E"], "x": [1, 2, 3, 4, 5, 6]}
    working = {"id": ["A", "A", "A", "B", None, None], "x": [1, 2, 3, 3, 4, 5]}
    result = match(reference, working, "key", ID, engines=engines)
    # A (2 and 3 rows) and the missing keys are nobody's pair; E is repeated, and missing all the same
    assert counts(result) == (1, 2, 0, 8) and result.coverage == "partial"
    assert rows(result, "pairs") == [(2, 3)] and rows(result, "missing") == [(4, "E"), (5, "E")]
    assert rows(result, "ambiguous") == [
        ("reference", 0, "repeated_key", "A"), ("reference", 1, "repeated_key", "A"),
        ("reference", 3, "missing_key", None), ("working", 0, "repeated_key", "A"),
        ("working", 1, "repeated_key", "A"), ("working", 2, "repeated_key", "A"),
        ("working", 4, "missing_key", None), ("working", 5, "missing_key", None)]
    found = values(result)
    assert [found[f"{name}.{side}"] for name in ("repeated_keys", "null_keys", "ambiguous")
            for side in ("reference", "working")] == [2, 1, 1, 2, 3, 5]
    assert found["rows.reference"] == result.matched + result.missing + found["ambiguous.reference"]
    assert found["rows.working"] == result.matched + result.extra + found["ambiguous.working"]
    assert {"repeated_keys", "null_keys"} <= set(codes(result))
    assert v.compare_structure(handle(reference), handle(working)).coverage == "full"  # it needs no key


def test_a_repeated_key_never_certifies():
    data = {"id": ["A", "A", "B"]}
    same = v.matching_layer(match(data, data, "key", ID))
    assert (same.coverage, same.equivalence) == ("partial", "undetermined")
    # neither has a row too many, and A and B do
    crossed = match({"id": ["A", "A", "B"]}, {"id": ["A", "B", "B"]}, "key", ID)
    assert (crossed.missing, crossed.extra, v.matching_layer(crossed).equivalence) == (0, 0, "rejected")
    nulls = match({"id": ["A", None]}, {"id": ["A"]}, "key", ID)
    assert (nulls.missing, v.matching_layer(nulls).equivalence) == (0, "rejected")


def test_a_key_of_several_columns_with_other_names():
    left = {"id": ["A", "A", "B"], "date": [JAN, FEB, JAN]}
    right = {"when": [FEB, JAN, FEB], "code": ["A", "A", "B"]}
    result = match(left, right, "key", (("id", "code"), ("date", "when")))
    assert counts(result) == (2, 1, 1, 0) and rows(result, "missing") == [(2, "B", JAN)]
    partly = match({"id": ["A", "A"], "date": [JAN, None]}, right, "key", (("id", "code"), ("date", "when")))
    assert values(partly)["null_keys.reference"] == 1


@pytest.mark.parametrize("left, right, matched", [
    (pl.Series([1, 2, 2 ** 53 + 1]), pl.Series([1.0, 2.5, 2.0 ** 53]), 1),  # not through a float
    (pl.Series([1, 2], dtype=pl.Int8), pl.Series([2, 1], dtype=pl.UInt32), 2),
    (pl.Series([-1, 5], dtype=pl.Int64), pl.Series([2 ** 64 - 1, 5], dtype=pl.UInt64), 1),
    (pl.Series([5.0, 1.8446744073709552e19]), pl.Series([5, 2 ** 64 - 1], dtype=pl.UInt64), 1),
    (pl.Series([0.0, .5]), pl.Series([-0.0, .5], dtype=pl.Float32), 2),
    (pl.Series([Decimal("1.10"), Decimal("2.00")]), pl.Series([Decimal("1.1000"), Decimal("2.0001")]), 1),
    (pl.Series([Decimal("1.10"), Decimal("2.00")]), pl.Series([1, 2]), 1),
    (pl.Series([JAN, FEB]), pl.Series([dt.datetime(2026, 1, 31), dt.datetime(2026, 2, 28, 5)]), 1),
    (pl.Series([dt.datetime(1, 1, 1), dt.datetime(2026, 1, 1)], dtype=pl.Datetime("us")),
     pl.Series([dt.datetime(2026, 1, 1)], dtype=pl.Datetime("ns")), 1),
    (pl.Series([dt.timedelta(seconds=-1)], dtype=pl.Duration("ms")),
     pl.Series([dt.timedelta(seconds=-1)], dtype=pl.Duration("ns")), 1),
    (pl.Series(["a", "b"], dtype=pl.Categorical), pl.Series(["b", "é"]), 1),
    (pl.Series([b"a"]), pl.Series([b"a"]), 1), (pl.Series([True, False]), pl.Series([False]), 1),
    (pl.Series([None], dtype=pl.Null), pl.Series([1]), 0), (pl.Series([], dtype=pl.Int64), pl.Series(["a"][:0]), 0),
])
def test_keys_are_compared_by_their_exact_value(left, right, matched):
    if left.dtype == pl.Int64 and not len(left):
        right = pl.Series([], dtype=pl.Int32)
    for one, other in ((left, right), (right, left)):
        result = match(pl.DataFrame({"id": one}), pl.DataFrame({"id": other}), "key", ID)
        nulls = values(result)["null_keys.reference"]
        assert (result.matched, result.missing) == (matched, len(one) - matched - nulls)


def test_zones_are_the_same_moment():
    moments = pl.Series([dt.datetime(2026, 1, 1, 5)]).dt.replace_time_zone("UTC")
    other = moments.dt.convert_time_zone("America/Bogota")
    assert match(pl.DataFrame({"id": moments}), pl.DataFrame({"id": other}), "key", ID).matched == 1


def test_an_offset_that_is_not_of_whole_hours():
    zone = dt.timezone(dt.timedelta(hours=5, minutes=30))
    local = pd.to_datetime(["2026-01-01T05:30", "2026-01-02T00:00"])
    left = pd.DataFrame({"id": [1, 2], "at": local.tz_localize(zone)})
    right = pd.DataFrame({"id": [1, 2], "at": pd.to_datetime(["2026-01-01", "2026-01-02"], utc=True)})
    assert counts(match(left, right, "key", (("at", "at"),))) == (1, 1, 1, 0)
    assert (("id", "id"),) in [candidate.keys for candidate in v.suggest_keys(handle(left), handle(right), None)]


def test_seconds_that_do_not_fit_are_refused():
    far, zero = (pd.DataFrame({"id": np.array([value], "timedelta64[s]")}) for value in (2 ** 61, 0))
    with pytest.raises(v.ValidationError) as error:  # it was the same as 0
        match(far, zero, "key", ID)
    assert error.value.code == "unsupported_capability"


def test_a_date_too_far_to_be_written():
    far = pd.DataFrame({"id": np.array(["300000-01-01", "2026-01-01"], "datetime64[s]")})
    result = match(far, pl.DataFrame({"id": [dt.datetime(2026, 1, 1)]}), "key", ID)
    seconds = int(np.datetime64("300000-01-01", "s").astype("int64"))
    assert result.matched == 1 and rows(result, "missing") == [(0, f"{seconds} s since 1970-01-01")]


@pytest.mark.parametrize("left, right, texts", [
    (pl.Series([1, 1, 2]), pl.Series([1.0, 1.0, 2.5]), ["1", "2", "2.5"]),
    (pl.Series([JAN, JAN]), pl.Series([dt.datetime(2026, 1, 31), dt.datetime(2026, 1, 31, 5, 0, 0, 1500)]),
     ["2026-01-31T00:00:00", "2026-01-31T05:00:00.0015"]),
    (pl.Series([dt.timedelta(seconds=-1.5)], dtype=pl.Duration("ms")),
     pl.Series([dt.timedelta(seconds=1)], dtype=pl.Duration("ns")), ["-1.5 s", "1 s"]),
    (pl.Series([.1], dtype=pl.Float32), pl.Series([.1]), [float(np.float32(.1)), .1]),
    (pl.Series([dt.datetime(2026, 1, 1, 5)]).dt.replace_time_zone("UTC"),
     pl.Series([dt.datetime(2026, 1, 1, 0)]).dt.replace_time_zone("America/Bogota"), None),
])
def test_a_key_is_written_alike_on_both_sides(left, right, texts):
    groups = rows(match(pl.DataFrame({"id": left}), pl.DataFrame({"id": right}), "group", ID), "groups")
    assert len({row[0] for row in groups}) == len(groups)
    if texts is None:
        assert len(groups) == 1
    else:
        assert [row[0] for row in groups] == texts
    keyed = match(pl.DataFrame({"id": left}), pl.DataFrame({"id": right}), "key", ID)
    told = [row[3] for row in rows(keyed, "ambiguous")]
    assert len(set(told)) <= 1


@pytest.mark.parametrize("engine", ["pandas", "polars"])
def test_nan_is_no_key(engine):
    data = table({"id": [1.0, float("nan")]}, engine)
    assert counts(match(data, data, "key", ID)) == (1, 0, 0, 2)


@pytest.mark.parametrize("left, right, code", [
    ([1], ["1"], "invalid_key"), ([dt.datetime(2026, 1, 1)], [1], "invalid_key"),
    ([[1]], [[1]], "unsupported_capability"),
    ([.5], [Decimal("0.5")], "unsupported_capability"),
    ([10 ** 18], [Decimal("0." + "1" * 37)], "unsupported_capability"),
])
def test_keys_that_cannot_be_compared(left, right, code):
    with pytest.raises(v.ValidationError) as error:
        match({"id": left}, {"id": right}, "key", ID)
    assert error.value.code == code and "id" in error.value.message


def test_keys_that_are_not_right():
    for keys, mapping, code in (((("no", "id"),), None, "invalid_key"), ((("id", "no"),), None, "invalid_key"),
                                (ID, v.ColumnMap((("id", "lgd"),)), "invalid_key"),
                                (ID, v.ColumnMap((("no", "lgd"),)), "invalid_mapping")):
        with pytest.raises(v.ValidationError) as error:
            match(REFERENCE, WORKING, "key", keys, mapping)
        assert error.value.code == code
    mixed = pd.DataFrame({"id": pd.Series([1, "a"], dtype=object)})
    with pytest.raises(v.ValidationError) as error:
        match(mixed, mixed, "key", ID)
    assert error.value.code == "unsupported_capability"


# -- by groups and whole rows -------------------------------------------------

@pytest.mark.parametrize("engines", PAIRS)
def test_group_multiset(engines):
    reference = {"id": ["A"] * 4, "x": [100, 200, 300, 300]}
    working = {"id": ["A"] * 4, "x": [300, 100, 210, 300]}
    result = match(reference, working, "group", ID, engines=engines)
    assert counts(result) == (3, 1, 1, 0) and (result.groups, result.coverage) == (1, "full")
    assert rows(result, "missing") == [(1, "A")] and rows(result, "extra") == [(2, "A")]
    assert "pairs" not in result.handles  # nothing says that 200 became 210
    assert rows(result, "groups") == [("A", 4, 4, 3, 1, 1)]
    assert v.matching_layer(result).equivalence == "rejected"
    whole = match(reference, working, "multiset", engines=engines)
    assert counts(whole) == (3, 1, 1, 0) and whole.groups is None and set(whole.handles) == {"missing", "extra"}


def test_groups_of_different_sizes_keep_how_many_there_are():
    reference = {"id": ["A", "A", "A", "B", "C", None], "x": [1, 1, 2, 1, 1, 1]}
    working = {"id": ["B", "A", "D", "B", None, None], "x": [1, 1, 1, 1, 1, 1]}
    result = match(reference, working, "group", ID)
    assert counts(result) == (2, 3, 2, 3) and (result.groups, result.coverage) == (4, "partial")
    assert rows(result, "groups") == [("A", 3, 1, 1, 2, 0), ("B", 1, 2, 1, 0, 1), ("C", 1, 0, 0, 1, 0),
                                      ("D", 0, 1, 0, 0, 1)]
    assert values(result)["unbalanced_keys"] == 4
    whole = match(reference, working, "multiset")
    assert counts(whole) == (3, 3, 3, 0)  # a missing value is one more value there


@pytest.mark.parametrize("engines", PAIRS)
def test_whole_rows_against_a_counter(engines):
    chance = random.Random(3)
    for _ in range(15):
        sides = [{"a": [chance.choice(["x", "y", None]) for _ in range(size)],
                  "b": [chance.choice([0.0, -0.0, 1.5, None]) for _ in range(size)]}
                 for size in (chance.randint(1, 30), chance.randint(1, 30))]
        for side in sides:  # so that both engines see the same types
            side["a"].append("x"), side["b"].append(1.5)
        left, right = (Counter(zip(side["a"], side["b"])) for side in sides)
        result = match(*sides, "multiset", engines=engines)
        assert counts(result) == (sum((left & right).values()), sum((left - right).values()),
                                  sum((right - left).values()), 0)
        seen = Counter((sides[0]["a"][row], sides[0]["b"][row]) for row, in rows(result, "missing"))
        assert seen == left - right
        keyed = match(*sides, "group", (("a", "a"),), engines=engines)
        known = Counter({row: count for row, count in (left & right).items() if row[0] is not None})
        assert keyed.matched == sum(known.values())
        assert sum(row[1] for row in rows(keyed, "groups")) == sum(name is not None for name in sides[0]["a"])


def test_whole_rows_only_with_the_columns_that_go_together():
    left, right = {"a": [1, 2], "b": [1, 1], "only": [1, 1]}, {"a": [2, 1], "B": [1, 5]}
    result = match(left, right, "multiset", mapping=v.ColumnMap((("a", "a"), ("b", "B"))))
    assert counts(result) == (1, 1, 1, 0)
    assert codes(result)["columns_not_compared"] == {"reference": ["only"], "working": [], "count": 1}
    assert counts(match(left, right, "multiset")) == (2, 0, 0, 0)  # by name, only 'a'
    with pytest.raises(v.ValidationError) as error:
        match({"a": [1]}, {"b": [1]}, "multiset")
    assert error.value.code == "invalid_mapping"
    with pytest.raises(v.ValidationError) as error:
        match({"a": [1]}, {"a": ["1"]}, "multiset")
    assert error.value.code == "invalid_mapping" and "'a'" in error.value.message
    lone = match({"id": ["A", "A"]}, {"id": ["A"]}, "group", ID)  # a key and nothing else: how many there are
    assert counts(lone) == (1, 1, 0, 0) and "no_content" in codes(lone)


def test_missing_and_nan_are_different_values():
    left, right = pl.DataFrame({"x": [None, 1.0]}), pl.DataFrame({"x": [float("nan"), 1.0]})
    assert counts(match(left, right, "multiset")) == (1, 1, 1, 0)
    assert counts(match(right, right, "multiset")) == (2, 0, 0, 0)
    whole = pl.DataFrame({"x": pl.Series([None, 1], dtype=pl.Int64)})
    assert counts(match(whole, right, "multiset")) == (1, 1, 1, 0)
    assert counts(match(whole, left, "multiset")) == (2, 0, 0, 0)


# -- by order -----------------------------------------------------------------

@pytest.mark.parametrize("engines", PAIRS)
def test_occurrence_explicit(engines):
    reference = {"id": ["A", "B", "A", "A"], "x": [1, 2, 3, 4]}
    working = {"id": ["A", "A", "B", "B"], "x": [3, 1, 2, 2]}
    assert match(reference, working, "key", ID, engines=engines).matched == 0  # nobody asked for it
    result = match(reference, working, "occurrence", ID, engines=engines)
    assert result.order_dependent and "order_dependent" in codes(result)
    assert rows(result, "pairs") == [(0, 0), (1, 2), (2, 1)]
    assert rows(result, "missing") == [(3, "A")] and rows(result, "extra") == [(3, "B")]
    assert counts(result) == (3, 1, 1, 0) and result.groups == 2


@pytest.mark.parametrize("engines", PAIRS)
def test_positional(engines):
    result = match(REFERENCE, {name: column[:2] for name, column in WORKING.items()}, "positional", engines=engines)
    assert counts(result) == (2, 1, 0, 0) and result.order_dependent and result.coverage == "full"
    assert rows(result, "pairs") == [(0, 0), (1, 1)] and rows(result, "missing") == [(2,)]
    assert rows(result, "extra") == []
    pairs = [(REFERENCE["id"][one], WORKING["id"][other]) for one, other in rows(result, "pairs")]
    assert pairs == [("A", "C"), ("B", "A")]  # another order is another pair
    assert result.handles["pairs"].row_count() == 2
    assert result.handles["pairs"].schema()[0].logical_dtype == "integer"


def test_positional_counts_what_does_not_know_its_rows():
    class Unknown:
        def __init__(self, inside):
            self._inside = inside

        def row_count(self):
            return None

        def __getattr__(self, name):
            return getattr(self._inside, name)

    left, right = Unknown(handle(REFERENCE)), handle({"z": [1]})
    assert counts(v.match_records(left, right, v.MatchingConfig("positional"), None)) == (1, 2, 0, 0)


def test_none():
    result = match(REFERENCE, WORKING, "none")
    assert counts(result) == (0, 0, 0, 0) and result.coverage == "not_evaluated" and not result.handles
    layer = v.matching_layer(result)
    assert (layer.excluded, layer.equivalence, layer.metrics) == (True, "undetermined", ())
    assert layer.diagnostics[0].code == "no_matching"


# -- limits -------------------------------------------------------------------

def test_it_can_be_cancelled_and_has_a_limit():
    data = {"id": list(range(5000))}
    stop = v.ExecutionContext(cancel_token=v.CancelToken(lambda: True))
    small = v.ExecutionContext(budget=v.ResourceBudget(memory_bytes=1000))
    for context, code in ((stop, "cancelled"), (small, "resource_exhausted")):
        for work in (lambda: match(data, data, "key", ID, context=context),
                     lambda: v.analyze_key(handle(data), handle(data), ID, context=context)):
            with pytest.raises(v.ValidationError) as error:
                work()
            assert error.value.code == code
    told = []
    match(data, data, "key", ID, context=v.ExecutionContext(progress=told.append))
    assert told and all(item["layer"] == "matching" for item in told)


def test_blocks_change_nothing(monkeypatch, tmp_path):
    table(REFERENCE, "polars").write_parquet(tmp_path / "r.parquet")
    table(WORKING, "polars").write_parquet(tmp_path / "w.parquet")
    sides = [v.open_dataset(tmp_path / name) for name in ("r.parquet", "w.parquet")]
    for size in (1, 2, 100):
        monkeypatch.setattr(matching, "BATCH_ROWS", size)
        result = v.match_records(*sides, v.MatchingConfig("key", ID), None)
        assert counts(result) == (2, 1, 1, 0) and rows(result, "pairs") == [(0, 1), (2, 0)]


# -- keys ---------------------------------------------------------------------

@pytest.mark.parametrize("engines", PAIRS)
def test_the_quality_of_a_key(engines):
    left = handle({"id": ["A", "A", "A", "B", "C", None]}, engines[0])
    right = handle({"id": ["A", "B", "D", "D"]}, engines[1])
    found = v.analyze_key(left, right, ID)
    assert not found.valid and found.keys == ID
    assert found.reference.to_dict() == {"rows": 6, "null_rows": 1, "distinct": 3, "repeated_keys": 1,
                                         "repeated_rows": 3, "largest_group": 3}
    assert found.working.to_dict() == {"rows": 4, "null_rows": 0, "distinct": 3, "repeated_keys": 1,
                                       "repeated_rows": 2, "largest_group": 2}
    assert (found.common, found.only_reference, found.only_working, found.one_to_one) == (2, 1, 1, 1)
    assert {item.code for item in found.diagnostics} == {"null_keys", "repeated_keys"}
    assert v.KeyDiagnostics.from_dict(found.to_dict()) == found
    good = v.analyze_key(handle(REFERENCE), handle(WORKING), ID)
    assert good.valid and not good.diagnostics
    apart = v.analyze_key(handle({"id": ["A"]}), handle({"id": ["Z"]}), ID)
    assert apart.valid and [item.code for item in apart.diagnostics] == ["no_common_keys"]
    empty = v.analyze_key(handle({"id": pl.Series([], dtype=pl.String)}), handle({"id": ["Z"]}), ID)
    assert (empty.reference.rows, empty.reference.largest_group, empty.valid) == (0, 0, False)
    with pytest.raises(v.ValidationError):
        v.analyze_key(left, right, ())


@pytest.mark.parametrize("engines", PAIRS)
def test_composite_key(engines):
    data = {"id": ["A", "A", "B", "B"], "date": [JAN, FEB, JAN, FEB], "flag": [True, True, False, False],
            "lgd": [.1, .2, .1, .2]}
    left, right = handle(data, engines[0]), handle({name: column[::-1] for name, column in data.items()}, engines[1])
    found = v.suggest_keys(left, right, None)
    assert (("id", "id"), ("date", "date")) in [candidate.keys for candidate in found]
    assert all(candidate.requires_confirmation and candidate.diagnostics.valid for candidate in found)
    assert all(len(candidate.keys) == 2 for candidate in found)
    assert not any("lgd" in pair for candidate in found for pair in candidate.keys)  # a measure is no name
    assert v.suggest_keys(left, right, None, max_width=1) == []
    assert len(v.suggest_keys(left, right, None, max_candidates=1)) == 1
    for wrong in ({"max_width": 0}, {"max_candidates": 0}, {"max_width": True}):
        with pytest.raises(v.ValidationError):
            v.suggest_keys(left, right, None, **wrong)


def test_a_suggestion_is_checked_on_every_row(monkeypatch):
    monkeypatch.setattr(matching, "SAMPLE_ROWS", 3)
    left = handle({"a": [1, 2, 3, 3], "b": [1, 2, 3, 4]})  # 'a' only looks unique at the start
    assert [candidate.keys for candidate in v.suggest_keys(left, left, None)] == [(("b", "b"),)]


def reversed_rows(data):
    return {name: column[::-1] for name, column in data.items()}


def test_false_keys_do_not_hide_the_right_one(monkeypatch):
    monkeypatch.setattr(matching, "SAMPLE_ROWS", 20)
    data = {f"no{at}": [*range(20), *range(4)] for at in range(5)}
    data.update(half=[*map(float, range(23)), .5], id=[*range(24)])
    for table_ in (data, reversed_rows(data)):
        found = v.suggest_keys(handle(table_), handle(table_), None, max_candidates=2, max_width=1)
        assert [candidate.keys for candidate in found] == [ID] and found.complete


def test_a_search_that_was_cut_says_so(monkeypatch):
    data = {"flag": [0, 1] * 8, "a": [0, 1, 2, 3] * 4, "b": [at // 4 for at in range(16)]}
    for columns in (data, dict(reversed(list(data.items())))):
        found = v.suggest_keys(handle(columns), handle(columns), None)
        assert [set(candidate.keys) for candidate in found] == [{("a", "a"), ("b", "b")}] and found.complete
    two = {"id": [1, 2], "code": ["x", "y"]}
    assert not v.suggest_keys(handle(two), handle(two), None, max_candidates=1).complete
    for limit in ("MAX_COMBINATIONS", "MAX_CHECKS"):
        with monkeypatch.context() as patch:
            patch.setattr(matching, limit, 0)
            assert not v.suggest_keys(handle(two), handle(two), None).complete
    assert v.suggest_keys(handle({"a": [1]}), handle({"b": [1]}), None).complete


def test_a_long_search_can_be_cancelled():
    asked = []
    stop = v.ExecutionContext(cancel_token=v.CancelToken(lambda: asked.append(1) or len(asked) > 100))
    data = {f"f{at}": [0, 1] * 8 + [0] * (at + 1) + [1] * (30 - at) for at in range(30)}
    with pytest.raises(v.ValidationError) as error:
        v.suggest_keys(handle(data), handle(data), None, max_width=6, context=stop)
    assert error.value.code == "cancelled"


def test_a_file_with_categories_in_small_blocks(tmp_path):
    path = tmp_path / "c.parquet"
    pd.DataFrame({"c": pd.Categorical([f"v{at % 5}" for at in range(900)]), "i": range(900)}).to_parquet(
        path, row_group_size=200)
    data = v.open_dataset(path)
    assert [candidate.keys for candidate in v.suggest_keys(data, data, None)] == [(("i", "i"),)]


def test_a_valid_key_goes_first():
    left = {"bad": [*range(10)], "good": [*range(10)]}
    right = {"bad": [*range(9), 0], "good": [*range(4), *range(20, 26)]}
    found = v.suggest_keys(handle(left), handle(right), None, max_width=1)
    assert [candidate.keys[0][0] for candidate in found] == ["good", "bad"]


def test_documents_about_keys_are_checked():
    data = v.suggest_keys(handle(REFERENCE), handle(WORKING), None)[0].to_dict()
    for change in ({"score": 7}, {"score": "hi"}, {"score": float("nan")}, {"ambiguous": 1}, {"keys": []}):
        with pytest.raises(v.ValidationError):
            v.KeyCandidate.from_dict({**data, **change})
    known = data["diagnostics"]
    for change in ({"common": -1}, {"common": "z"}, {"keys": []},
                   *({"reference": {**known["reference"], name: value}}
                     for name, value in (("rows", "x"), ("null_rows", -5), ("distinct", None)))):
        with pytest.raises(v.ValidationError):
            v.KeyDiagnostics.from_dict({**known, **change})


def test_a_key_that_only_fails_in_the_working_data_is_told():
    found = v.suggest_keys(handle({"id": ["A", "B"]}), handle({"id": ["A", "A", "B"]}), None)
    assert [candidate.keys for candidate in found] == [ID]
    assert not found[0].diagnostics.valid and found[0].score < 1
    assert v.suggest_keys(handle({"id": ["A", "B"]}), handle({"id": ["Y", "Z"]}), None) == []


def test_ambiguous_mapping():
    data = {"code": ["A", "B"], "account": ["x", "y"]}
    found = v.suggest_keys(handle(data), handle(data), None)
    assert [candidate.ambiguous for candidate in found] == [True, True]
    assert v.KeyCandidate.from_dict(found[0].to_dict()) == found[0]
    with pytest.raises(v.ValidationError) as error:  # it never takes one of them by itself
        v.MatchingConfig("key")
    assert error.value.code == "invalid_key"
    assert v.suggest_keys(handle({"a": [1]}), handle({"b": [1]}), None) == []
    renamed = v.suggest_keys(handle({"a": [1, 2]}), handle({"b": [2, 1]}), v.ColumnMap((("a", "b"),)))
    assert renamed[0].keys == (("a", "b"),) and not renamed[0].ambiguous
    one, two = pd.DataFrame([[1, 1], [2, 1]], columns=["k", "k"]), pd.DataFrame({"k": [1, 2]})
    assert v.suggest_keys(handle(one), handle(two), None) == []  # which 'k' has to be said


def test_a_column_that_cannot_be_a_key_does_not_stop_the_suggestions():
    data = pd.DataFrame({"mixed": pd.Series([1, "a"], dtype=object),
                         "bad": pd.Series(["\ud800", "a"], dtype="string[python]"),
                         "list": [[1], [2]], "id": [1, 2]})
    assert [candidate.keys for candidate in v.suggest_keys(handle(data), handle(data), None)] == [ID]
