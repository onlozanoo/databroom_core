"""Comparing by parts what does not fit in memory: it gives the same as in memory (stage V05)."""

import datetime as dt
import math
import random
from dataclasses import replace
from decimal import Decimal

import numpy as np
import pandas as pd
import polars as pl
import pyarrow.parquet as pq
import pytest

from databroom import validation as v
from databroom.validation import artifacts, content, matching, partitioning

NAN = math.nan
ID = (("id", "id"),)
STRICT = v.ValidationProfile("strict")
LOOSE = v.ValidationProfile("p", global_rule=v.ToleranceOverride(atol=.5, case_sensitive=False, null_equivalence=True))


@pytest.fixture
def store(tmp_path):
    return v.ArtifactStore(tmp_path / "details", min_free_bytes=0)


def around(store, memory=None, disk=None, **more):
    return v.ExecutionContext(artifact_store=store, run_id="r", budget=v.ResourceBudget(memory, disk), **more)


def handle(data):
    return v.open_dataset(pl.DataFrame(data, strict=False) if isinstance(data, dict) else data)


def table(data, sums=False):
    """The rows of a dataset. What floats add up to depends on the order."""
    rows = [tuple(row.values()) for batch in data.iter_batches(None, 1000) for row in batch.to_pylist()]
    return [tuple(round(cell, 6) if isinstance(cell, float) and cell == cell else str(cell) if cell != cell else cell
                  for cell in row) for row in rows] if sums else rows


def assert_same(one, other):
    """Two matchings: what they count, what they say and every row they tell."""
    for name in ("strategy", "coverage", "matched", "missing", "extra", "ambiguous", "groups", "metrics",
                 "diagnostics", "keys", "compared"):
        assert getattr(one, name) == getattr(other, name), name
    assert set(one.handles) == set(other.handles)
    for name, rows in one.handles.items():
        assert table(rows, name == "group_sums") == table(other.handles[name], name == "group_sums"), name
        assert [column.id for column in rows.schema()] == [column.id for column in other.handles[name].schema()]


def told(layer):
    """A layer without the references of its details, that are never the same."""
    return {**layer.to_dict(), "artifacts": [(ref.kind, ref.row_count, ref.detail_state) for ref in layer.artifacts]}


def differences(store, layer):
    refs = [ref for ref in layer.artifacts if ref.kind == content.DIFFERENCES]
    return table(store.dataset(refs[0])) if refs else []


def code(work):
    with pytest.raises(v.ValidationError) as error:
        work()
    return error.value.code


def leftovers(store):
    return [path for path in (store._root / "staging").rglob("*") if path.is_file()]


def some_data(chance, rows):
    """Two datasets that are alike: repeated and missing keys, rows in another order, changed and lost."""
    kinds = {
        "x": lambda: chance.choice([0.0, -0.0, 1.5, NAN, None, 1e300, chance.random()]),
        "n": lambda: chance.choice([None, 2 ** 53, 2 ** 53 + 1, chance.randrange(5)]),
        "t": lambda: chance.choice(["", "a", "A", "ñ" * 20, None, "long text of more than twelve"]),
        "d": lambda: chance.choice([None, dt.datetime(2020, 1, 1), dt.datetime(2020, 1, 1, 0, 0, 0, 1)]),
        "m": lambda: chance.choice([None, Decimal("0.10"), Decimal("1.00")])}
    schema = {"id": pl.Int64, "k": pl.String, "x": pl.Float64, "n": pl.Int64, "t": pl.String,
              "d": pl.Datetime("us"), "m": pl.Decimal(12, 2)}
    left = [{"id": chance.choice([None, *range(rows)]) if chance.random() < .3 else at,
             "k": chance.choice(["a", "b", None]), **{name: make() for name, make in kinds.items()}}
            for at in range(rows)]
    right = [dict(row) for row in left if chance.random() < .9]
    for row in right:
        if chance.random() < .3:
            name = chance.choice(list(kinds))
            row[name] = kinds[name]()
    right += [dict(chance.choice(left)) for _ in range(rows // 10)]
    if chance.random() < .7:
        chance.shuffle(right)
    return pl.DataFrame(left, schema=schema), pl.DataFrame(right, schema={**schema, "id": pl.Float64 if
                                                                          chance.random() < .3 else pl.Int64})


STRATEGIES = [("key", ID), ("key", (("id", "id"), ("k", "k"))), ("group", ID), ("group", (("k", "k"),)),
              ("multiset", ()), ("occurrence", ID), ("occurrence", (("k", "k"),)), ("positional", ())]


@pytest.mark.parametrize("strategy, keys", STRATEGIES)
@pytest.mark.parametrize("seed", range(4))
def test_partition_equals_memory(store, monkeypatch, strategy, keys, seed):
    chance = random.Random(f"{strategy} {keys} {seed}")
    left, right = some_data(chance, (1, 30, 90, 150)[seed])
    config = v.MatchingConfig(strategy, keys)
    profile = chance.choice([STRICT, LOOSE])
    whole = v.match_records(handle(left), handle(right), config, None)
    if whole.matched:
        plain = v.compare_content(handle(left), handle(right), whole, None, profile)
        kept = v.compare_content(handle(left), handle(right), whole, None, profile, context=around(store))
        assert told(replace(plain, artifacts=kept.artifacts)) == told(kept)
    monkeypatch.setattr(matching, "BATCH_ROWS", chance.choice([7, 64]))
    monkeypatch.setattr(partitioning, "SAMPLE_ROWS", 5)
    for parts in (1, 8):
        found = v.match_records(handle(left), handle(right), config, None, context=around(store), partitions=parts)
        assert_same(whole, found)
        rows = {f"matching.{name}": data.row_count() for name, data in found.handles.items()
                if data.row_count() and (name, strategy) != ("pairs", "positional")}
        assert {ref.kind: ref.row_count for ref in found.artifacts} == rows
        assert v.matching_layer(found).artifacts == found.artifacts
    if whole.matched:
        with monkeypatch.context() as patch:  # nothing is held in memory
            patch.setattr(content, "_load", lambda *_: (_ for _ in ()).throw(v.ValidationError("resource_exhausted",
                                                                                               "")))
            for limit in (None, 20_000):
                layer = v.compare_content(handle(left), handle(right), found, None, profile,
                                          context=around(store, limit))
                assert told(layer) == told(kept) and differences(store, layer) == differences(store, kept)
    assert leftovers(store) == []


def test_a_small_budget_gives_the_same(store):
    rows = 20_000
    order = np.random.default_rng(1).permutation(rows)
    left = pl.DataFrame({"id": range(rows), "x": np.arange(rows) / 3, "t": [f"text {at % 1000}" for at in range(rows)]})
    right = left[order].with_columns(x=pl.when(pl.col("id") % 100 == 0).then(0.0).otherwise("x"))[:-500]
    config = v.MatchingConfig("key", ID)
    whole = v.match_records(handle(left), handle(right), config, None)
    layer = v.compare_content(handle(left), handle(right), whole, None, STRICT, context=around(store))
    small = 700_000  # the columns take several times as much
    assert code(lambda: v.match_records(handle(left), handle(right), config, None, context=v.ExecutionContext(
        budget=v.ResourceBudget(small)))) == "resource_exhausted"
    context = around(store, small)
    found = v.match_records(handle(left), handle(right), config, None, context=context)
    assert_same(whole, found)
    again = v.compare_content(handle(left), handle(right), found, None, STRICT, context=context)
    assert told(again) == told(layer) and differences(store, again) == differences(store, layer)
    assert len(differences(store, layer)) == layer.artifacts[0].row_count > 100
    assert v.analyze_key(handle(left), handle(right), ID, context=context) == v.analyze_key(handle(left), handle(right),
                                                                                            ID)
    for strategy, keys in (("multiset", ()), ("group", ID), ("occurrence", ID)):
        config = v.MatchingConfig(strategy, keys)
        assert_same(v.match_records(handle(left), handle(right), config, None),
                    v.match_records(handle(left), handle(right), config, None, context=context))


@pytest.mark.parametrize("strategy, keys", STRATEGIES[:-1])
def test_hash_collision_verified(store, monkeypatch, strategy, keys):
    """With every digest the same, only equal values are the same."""
    left, right = some_data(random.Random(5), 200)
    config = v.MatchingConfig(strategy, keys)
    whole = v.match_records(handle(left), handle(right), config, None)
    monkeypatch.setattr(partitioning, "_digest", lambda frame, *_: np.zeros(len(frame), dtype=np.uint64))
    assert_same(whole, v.match_records(handle(left), handle(right), config, None, context=around(store), partitions=8))


def test_skew_bounded(store):
    """One key with most of the rows."""
    rows = 150_000
    keys = ["same"] * (rows - 100) + [f"k{at}" for at in range(100)]
    left = pl.DataFrame({"id": keys, "x": [at % 7 for at in range(rows)]})
    right = pl.DataFrame({"id": keys[1:], "x": [at % 7 for at in range(1, rows)]})
    context = around(store, 3_000_000)
    for strategy, by in (("key", ID), ("group", ID), ("multiset", ())):
        config = v.MatchingConfig(strategy, by)
        found = v.match_records(handle(left), handle(right), config, None, context=context)
        assert_same(v.match_records(handle(left), handle(right), config, None), found)
        assert v.matching_layer(found).equivalence == "rejected"
    # the nth row of a key needs all of them: it is refused, and nothing says that it was done
    with pytest.raises(v.ValidationError, match="same key") as error:
        v.match_records(handle(left), handle(right), v.MatchingConfig("occurrence", ID), None, context=context)
    assert error.value.code == "resource_exhausted" and leftovers(store) == []


def test_parts_are_cut_again(store, monkeypatch):
    rows = 40_000
    left = pl.DataFrame({"id": range(rows), "x": range(rows)})
    cuts = []
    again = partitioning._cut_again
    monkeypatch.setattr(partitioning, "_cut_again", lambda *args: cuts.append(1) or again(*args))
    config = v.MatchingConfig("occurrence", ID)
    found = v.match_records(handle(left), handle(left[::-1]), config, None, context=around(store, 1_500_000),
                            partitions=2)
    assert cuts and found.matched == rows
    assert_same(v.match_records(handle(left), handle(left[::-1]), config, None), found)


def test_partitioned_position(store, tmp_path, monkeypatch):
    """The nth row goes with the nth, whatever the blocks of each file."""
    rows = 5000
    frame = pd.DataFrame({"a": np.arange(rows) % 13, "b": [f"t{at}" for at in range(rows)]})
    other = frame.assign(a=lambda data: data["a"].where(data.index % 50 != 0, 99)).iloc[:-7]
    for name, data, size in (("a", frame, 333), ("b", other, 1024)):
        data.to_parquet(tmp_path / f"{name}.parquet", row_group_size=size, index=False)
    config = v.MatchingConfig("positional")
    results = []
    for batch, limit in ((131_072, None), (100, 300_000), (977, 100_000)):
        monkeypatch.setattr(matching, "BATCH_ROWS", batch)
        left, right = (v.open_dataset(tmp_path / f"{name}.parquet") for name in "ab")
        context = around(store, limit)
        found = v.match_records(left, right, config, None, context=context)
        layer = v.compare_content(left, right, found, None, STRICT, context=context)
        results.append((found.matched, found.missing, told(layer), differences(store, layer)))
    assert results[0] == results[1] == results[2] and len(results[0][3]) == 100


def test_the_differences_one_by_one(store):
    left = {"id": ["A", "B", "C", "D"], "x": [1.0, 2.0, None, NAN], "t": ["a", "b", "c", "d"], "day": [dt.date(2020, 1,
                                                                                                               1)] * 4}
    right = {"id": ["D", "C", "B", "A"], "x": [NAN, 3.0, 2.25, 1.0], "t": ["d", "C", "x", "a"], "day": [dt.date(2020, 1,
                                                                                                                1)] * 4}
    context = around(store)
    found = v.match_records(handle(left), handle(right), v.MatchingConfig("key", ID), None, context=context)
    layer = v.compare_content(handle(left), handle(right), found, None, LOOSE, context=context)
    ref, = layer.artifacts
    assert (ref.kind, ref.row_count) == ("content.differences", 4)
    assert [dict(row) for row in store.query(ref).rows] == [
        {"column": "x", "reference_row": 1, "working_row": 2, "status": "accepted", "reference": "2.0",
         "working": "2.25",
         "delta": .25, "key.id": "B"},
        {"column": "x", "reference_row": 2, "working_row": 1, "status": "rejected", "reference": None, "working": "3.0",
         "delta": None, "key.id": "C"},
        {"column": "t", "reference_row": 1, "working_row": 2, "status": "rejected", "reference": "b", "working": "x",
         "delta": None, "key.id": "B"},
        {"column": "t", "reference_row": 2, "working_row": 1, "status": "accepted", "reference": "c", "working": "C",
         "delta": None, "key.id": "C"}]
    assert store.query(ref, filters=[{"column": "status", "operator": "==", "value": "rejected"}]).total == 2
    same = v.compare_content(handle(left), handle(left), v.match_records(
        handle(left), handle(left), v.MatchingConfig("key", ID), None), None, STRICT, context=context)
    assert same.artifacts == () and same.equivalence == "exact"


@pytest.mark.parametrize("by_blocks", [False, True])
def test_lists_and_categories(store, monkeypatch, by_blocks):
    left = pl.DataFrame({"id": range(40), "l": [[at, None] for at in range(40)], "c": pl.Series(
        ["a", "b"] * 20, dtype=pl.Categorical), "s": [{"a": at, "b": "x"} for at in range(40)]})
    changed = pl.when(pl.col("id") == 5).then(pl.lit("z")).otherwise(pl.col("c").cast(pl.String))
    right = left[::-1].with_columns(l=pl.when(pl.col("id") == 3).then(None).otherwise("l"),
                                    c=changed)
    found = v.match_records(handle(left), handle(right), v.MatchingConfig("key", ID), None)
    if by_blocks:
        monkeypatch.setattr(content, "_load", lambda *_: (_ for _ in ()).throw(v.ValidationError("resource_exhausted",
                                                                                                 "")))
        monkeypatch.setattr(matching, "BATCH_ROWS", 9)
    layer = v.compare_content(handle(left), handle(right), found, None, STRICT, context=around(store))
    assert [row[:6] for row in differences(store, layer)] == [
        ("l", 3, 36, "rejected", "[3, null]", None), ("c", 5, 34, "rejected", "b", "z")]
    assert layer.coverage == "full"


def test_a_column_that_fails_further_down_leaves_nothing(store, monkeypatch):
    """Its first blocks were already compared when a value cannot be read: none of them is told."""
    rows = 3000
    left = pl.DataFrame({"id": range(rows), "x": [1.0] * rows, "y": [1.0] * rows})
    right = left.with_columns(x=pl.lit(2.0))
    found = v.match_records(handle(left), handle(right), v.MatchingConfig("key", ID), None)
    monkeypatch.setattr(content, "_load", lambda *_: (_ for _ in ()).throw(v.ValidationError("resource_exhausted", "")))
    monkeypatch.setattr(matching, "BATCH_ROWS", 100)
    real, calls = content._compare, []

    def compare(*args):
        calls.append(1)
        if len(calls) == 5:
            raise v.ValidationError("unsupported_capability", "no")
        return real(*args)
    monkeypatch.setattr(content, "_compare", compare)
    layer = v.compare_content(handle(left), handle(right), found, None, STRICT, context=around(store))
    values = {metric.id: metric.value for metric in layer.metrics if metric.scope.column is None}
    assert (layer.coverage, layer.equivalence, layer.covered, layer.artifacts) == ("partial", "undetermined", ("y",),
                                                                                   ())
    assert values["content.rows.rejected"] == values["content.rejected"] == 0


def test_without_room_for_the_details_they_are_still_counted(store, monkeypatch):
    left = {"id": range(5000), "x": [1.0] * 5000}
    right = {"id": range(1, 5001), "x": [2.0] * 5000}
    config = v.MatchingConfig("key", ID)
    whole = v.match_records(handle(left), handle(right), config, None)
    layer = v.compare_content(handle(left), handle(right), whole, None, STRICT)
    context = around(store, disk=100)
    found = v.match_records(handle(left), handle(right), config, None, context=context)
    assert (found.matched, found.missing, table(found.handles["missing"])) == (4999, 1, [(0, 0)])
    assert {ref.detail_state for ref in found.artifacts} == {"omitted"}
    lost = v.compare_content(handle(left), handle(right), found, None, STRICT, context=context)
    ref, = lost.artifacts
    assert (ref.detail_state, ref.row_count, lost.equivalence, lost.coverage) == ("omitted", 4999, "rejected", "full")
    assert lost.metrics == layer.metrics and "details_omitted" in [item.code for item in lost.diagnostics]
    assert store.used_bytes == 0 and leftovers(store) == []
    # by parts there is no other place for the work
    assert code(lambda: v.match_records(handle(left), handle(right), config, None, context=context, partitions=4)) \
        == "resource_exhausted"
    assert store.used_bytes == 0 and leftovers(store) == []


@pytest.mark.parametrize("disk", [130_000, 170_000, 210_000, 260_000])
def test_no_room_in_the_middle_of_the_work(store, monkeypatch, disk):
    """By blocks, whatever the moment: it is refused or its numbers are right, and nothing is left behind."""
    rows = 4000
    left = pl.DataFrame({"id": range(rows), "x": np.random.default_rng(1).random(rows)})
    right = left[::-1].with_columns(x=pl.col("x") + 1)
    found = v.match_records(handle(left), handle(right), v.MatchingConfig("key", ID), None)
    right_one = v.compare_content(handle(left), handle(right), found, None, STRICT)
    monkeypatch.setattr(content, "_load", lambda *_: (_ for _ in ()).throw(v.ValidationError("resource_exhausted", "")))
    try:
        layer = v.compare_content(handle(left), handle(right), found, None, STRICT, context=around(store, disk=disk))
    except v.ValidationError as exc:
        assert exc.code == "resource_exhausted"
    else:
        assert layer.metrics == right_one.metrics and layer.artifacts[0].row_count == rows
    assert leftovers(store) == []
    assert store.used_bytes == sum(path.stat().st_size for path in store._root.rglob("*.parquet"))


def test_it_can_be_cancelled_at_any_moment(store):
    left, right = some_data(random.Random(3), 300)
    config = v.MatchingConfig("key", ID)
    before = store.write_batches("x", [pl.DataFrame({"a": [1]})], run_id="other")
    asked, ends = 0, 0
    for stop in range(0, 400, 19):
        calls = []
        context = around(store, 60_000, cancel_token=v.CancelToken(lambda: calls.append(1) or len(calls) > stop))
        try:
            found = v.match_records(handle(left), handle(right), config, None, context=context, partitions=3)
            v.compare_content(handle(left), handle(right), found, None, STRICT, context=context)
            ends += 1
        except v.ValidationError as exc:
            assert exc.code == "cancelled"
            asked += 1
        assert leftovers(store) == []
    assert asked > 5 and ends and store.query(before).total == 1


def test_a_matching_of_other_data_by_blocks(store, monkeypatch):
    left = {"id": range(50), "x": [1.0] * 50}
    found = v.match_records(handle(left), handle(left), v.MatchingConfig("key", ID), None)
    monkeypatch.setattr(content, "_load", lambda *_: (_ for _ in ()).throw(v.ValidationError("resource_exhausted", "")))
    short = {"id": range(20), "x": [1.0] * 20}
    for one, other in ((left, short), (short, left)):
        assert code(lambda: v.compare_content(handle(one), handle(other), found, None, STRICT, context=around(store))) \
            == "invalid_spec"
    assert code(lambda: v.compare_content(handle(left), handle(left), replace(found, matched=49, missing=1, extra=1),
                                          None,
                                          STRICT, context=around(store))) == "invalid_spec"
    assert leftovers(store) == []


def test_partition_pairs(store):
    left = {"id": [1, 2, 3, None, 2], "x": [1] * 5}
    right = {"id": [2.0, 3.0, 9.0, NAN], "x": [1] * 4}
    seen = [[], []]
    for pair in v.partition_pairs(handle(left), handle(right), ID, around(store), partitions=4):
        frames = [[row for frame in part.frames() for row in frame.rows()] for part in pair.sides]
        assert [len(rows) for rows in frames] == [pair.reference.rows, pair.working.rows]
        for all_rows, rows in zip(seen, frames):
            assert not {row[:-1] for row in rows} & {row[:-1] for row in all_rows}  # each key is in one part
            all_rows += rows
    assert sorted(row[-1] for row in seen[0]) == [0, 1, 2, 4] and sorted(row[-1] for row in seen[1]) == [0, 1, 2]
    assert leftovers(store) == []
    pairs = v.partition_pairs(handle(left), handle(right), ID, around(store), partitions=4)
    next(pairs)
    pairs.close()  # who does not want the rest leaves nothing either
    assert leftovers(store) == [] and store.used_bytes == 0
    assert code(lambda: next(v.partition_pairs(handle(left), handle(right), ID,
                                               v.ExecutionContext()))) == "invalid_spec"
    for parts in (0, True, "2"):
        assert code(lambda: v.match_records(handle(left), handle(left), v.MatchingConfig("key", ID), None,
                                            context=around(store), partitions=parts)) == "invalid_spec"
    assert code(lambda: v.match_records(handle(left), handle(left), v.MatchingConfig("key", ID), None,
                                        partitions=2)) == "invalid_spec"


def test_nothing_to_compare(store):
    none = pl.DataFrame({"id": pl.Series([], dtype=pl.Int64), "x": pl.Series([], dtype=pl.Float64)})
    some = pl.DataFrame({"id": [1, 2], "x": [1.0, 2.0]})
    for strategy, keys in STRATEGIES[:1] + STRATEGIES[2:]:
        if keys == (("k", "k"),):
            continue
        for left, right in ((none, none), (none, some), (some, none), (some, some.with_columns(id=pl.col("id") + 5))):
            config = v.MatchingConfig(strategy, keys)
            whole = v.match_records(handle(left), handle(right), config, None)
            for parts in (1, 5):
                assert_same(whole, v.match_records(handle(left), handle(right), config, None, context=around(store),
                                                   partitions=parts))


def test_group_sums(store):
    left = {"id": ["A", "A", "B"], "x": [1.5, None, 2.0], "n": [1, 2, 3], "t": ["a", "b", "c"]}
    right = {"id": ["A", "C"], "x": [1.0, 4.0], "n": [5, 6], "t": ["a", "b"]}
    for context, parts in ((None, None), (around(store), 3)):
        found = v.match_records(handle(left), handle(right), v.MatchingConfig("group", ID), None, context=context,
                                partitions=parts)
        assert [column.id for column in found.handles["group_sums"].schema()] == [
            "key.id", "reference.x", "working.x", "reference.n", "working.n"]
        assert table(found.handles["group_sums"]) == [("A", 1.5, 1.0, 3, 5), ("B", 2, None, 3, None), ("C", None, 4,
                                                                                                       None, 6)]


@pytest.mark.parametrize("engine", ["pandas", "polars"])
def test_profile_batches(engine, monkeypatch, tmp_path):
    """What adds up is the same whatever the blocks; what needs all the values at once is told when it does not fit."""
    chance = np.random.default_rng(4)
    frame = pd.DataFrame({"x": chance.normal(1e6, 1, 5000), "n": chance.integers(-9, 9, 5000),
                          "t": chance.random(5000).astype(str)})
    data = v.open_dataset(frame if engine == "pandas" else pl.from_pandas(frame))
    whole = v.profile_dataset(data)
    frame.to_parquet(tmp_path / "a.parquet", row_group_size=700)
    monkeypatch.setattr("databroom.validation.profiling.BATCH_ROWS", 333)
    by_blocks = v.profile_dataset(v.open_dataset(tmp_path / "a.parquet"))
    small = v.profile_dataset(data, context=v.ExecutionContext(budget=v.ResourceBudget(20_000)))
    found = [{(one.id, one.scope.column): one for one in layer.metrics} for layer in (whole, by_blocks, small)]
    for name in ("count", "sum", "min", "max", "mean", "std", "nulls"):
        key = (f"profile.{name}", "x")
        if key in found[0]:
            assert found[0][key].value == found[1][key].value == found[2][key].value, name
    assert math.isclose(found[0]["profile.std", "x"].value, frame["x"].std(), rel_tol=1e-9)
    assert whole.coverage == by_blocks.coverage == "full" and small.coverage == "partial"
    lost = found[2]["profile.median", "x"]
    assert (lost.value, lost.exactness) == (None, "not_evaluated") and small.covered == ("x", "n", "t")


def test_a_file_larger_than_its_budget(store, tmp_path):
    """From end to end with files: read in place, and never whole in memory."""
    rows = 120_000
    chance = np.random.default_rng(2)
    left = pl.DataFrame({"id": chance.permutation(rows), "t": [f"text number {at}" for at in range(rows)],
                         "x": chance.random(rows)})
    right = left.sample(fraction=1, shuffle=True,
                        seed=1).with_columns(x=pl.when(pl.col("id") < 50).then(9.0).otherwise("x"))
    for name, data in (("a", left), ("b", right)):
        pq.write_table(data.to_arrow(), tmp_path / f"{name}.parquet", row_group_size=20_000)
    one, other = (v.open_dataset(tmp_path / f"{name}.parquet") for name in "ab")
    context = around(store, 4_000_000)
    found = v.match_records(one, other, v.MatchingConfig("key", ID), None, context=context)
    layer = v.compare_content(one, other, found, None, STRICT, context=context)
    assert (found.matched, layer.equivalence, layer.coverage) == (rows, "rejected", "full")
    page = store.query(layer.artifacts[0], order=[{"column": "key.id"}])
    assert page.total == 50 and [row["key.id"] for row in page.rows] == list(range(50))
    assert all(row["working"] == "9.0" for row in page.rows)


def test_the_store_says_what_it_is_for():
    assert set(v.FILTER_OPERATORS) > set(v.OPERATORS) and artifacts.DEFAULT_PAGE_ROWS == 200
