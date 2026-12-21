"""States of a history: shared memory, the optional limit, Broom.at and Broom.rewind."""

import numpy as np
import pandas as pd
import polars as pl
import pytest

from databroom.core import engine as eng
from databroom.core.broom import Broom
from databroom.core.memory import frame_buffers

ENGINES = ["pandas", "polars"]
PANDAS_SHARES = int(pd.__version__.split(".")[0]) >= 3
ROWS = 20_000
MB = 1024 * 1024


def _data(rows=ROWS):
    rng = np.random.default_rng(0)
    return pd.DataFrame({"id": np.arange(rows, dtype=np.int64), "a": rng.random(rows), "b": rng.random(rows),
                         "city": rng.choice(["Cali", "Bogotá", "Pasto"], rows)})


def _engine(df, engine):
    return pl.from_pandas(df) if engine == "polars" else df.copy()


def _plain(df):
    return eng.to_pandas(df).reset_index(drop=True)


def _same(left, right):
    pd.testing.assert_frame_equal(_plain(left), _plain(right))


def _history(engine, limit=None):
    """Six steps that keep, change, sort, drop and add data, and the state expected after each one."""
    broom = Broom(_engine(_data(), engine))
    if limit is not None:
        broom.limit_states(limit)
    states = [broom.get_df()]
    for name, kwargs in [
        ("rename_columns", {"mapping": {"a": "x"}}),
        ("sort_rows", {"by": ["x"]}),
        ("filter_rows", {"where": "x > 0.1"}),
        ("remove_n_rows", {"n": 10}),
        ("sort_rows", {"by": ["b"]}),
        ("transform_text", {"columns": ["city"], "steps": ["upper"]}),
    ]:
        broom.apply(name, **kwargs)
        states.append(broom.get_df())
    return broom, states


def _kept(broom):
    return [state is not None for state in broom.pipeline.df_snapshots]


@pytest.mark.parametrize("engine", ENGINES)
class TestLimit:
    def test_without_a_limit_every_state_is_kept(self, engine):
        assert all(_kept(_history(engine)[0]))

    def test_oldest_states_go_first_and_the_ends_stay(self, engine):
        kept = _kept(_history(engine, limit=1.0)[0])
        assert kept[0] and kept[-1] and not all(kept)
        released = [i for i, value in enumerate(kept) if not value]
        costly = [i for i in range(1, len(kept) - 1) if kept[i] and i < max(released)]
        # an older state may stay only when it takes no memory of its own (the rename)
        assert costly in ([], [1])

    def test_going_back_gives_the_same_data_with_and_without_limit(self, engine):
        for limit in (None, 0, 1.0):
            broom, states = _history(engine, limit)
            for count in range(len(states) - 1, -1, -1):
                _same(broom.get_df(), states[count])
                assert len(broom.get_history()) == count
                if count:
                    broom.step_back()
            assert not broom.can_step_back()

    def test_a_limit_can_be_set_and_removed_later(self, engine):
        broom, states = _history(engine)
        broom.limit_states(0)
        assert not all(_kept(broom))
        broom.limit_states(None).apply("remove_n_rows", n=1)
        assert _kept(broom)[-2:] == [True, True]
        _same(broom.at(3).get_df(), states[3])

    def test_states_that_share_everything_cost_nothing(self, engine):
        if engine == "pandas" and not PANDAS_SHARES:
            pytest.skip("pandas < 3 copies whole tables")
        broom = Broom(_engine(_data(), engine)).limit_states(0)
        for i in range(5):
            broom.apply("rename_columns", mapping={"a" if i == 0 else f"a{i - 1}": f"a{i}"})
        assert all(_kept(broom))


@pytest.mark.parametrize("engine", ENGINES)
class TestAtAndRewind:
    def test_at_is_independent_of_the_original(self, engine):
        broom, states = _history(engine, 0)
        for count, expected in enumerate(states):
            other = broom.at(count)
            _same(other.get_df(), expected)
            assert [r["function"] for r in other.get_history()] == [r["function"] for r in broom.get_history()][:count]
        other = broom.at(2).apply("drop_columns", columns=["b"])
        other.add_dataset("extra", _engine(_data(3), engine))
        assert len(broom.get_history()) == 6 and "b" in eng.columns(broom.get_df())
        assert broom.datasets == {}
        _same(broom.get_df(), states[-1])

    def test_rewind_then_go_on(self, engine):
        broom, states = _history(engine, 0)
        broom.rewind(2)
        _same(broom.get_df(), states[2])
        broom.apply("filter_rows", where="x > 0.1")
        _same(broom.get_df(), states[3])
        assert broom.rewind(3) is broom and len(broom.get_history()) == 3
        _same(broom.rewind(0).get_df(), states[0])

    @pytest.mark.parametrize("count", [-1, 7, 1.0, "2"])
    def test_invalid_positions(self, engine, count):
        broom, states = _history(engine)
        with pytest.raises(ValueError, match="between 0 and 6"):
            broom.at(count)
        with pytest.raises(ValueError):
            broom.rewind(count)
        _same(broom.get_df(), states[-1])

    def test_a_dataset_replaced_later_does_not_change_the_past(self, engine):
        broom = Broom(_engine(pd.DataFrame({"k": [1, 2, 3], "v": [1.0, 2.0, 3.0]}), engine)).limit_states(0)
        broom.add_dataset("names", _engine(pd.DataFrame({"k": [1, 2, 3], "name": ["a", "b", "c"]}), engine))
        broom.apply("join", other="names", on=["k"])
        first = broom.get_df()
        broom.add_dataset("names", _engine(pd.DataFrame({"k": [1, 2, 3], "other": [7, 8, 9]}), engine))
        broom.apply("join", other="names", on=["k"])
        broom.apply("sort_rows", by=["v"], descending=True)
        broom.apply("drop_columns", columns=["v"])
        assert _kept(broom)[1:4] == [False] * 3
        _same(broom.at(1).get_df(), first)
        assert eng.columns(broom.at(2).get_df()) == ["k", "v", "name", "other"]

    def test_results_stored_as_datasets(self, engine):
        broom = Broom(_engine(_data(50), engine)).limit_states(0)
        broom.apply("sort_rows", by=["a"])
        broom.apply("aggregate", group_by=["city"], aggs=[{"func": "size"}], output="totals")
        broom.apply("sort_rows", by=["b"])
        assert list(broom.at(2).datasets) == ["totals"] and broom.at(1).datasets == {}
        _same(broom.at(2).get_df(), broom.at(1).get_df())
        broom.rewind(1)
        assert broom.datasets == {}


def test_data_changed_outside_the_pipeline_is_reported():
    broom = Broom(pd.DataFrame({"a": [3, 1, 2]})).limit_states(0)
    broom.apply("sort_rows", by=["a"])
    broom.get_df()["new"] = 1  # not a step: it cannot be repeated
    broom.apply("sort_rows", by=["a"], descending=True)
    broom.apply("remove_n_rows", n=1)
    with pytest.raises(ValueError, match=r"Step 2 \(sort_rows\) no longer gives"):
        broom.at(2)
    assert len(broom.get_history()) == 3


@pytest.mark.parametrize("limit", [-1, True, "1"])
def test_invalid_limits(limit):
    with pytest.raises(ValueError, match="limit must be"):
        Broom(pd.DataFrame({"a": [1]})).pipeline.limit_states(limit)


class TestBuffers:
    def test_total_is_the_size_of_the_data(self):
        numbers = pd.DataFrame({"a": np.arange(1000, dtype=np.int64), "b": np.random.rand(1000)})
        assert sum(frame_buffers(numbers).values()) == 16_000
        assert 16_000 <= sum(frame_buffers(pl.from_pandas(numbers)).values()) < 17_000

    @pytest.mark.parametrize("engine", ENGINES)
    def test_every_type_is_counted(self, engine):
        df = pd.DataFrame({
            "t": ["x" * 40] * 100, "d": pd.date_range("2024", periods=100),
            "z": pd.date_range("2024", periods=100, tz="UTC"),
            "c": pd.Categorical(["a", "b"] * 50), "n": pd.array([1, None] * 50, dtype="Int64"), "f": [True, False] * 50,
            "s": pd.to_timedelta(range(100), unit="s"),
        })
        for name in df:
            assert sum(frame_buffers(_engine(df[[name]], engine)).values()) > 0, name
        mixed = pd.DataFrame({"m": [1, "a" * 500, None] * 100})
        assert sum(frame_buffers(mixed).values()) > 100 * 500

    def test_a_copy_shares_its_memory(self):
        df = _data()
        assert (frame_buffers(eng.copy_df(df)).keys() == frame_buffers(df).keys()) is PANDAS_SHARES
        table = pl.from_pandas(df).with_columns(c=pl.col("city").cast(pl.Categorical), l=pl.concat_list("a", "b"))
        assert frame_buffers(table.clone()).keys() == frame_buffers(table).keys()


def test_columns_in_several_chunks_are_not_taken_for_shared():
    """Exporting them together makes a temporary copy, whose address is used again for the next column."""
    part = pl.from_pandas(_data())
    table = pl.concat([part, part], rechunk=False)
    assert table.n_chunks() == 2
    assert sum(frame_buffers(table).values()) == sum(frame_buffers(part).values())  # twice the same memory
    other = pl.concat([part.sort("a"), part.sort("b")], rechunk=False)
    assert not frame_buffers(table).keys() & frame_buffers(other).keys()
    assert sum(frame_buffers(other).values()) >= 2 * 3 * 8 * ROWS  # three numeric columns, twice


def test_generated_scripts_use_plain_pandas_copies():
    from databroom.core.backends import pandas_ops
    from databroom.core.backends.pandas import groups, table
    from databroom.generators.emitters.inline import collect

    functions = [f for module in (table, groups, pandas_ops) for f in vars(module).values()
                 if callable(f) and getattr(f, "__module__", "") == module.__name__]
    for function in functions:
        source = collect([function])
        assert "copy_df" not in source and "is_polars" not in source, function.__name__
    assert "result = df.copy()" in collect([table.cast_types])


def test_copies_are_independent():
    df = _data(5)
    copy = eng.copy_df(df)
    copy["a"] = 0.0
    copy.iloc[0, 0] = 99
    copy.columns = ["w", "x", "y", "z"]
    assert list(df.columns) == ["id", "a", "b", "city"] and df["id"].iloc[0] == 0 and df["a"].iloc[0] != 0.0
