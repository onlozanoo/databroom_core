"""What the independent review of the engine found (stage V06): each fault, as it was seen."""

import os

import numpy as np
import polars as pl
import pytest

import databroom.validation as v
from databroom.validation import adapters, execution
from tests.validation.test_execution import REFERENCE, WORKING, Counted, codes, layer, many, opened, spec_of

SCHEMA = ("structure", "types")


def written(tmp_path, data=REFERENCE, name="ref.parquet"):
    pl.DataFrame(data).write_parquet(tmp_path / name)
    return tmp_path / name


def refused(work, code="missing_state"):
    with pytest.raises(v.ValidationError) as error:
        work()
    assert error.value.code == code


@pytest.mark.parametrize("more", [{"mode": "quick"}, {"mode": "quick", "layers": SCHEMA}, {"layers": SCHEMA}])
@pytest.mark.parametrize("kind", ["parquet", "csv", "csv by blocks"])
def test_a_file_that_is_not_the_one_opened_is_not_certified(tmp_path, kind, more):
    context = v.ExecutionContext(artifact_store=v.ArtifactStore(tmp_path / "store"), run_id="r1")
    for change in ("other", "gone"):
        path = tmp_path / f"{change}.{kind[:3]}"
        write = pl.DataFrame.write_parquet if kind == "parquet" else pl.DataFrame.write_csv
        write(pl.DataFrame(REFERENCE), path)
        handle = v.open_dataset(path, engine="polars", context=context if kind == "csv by blocks" else None,
                                read_options={"file_type": "parquet"} if kind == "parquet" else None)
        given = v.Revisions("known", None)
        assert v.validate(handle, opened(REFERENCE), spec_of(**more), revisions=given).execution == "completed"
        if change == "gone":
            path.unlink()
        else:
            write(pl.DataFrame({"id": ["A", "B"], "z": [1, 2]}), path)
        refused(lambda: v.validate(handle, opened(REFERENCE), spec_of(**more), revisions=given))


def test_a_sample_notices_that_its_file_changed(tmp_path):
    path = written(tmp_path, many())
    handle = v.open_dataset(path)
    some = adapters.RowsDataset(handle, np.arange(3))
    batches = some.iter_batches(None, 10)
    next(batches)
    os.utime(path, (1, 1))
    refused(lambda: list(batches))


def test_folders_that_go_away_while_the_store_looks(tmp_path, monkeypatch):
    """Another program evicts in the same folder."""
    store = v.ArtifactStore(tmp_path)
    for run_id in ("a", "b"):
        store.write_batches("some.rows", [pl.DataFrame({"x": [1]})], run_id=run_id)
    scandir, gone = os.scandir, []

    def vanishing(path="."):
        if os.path.basename(os.fspath(path)) != "cache" and "cache" in os.fspath(path):
            gone.append(path)
            raise FileNotFoundError(path)
        return scandir(path)
    monkeypatch.setattr(os, "scandir", vanishing)
    assert list(store._files()) == [] and gone
    result = v.validate(opened(REFERENCE), opened(WORKING), spec_of(),
                        context=v.ExecutionContext(artifact_store=store, run_id="r1"))
    assert result.execution == "completed"


def test_a_run_does_not_look_at_the_details_of_others(tmp_path, monkeypatch):
    store = v.ArtifactStore(tmp_path)

    def never():
        raise AssertionError("the whole store was listed")
    monkeypatch.setattr(store, "_files", never)
    context = v.ExecutionContext(artifact_store=store, run_id="r1")
    assert v.validate(opened(REFERENCE), opened(WORKING), spec_of(), context=context).execution == "completed"
    assert v.validate(opened(REFERENCE), opened({"x": [1]}), spec_of(), context=context).execution == "error"


@pytest.mark.parametrize("error", [MemoryError("mine"), RuntimeError("mine"), KeyboardInterrupt(),
                                   v.ValidationError("unsupported_capability", "mine"),
                                   v.ValidationError("resource_exhausted", "mine")])
def test_what_who_asks_raises_goes_through(tmp_path, error):
    """At any moment, from any of its functions, and without leaving details that no result has."""
    store = v.ArtifactStore(tmp_path)
    kept = store.write_batches("some.rows", [pl.DataFrame({"x": [1]})], run_id="r1")
    used = store.used_bytes
    total = []
    v.validate(opened(REFERENCE), opened(WORKING), spec_of(), context=v.ExecutionContext(progress=total.append))
    for at in range(len(total)):
        for by_token in (False, True):
            seen = []

            def told(event):
                seen.append(event)
                if len(seen) == at + 1 and not by_token:
                    raise error

            def ask():
                if by_token and len(seen) > at:
                    raise error
                return False
            context = v.ExecutionContext(artifact_store=store, run_id="r1", progress=told,
                                         cancel_token=v.CancelToken(ask))
            if by_token and at >= len(total) - 1:
                continue  # nobody asks after the end
            try:
                result = v.validate(opened(REFERENCE), opened(WORKING), spec_of(), context=context)
            except BaseException as exc:
                assert exc is error
                assert store.used_bytes == used and store.refresh(kept) == kept
            else:  # nobody asked again before the end
                assert by_token and at >= len(total) - 3 and result.execution == "completed"
                store.evict()
                kept = store.write_batches("some.rows", [pl.DataFrame({"x": [1]})], run_id="r1")
    assert execution._working.acquire(blocking=False)
    execution._working.release()


def test_a_run_inside_another_keeps_its_details(tmp_path):
    """Both with the same id, and the outer one is cancelled."""
    store = v.ArtifactStore(tmp_path)
    inner, seen = [], []

    def told(event):
        seen.append(event)
        if event["phase"] == "reading" and event["layer"] == "matching" and not inner:
            inner.append(v.validate(opened(REFERENCE), opened(WORKING), spec_of(), context=v.ExecutionContext(
                artifact_store=store, run_id="r1")))
    outer = v.validate(opened(REFERENCE), opened(WORKING), spec_of(), context=v.ExecutionContext(
        artifact_store=store, run_id="r1", progress=told, cancel_token=v.CancelToken(lambda: bool(inner))))
    assert outer.execution == "cancelled" and inner[0].execution == "completed"
    refs = [ref for one in inner[0].layers for ref in one.artifacts]
    assert len(refs) == 4 and [store.refresh(ref) for ref in refs] == refs


def test_what_fails_before_the_layers(tmp_path, monkeypatch):
    path = written(tmp_path)

    def denied(*_):
        raise PermissionError("denied")
    with monkeypatch.context() as patch:
        patch.setattr(adapters, "file_sha256", denied)
        refused(lambda: v.validate(v.open_dataset(path), opened(WORKING), spec_of()))

    def no_memory(*_):
        raise MemoryError
    with monkeypatch.context() as patch:
        patch.setattr(execution, "memory_needed", no_memory)
        result = v.validate(opened(REFERENCE), opened(REFERENCE), spec_of())
        assert result.equivalence == "exact" and "not_estimated" in codes(result)


@pytest.mark.parametrize("mode", ["quick", "full"])
def test_a_number_of_rows_of_numpy(mode):
    class Odd(Counted):
        def row_count(self):
            return np.int64(self._handle.row_count())
    result = v.validate(Odd(opened(REFERENCE)), Odd(opened(REFERENCE)), spec_of(mode=mode))
    assert result.execution == "completed" and layer(result, "structure").equivalence == "exact"


def test_a_sample_that_was_not_used_is_told():
    data = opened(REFERENCE)
    sample = v.SampleConfig(1, "first")
    found = [v.validate(data, data, spec_of(matching, sample_config=sample, **more)).provenance["sample"]["layers"]
             for matching, more in ((v.MatchingConfig("multiset"), {"layers": ("matching", "content")}),
                                    (v.MatchingConfig("multiset"), {}), (v.MatchingConfig("positional"), {}),
                                    (v.MatchingConfig("positional"), {"mode": "quick"}))]
    assert [list(one) for one in found] == [[], ["profile"], ["profile", "content"], []]


@pytest.mark.parametrize("limits", [5, "x", None, [], {"memory_mb": "1"}, {"disk_mb": -1}, {"memory_mb": True}])
def test_what_is_not_a_limit_is_refused(limits):
    refused(lambda: v.budget_from_limits(limits), "invalid_spec")
