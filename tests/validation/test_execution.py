"""The engine that runs the layers together: what is planned, what is told and what happens when something fails."""

import datetime as dt
import json
import threading
from dataclasses import replace

import numpy as np
import pandas as pd
import polars as pl
import pytest

import databroom.validation as v
from databroom.validation import execution, profiling
from databroom.workflow.limits import RunLimits

GB = 1024 ** 3
REFERENCE = {"id": ["A", "B", "C"], "date": [dt.date(2026, 1, 31), dt.date(2026, 2, 28), dt.date(2026, 3, 31)],
             "lgd": [0.45, 0.38, 0.60]}
WORKING = {"id": ["C", "A", "D"], "date": [dt.date(2026, 3, 31), dt.date(2026, 1, 31), dt.date(2026, 3, 31)],
           "lgd": [0.60, 0.45005, 0.20]}
KEY = v.MatchingConfig("key", (("id", "id"),))


def opened(data, engine="polars"):
    return v.open_dataset(pl.DataFrame(data) if engine == "polars" else pd.DataFrame(data))


def spec_of(matching=KEY, profile=None, mapping=None, reference=None, working=None, **more):
    profile = profile or v.ValidationProfile("strict")
    binding = v.ValidationBinding("main", working=working or v.StateRef("lgd"),
                                  reference=reference or v.StateRef("sas"), profile_id=profile.id, mapping=mapping,
                                  matching=matching)
    return v.ValidationSpec(binding, profile, **more)


def layer(result, name):
    return next(one for one in result.layers if one.layer_id == name)


def value(result, metric, column=None):
    found = [one.value for one in layer(result, metric.split(".")[0]).metrics
             if one.id == metric and one.scope.column == column]
    assert len(found) == 1, metric
    return found[0]


def codes(told):
    return [item.code for item in told.diagnostics]


class Counted:
    """A dataset that remembers what was read of it."""

    def __init__(self, handle, on_read=None):
        self._handle, self.reads, self._on_read = handle, [], on_read
        self.identities = 0
        self.engine, self.capabilities = handle.engine, handle.capabilities

    def schema(self):
        return self._handle.schema()

    def row_count(self):
        return self._handle.row_count()

    def identity(self):
        self.identities += 1
        return self._handle.identity()

    def iter_batches(self, columns, batch_rows):
        self.reads.append(tuple(columns or ()))
        if self._on_read is not None:
            self._on_read(columns)
        return self._handle.iter_batches(columns, batch_rows)


# ---------------------------------------------------------------------------
# Quick
# ---------------------------------------------------------------------------

def test_quick_no_heavy_work(monkeypatch):
    def never(*_, **__):
        raise AssertionError("heavy work")
    for name in ("match_records", "compare_content", "profile_dataset"):
        monkeypatch.setattr(execution, name, never)
    sides = [Counted(opened(data)) for data in (REFERENCE, WORKING)]
    result = v.validate(*sides, spec_of(mode="quick"))
    assert [side.reads for side in sides] == [[], []] and [side.identities for side in sides] == [0, 0]
    assert result.execution == "completed" and result.coverage == "partial"
    assert (layer(result, "structure").equivalence, layer(result, "types").equivalence) == ("exact", "exact")
    for name in ("profile", "matching", "content"):
        left = layer(result, name)
        assert left.coverage == "not_evaluated" and not left.excluded and codes(left) == ["quick_run"]
    assert (result.equivalence, result.acceptance) == ("undetermined", "undetermined")


def test_quick_run_that_only_wants_the_schema_is_whole():
    result = v.validate(opened(REFERENCE), opened(WORKING), spec_of(mode="quick", layers=("structure", "types")))
    assert (result.coverage, result.equivalence) == ("full", "undetermined")
    assert [one.layer_id for one in result.layers if one.excluded] == ["profile", "matching", "content"]


def test_quick_run_sees_a_different_schema():
    result = v.validate(opened(REFERENCE), opened({"id": ["A"], "other": [1]}), spec_of(mode="quick"))
    assert (result.equivalence, result.acceptance, result.coverage) == ("rejected", "rejected", "partial")


# ---------------------------------------------------------------------------
# Full
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("engines", [("polars", "polars"), ("pandas", "pandas"), ("polars", "pandas")])
def test_full_canonical(engines):
    tolerant = v.ValidationProfile("near", global_rule=v.ToleranceOverride(atol=0.0001))
    result = v.validate(opened(REFERENCE, engines[0]), opened(WORKING, engines[1]), spec_of(profile=tolerant))
    assert (result.execution, result.coverage, result.equivalence, result.acceptance) == (
        "completed", "full", "rejected", "rejected")
    assert [value(result, f"matching.{name}") for name in ("matched", "missing", "extra")] == [2, 1, 1]
    assert [value(result, f"content.{name}", "lgd") for name in ("exact", "accepted", "rejected")] == [1, 1, 0]
    assert layer(result, "content").equivalence == "accepted"
    assert v.load_result(json.loads(json.dumps(v.dump_result(result)))) == result


def test_full_all_supported():
    data = opened(REFERENCE)
    whole = v.validate(data, opened(REFERENCE, "pandas"), spec_of())
    assert (whole.coverage, whole.equivalence, whole.acceptance) == ("full", "exact", "passed")
    assert [one.layer_id for one in whole.layers] == list(v.LAYERS) and not any(one.excluded for one in whole.layers)
    some = v.validate(data, data, spec_of(layers=("structure", "profile")))
    left = {one.layer_id: codes(one) for one in some.layers if one.excluded}
    assert left == dict.fromkeys(("types", "matching", "content"), ["not_requested"])
    assert (some.coverage, some.equivalence) == ("full", "undetermined")  # nobody looked at the values


def test_content_alone_puts_the_rows_together():
    data = opened(REFERENCE)
    result = v.validate(data, data, spec_of(layers=("content",)))
    assert layer(result, "content").equivalence == "exact"
    assert layer(result, "matching").equivalence == "exact" and "needed_by_content" in codes(layer(result, "matching"))
    assert layer(result, "structure").excluded


def test_disjoint_still_profiles():
    other = opened({"code": [1, 2], "x": [0.5, 1.5]})
    result = v.validate(opened(REFERENCE), other, spec_of())
    assert result.execution == "error" and result.coverage == "partial"
    broken = layer(result, "matching")
    assert (broken.execution, broken.coverage, codes(broken)) == ("error", "not_evaluated", ["invalid_key"])
    assert (layer(result, "content").execution, codes(layer(result, "content"))) == ("pending", ["matching_failed"])
    assert layer(result, "types").excluded
    assert value(result, "profile.mean.extra", "x") == 1.0 and value(result, "profile.max.reference", "lgd") == 0.6
    assert result.equivalence == "rejected"  # the structure is


@pytest.mark.parametrize("matching", [v.MatchingConfig(), v.MatchingConfig("multiset"), v.MatchingConfig("positional")])
def test_disjoint_without_a_key_is_not_an_error(matching):
    result = v.validate(opened(REFERENCE), opened({"x": [1, 2, 3]}), spec_of(matching))
    assert (result.execution, result.coverage, result.equivalence) == ("completed", "full", "rejected")
    assert layer(result, "content").excluded


def test_a_wrong_mapping_is_refused_before_starting():
    with pytest.raises(v.ValidationError) as error:
        v.validate(opened(REFERENCE), opened(WORKING), spec_of(mapping=v.ColumnMap((("lgd", "nothing"),))))
    assert error.value.code == "invalid_mapping"


def test_a_failure_stays_in_its_layer(monkeypatch):
    def broken(*_, **__):
        raise RuntimeError("something nobody expected")
    monkeypatch.setattr(execution, "profile_dataset", broken)
    result = v.validate(opened(REFERENCE), opened(REFERENCE), spec_of())
    failed = layer(result, "profile")
    assert failed.execution == "error" and codes(failed) == ["unexpected_error"]
    assert "something nobody expected" in failed.diagnostics[0].message
    assert layer(result, "content").equivalence == "exact"
    assert (result.execution, result.coverage, result.equivalence) == ("error", "partial", "undetermined")


def test_rows_of_a_repeated_key_leave_it_partial():
    data = opened({"id": ["A", "A", "B"], "x": [1, 2, 3]})
    result = v.validate(data, data, spec_of())
    assert (result.execution, result.coverage, result.equivalence) == ("completed", "partial", "undetermined")


# ---------------------------------------------------------------------------
# Acceptance
# ---------------------------------------------------------------------------

def test_rules_of_a_part_do_not_pass_the_whole():
    rows = v.ValidationProfile("rows", acceptance_rules=(v.AcceptanceRule("structure.rows.delta", "==", 0),))
    data = opened({"id": ["A", "A"], "x": [1, 2]})
    result = v.validate(data, data, spec_of(profile=rows))  # the rule passes, and the key does not tell rows apart
    assert (result.coverage, result.acceptance) == ("partial", "undetermined")
    assert "not_certified" in codes(result)
    assert result.provenance["acceptance"]["outcomes"][0]["status"] == "passed"
    good = v.validate(opened(REFERENCE), opened(REFERENCE), spec_of(profile=rows))
    assert good.acceptance == "passed"


def test_a_profile_without_room_does_not_certify(monkeypatch):
    monkeypatch.setattr(profiling._Distinct, "table", lambda self: None)
    data = opened(REFERENCE)
    result = v.validate(data, data, spec_of())
    assert layer(result, "content").equivalence == "exact" and layer(result, "profile").coverage == "partial"
    assert (result.coverage, result.equivalence, result.acceptance) == ("partial", "undetermined", "undetermined")
    assert "only_profile_partial" in codes(result)
    without = v.validate(data, data, spec_of(layers=("structure", "types", "matching", "content")))
    assert (without.coverage, without.equivalence) == ("full", "exact")


# ---------------------------------------------------------------------------
# Resources
# ---------------------------------------------------------------------------

def many(rows=20_000, seed=1):
    order = np.random.default_rng(seed).permutation(rows)
    return {"id": order, "x": order * 0.5, "name": [f"n{number}" for number in order]}


def test_preflight_without_room_is_an_explicit_error():
    context = v.ExecutionContext(budget=v.ResourceBudget(memory_bytes=100_000))
    spec = spec_of(layers=("structure", "types", "matching", "content"))
    plan = v.plan_validation(opened(many()), opened(many(seed=2)), spec, context=context)
    assert "may_not_fit" in [item.code for item in plan.diagnostics]
    result = v.validate(opened(many()), opened(many(seed=2)), spec, context=context)
    assert codes(layer(result, "matching")) == ["resource_exhausted"]
    assert (result.execution, result.coverage, result.equivalence) == ("error", "partial", "undetermined")
    assert layer(result, "structure").equivalence == "exact"


def test_preflight_with_a_store_works_by_parts(tmp_path):
    context = v.ExecutionContext(budget=v.ResourceBudget(memory_bytes=400_000), run_id="r1",
                                 artifact_store=v.ArtifactStore(tmp_path))
    spec = spec_of(layers=("structure", "types", "matching", "content"))
    sides = opened(many()), opened(many(seed=2))
    plan = v.plan_validation(*sides, spec, context=context)
    step = next(step for step in plan.steps if step.layer_id == "matching")
    assert step.strategy == "by_parts" and plan.estimate["partitions"] > 1
    result = v.validate(*sides, spec, context=context)
    whole = v.validate(*sides, spec)
    assert (result.coverage, result.equivalence) == ("full", "exact") == (whole.coverage, whole.equivalence)
    assert [one.metrics for one in result.layers] == [one.metrics for one in whole.layers]


def test_the_memory_that_is_free_is_the_limit(monkeypatch):
    def budget(free, **given):
        monkeypatch.setattr(execution, "available_memory", lambda: free)
        found = v.plan_validation(opened(REFERENCE), opened(WORKING), spec_of(), context=v.ExecutionContext(
            budget=v.ResourceBudget(**given))).budget
        return found["memory_bytes"], found["from"]
    assert budget(8 * GB) == (4 * GB, "available")
    assert budget(8 * GB, memory_bytes=GB) == (GB, "given")
    assert budget(2 * GB, memory_bytes=4 * GB) == (2 * GB, "available")
    assert budget(1000) == (execution.LEAST_MEMORY, "available")
    assert budget(1000, memory_bytes=5000) == (5000, "given")  # who asks for so little gets it
    assert budget(None) == (execution.UNKNOWN_MEMORY, "default")


def test_the_limits_of_the_workflows_are_a_budget():
    mb = 1024 * 1024
    assert v.budget_from_limits(RunLimits(512, 2048)) == v.ResourceBudget(512 * mb, 2048 * mb)
    assert v.budget_from_limits({"memory_mb": 100.5, "parallel": 2}) == v.ResourceBudget(int(100.5 * mb), None)
    assert v.budget_from_limits(RunLimits()) == v.ResourceBudget()
    none = v.budget_from_limits({"memory_mb": 0, "disk_mb": 0})  # nothing may be kept: it still has to work
    assert none == v.ResourceBudget(execution.LEAST_MEMORY, 1)


def test_one_heavy_run_at_a_time():
    who, release, started = [], threading.Event(), threading.Event()

    def reading(_):
        who.append(threading.get_ident())
        started.set()
        release.wait(20)
    events, results = [], []
    first = threading.Thread(target=lambda: results.append(v.validate(
        Counted(opened(REFERENCE), reading), opened(REFERENCE), spec_of())))
    first.start()
    assert started.wait(20)
    waiting = threading.Event()

    def told(event):
        events.append(event["phase"])
        waiting.set()
    second = threading.Thread(target=lambda: results.append(v.validate(
        Counted(opened(REFERENCE), reading), opened(REFERENCE), spec_of(), context=v.ExecutionContext(progress=told))))
    second.start()
    assert waiting.wait(20) and events == ["waiting"]
    quick = v.validate(opened(REFERENCE), opened(REFERENCE), spec_of(mode="quick"))  # does not wait
    given_up = v.validate(opened(REFERENCE), opened(REFERENCE), spec_of(),
                          context=v.ExecutionContext(cancel_token=v.CancelToken(lambda: True)))
    release.set()
    first.join(30)
    second.join(30)
    assert quick.execution == "completed" and given_up.execution == "cancelled"
    assert [one.equivalence for one in results] == ["exact", "exact"]
    half = len(who) // 2
    assert who == [who[0]] * half + [who[-1]] * half and who[0] != who[-1]


# ---------------------------------------------------------------------------
# Cancelling and details
# ---------------------------------------------------------------------------

def test_cancel_preserves_previous(tmp_path):
    store = v.ArtifactStore(tmp_path)
    sides = opened(many()), opened({**many(seed=2), "x": np.zeros(20_000)})
    before = v.validate(*sides, spec_of(), context=v.ExecutionContext(artifact_store=store, run_id="r1"))
    refs = [ref for one in before.layers for ref in one.artifacts]
    assert {ref.kind for ref in refs} >= {"matching.pairs", "content.differences"}
    used = store.used_bytes
    for run_id in ("r2", "r1"):  # another run, and the same one asked for again
        seen = []
        context = v.ExecutionContext(
            artifact_store=store, run_id=run_id, progress=seen.append,
            cancel_token=v.CancelToken(lambda: any(event.get("layer") == "content" and "rows" in event
                                                   for event in seen)))
        after = v.validate(*sides, spec_of(), context=context)
        assert (after.execution, after.coverage, after.run_id) == ("cancelled", "partial", run_id)
        assert layer(after, "matching").execution == "completed"
        assert (layer(after, "content").execution, layer(after, "content").coverage) == ("cancelled", "not_evaluated")
        assert (after.equivalence, after.acceptance) == ("undetermined", "undetermined")
        assert [store.refresh(ref) for ref in refs] == refs
        for ref in layer(after, "matching").artifacts:
            assert store.query(ref).total == ref.row_count
        store.evict(run_id=run_id) if run_id == "r2" else None
    assert before.execution == "completed" and store.used_bytes > used  # the pairs of the last one


def test_a_layer_that_stops_leaves_no_details(tmp_path):
    store = v.ArtifactStore(tmp_path)
    given_up = []
    writer = store.writer

    def stop_after_the_first(kind, **more):
        if kind == "matching.extra":
            given_up.append(kind)
        return writer(kind, **more)
    store.writer = stop_after_the_first
    context = v.ExecutionContext(artifact_store=store, run_id="r1", cancel_token=v.CancelToken(lambda: bool(given_up)))
    result = v.validate(opened(REFERENCE), opened(WORKING), spec_of(), context=context)
    assert layer(result, "matching").execution == "cancelled" and given_up
    assert store.used_bytes == 0 and not list(tmp_path.rglob("*.parquet"))


def test_cancel_before_the_start():
    result = v.validate(opened(REFERENCE), opened(WORKING), spec_of(),
                        context=v.ExecutionContext(cancel_token=v.CancelToken(lambda: True)))
    assert (result.execution, result.coverage) == ("cancelled", "not_evaluated")
    assert {one.execution for one in result.layers} == {"pending"} and len(result.layers) == 5


def test_evict_waits_for_the_runs_that_have_not_ended(tmp_path):
    store = v.ArtifactStore(tmp_path)
    old = v.validate(opened(REFERENCE), opened(WORKING), spec_of(),
                     context=v.ExecutionContext(artifact_store=store, run_id="old"))
    gone = []

    def told(event):
        if event["phase"] == "layer" and event["layer"] == "content":
            gone.extend(store.evict())
            assert store.evict(run_id="new") == () == store.evict(cache_only=False)
    result = v.validate(opened(REFERENCE), opened(WORKING), spec_of(),
                        context=v.ExecutionContext(artifact_store=store, run_id="new", progress=told))
    assert set(gone) == {ref.id for one in old.layers for ref in one.artifacts}
    assert result.execution == "completed"
    refs = [ref for one in result.layers for ref in one.artifacts]
    assert [store.refresh(ref).detail_state for ref in refs] == [ref.detail_state for ref in refs]
    assert set(store.evict()) == {ref.id for ref in refs}


# ---------------------------------------------------------------------------
# Engines
# ---------------------------------------------------------------------------

def test_mixed_engine():
    sides = opened(REFERENCE, "pandas"), opened(WORKING)
    plans = [v.plan_validation(*sides, spec_of(engine=engine), context=v.ExecutionContext(engine_preference=preference))
             for engine, preference in (("inherit", "inherit"), ("inherit", "pandas"), ("polars", "pandas"))]
    assert [(plan.engine["requested"], plan.engine["level"]) for plan in plans] == [
        ("auto", "default"), ("pandas", "context"), ("polars", "specification")]
    for plan in plans:
        assert (plan.engine["reference"], plan.engine["working"], plan.engine["comparison"]) == (
            "pandas", "polars", "polars")
    told = [[(item.code, item.details.get("side")) for item in plan.diagnostics] for plan in plans]
    assert told == [[("mixed_engines", None)], [("mixed_engines", None), ("engine_not_used", "working")],
                    [("mixed_engines", None), ("engine_not_used", "reference")]]
    found = [v.validate(*pair, spec_of()) for pair in (
        sides, (opened(REFERENCE), opened(WORKING, "pandas")), (opened(REFERENCE), opened(WORKING)))]

    def seen(result):
        return [[metric for metric in one.metrics if ".physical." not in metric.id] for one in result.layers]
    assert seen(found[0]) == seen(found[1]) == seen(found[2])


# ---------------------------------------------------------------------------
# Samples
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("take", ["first", "last", "random"])
def test_sample_scope(take, tmp_path):
    seed = 7 if take == "random" else None
    sample = v.SampleConfig(500, take, seed)
    reference, working = many(), many(seed=2)
    working["x"] = working["x"] + (working["id"] % 2)  # half of the rows
    store = v.ArtifactStore(tmp_path)
    runs = [v.validate(opened(reference), opened(working), spec_of(sample_config=sample),
                       context=v.ExecutionContext(artifact_store=store, run_id=f"r{at}")) for at in (1, 2)]
    result = runs[0]
    assert (result.coverage, result.equivalence, result.execution) == ("sampled", "rejected", "completed")
    assert layer(result, "content").coverage == layer(result, "profile").coverage == "sampled"
    assert value(result, "content.compared", "x") == 500 and value(result, "profile.rows.reference") == 500
    assert layer(result, "matching").coverage == "full" and value(result, "matching.missing") == 0  # none is invented
    assert dict(result.provenance["sample"]) == {
        "rows": 500, "take": take, "seed": seed, "layers": ("profile", "content")}
    told = next(item for item in layer(result, "content").diagnostics if item.code == "sampled")
    assert (told.details["rows"], told.details["of"]) == (500, 20_000)
    assert [one.metrics for one in runs[0].layers] == [one.metrics for one in runs[1].layers]
    detail = next(ref for ref in layer(result, "content").artifacts)
    rows = store.query(detail, limit=1000).rows
    assert len(rows) == value(result, "content.rejected")
    for row in rows:  # the rows are those of the datasets, not those of the sample
        assert reference["id"][row["reference_row"]] == row["key.id"] == working["id"][row["working_row"]]
        assert float(row["working"]) == working["x"][row["working_row"]]
    places = {row["reference_row"] for row in rows}
    assert max(places) < 500 if take == "first" else min(places) >= 19_500 if take == "last" else len(places) > 200


def test_a_sample_does_not_certify_and_a_full_run_does():
    data = opened(many())
    some = v.validate(data, data, spec_of(sample_config=v.SampleConfig(10 ** 6, "first")))
    assert (some.coverage, some.equivalence, some.acceptance) == ("sampled", "undetermined", "undetermined")
    whole = v.validate(data, data, spec_of())
    assert (whole.coverage, whole.equivalence) == ("full", "exact") and whole.provenance["sample"] is None
    assert whole.spec_digest != some.spec_digest


def test_a_sample_by_parts_is_the_same(tmp_path):
    reference, working = many(), many(seed=2)
    working["x"] = working["x"] + (working["id"] % 2)
    spec = spec_of(layers=("matching", "content"), sample_config=v.SampleConfig(5000, "random", 3))
    small = v.ExecutionContext(budget=v.ResourceBudget(memory_bytes=300_000), run_id="r1",
                               artifact_store=v.ArtifactStore(tmp_path))
    large = replace(small, budget=v.ResourceBudget(), run_id="r2")
    found = [v.validate(opened(reference), opened(working), spec, context=context) for context in (small, large)]
    assert [one.metrics for one in found[0].layers] == [one.metrics for one in found[1].layers]
    pages = [small.artifact_store.query(layer(one, "content").artifacts[0], limit=1000) for one in found]
    assert pages[0] == pages[1] and pages[0].total > 2000


def test_whole_rows_do_not_take_a_sample():
    data = opened(REFERENCE)
    result = v.validate(data, data, spec_of(v.MatchingConfig("multiset"), layers=("matching", "content"),
                                            sample_config=v.SampleConfig(1, "first")))
    assert result.coverage == "full" and "sample_not_used" in codes(layer(result, "content"))


def test_random_rows_are_always_the_same():
    from databroom.validation.adapters import sample_rows
    assert sample_rows(100, v.SampleConfig(5, "random", 0)).tolist() == SAMPLED[5]
    assert sample_rows(12, v.SampleConfig(9, "random", 2 ** 70)).tolist() == SAMPLED[9]
    for count, rows in ((10, 10), (10, 99), (1, 1), (0, 5), (1000, 499), (1000, 501)):
        found = sample_rows(count, v.SampleConfig(rows, "random", 5))
        assert len(found) == min(count, rows) == len(set(found.tolist())) and sorted(found) == list(found)
        assert not len(found) or 0 <= found[0] and found[-1] < count


SAMPLED = {5: [20, 25, 46, 66, 84], 9: [0, 1, 4, 5, 6, 7, 8, 9, 11]}


# ---------------------------------------------------------------------------
# What a run tells
# ---------------------------------------------------------------------------

def test_progress_metadata():
    events = []
    context = v.ExecutionContext(progress=events.append, run_id="run-1")
    result = v.validate(opened(REFERENCE), opened(WORKING, "pandas"), spec_of(), context=context)
    assert {(event["run_id"], event["binding_id"], event["mode"]) for event in events} == {("run-1", "main", "full")}
    phases = [(event["phase"], event.get("layer")) for event in events if event["phase"] != "reading"]
    assert phases == [("planning", None), *[("layer", name) for name in v.LAYERS], ("finished", None)]
    assert [(event["done"], event["total"]) for event in events if event["phase"] == "layer"] == [
        (at, 5) for at in range(5)]
    assert any(event["phase"] == "reading" and event["layer"] == "matching" for event in events)
    json.dumps(events)
    told = v.dump_result(result)["provenance"]
    assert set(told["versions"]) >= {"databroom", "python", "pandas", "polars", "pyarrow", "numpy"}
    assert told["engine"]["reference"] == "polars" and told["engine"]["working"] == "pandas"
    assert told["specification"] == v.dump_spec(spec_of()) and result.spec_digest == v.canonical_digest(
        v.dump_spec(spec_of()))
    assert told["mode"] == "full" and told["budget"]["memory_bytes"] > 0 and told["started_at"] <= told["finished_at"]
    assert set(told["seconds"]) == {*v.LAYERS, "total"}


def test_who_is_told_can_fail():
    def broken(_):
        raise KeyError("the screen is gone")
    with pytest.raises(KeyError):
        v.validate(opened(REFERENCE), opened(WORKING), spec_of(), context=v.ExecutionContext(progress=broken))
    assert v.validate(opened(REFERENCE), opened(REFERENCE), spec_of()).equivalence == "exact"  # nothing stays held


def test_the_revisions_are_of_what_was_compared(tmp_path):
    path = tmp_path / "ref.parquet"
    pl.DataFrame(REFERENCE).write_parquet(path)
    file = v.open_dataset(path)
    result = v.validate(file, opened(WORKING), spec_of())
    assert result.revisions == v.Revisions(file.identity(), None)
    given = v.Revisions("r-1", "w-1")
    assert v.validate(file, opened(WORKING), spec_of(), revisions=given).revisions == given
    pinned = v.StateRef("sas", revision=file.identity(), mode="pinned")
    assert v.validate(file, opened(WORKING), spec_of(reference=pinned)).execution == "completed"
    assert v.validate(file, opened(WORKING), spec_of(reference=pinned, mode="quick")).revisions.reference
    for mode in ("quick", "full"):
        with pytest.raises(v.ValidationError) as error:
            v.validate(opened(REFERENCE), opened(WORKING), spec_of(reference=pinned, mode=mode))
        assert error.value.code == "missing_state"


def test_a_file_that_changes_meanwhile_is_not_certified(tmp_path):
    path = tmp_path / "ref.parquet"
    pl.DataFrame(REFERENCE).write_parquet(path)

    def change(event):
        if event["phase"] == "layer" and event["layer"] == "matching":
            pl.DataFrame({**REFERENCE, "lgd": [1.0, 2.0, 3.0]}).head(2).write_parquet(path)
    result = v.validate(v.open_dataset(path), opened(REFERENCE), spec_of(),
                        context=v.ExecutionContext(progress=change))
    assert codes(layer(result, "matching")) == ["missing_state"]
    assert (result.execution, result.equivalence) == ("error", "undetermined")


def test_the_plan_is_a_document():
    plan = v.plan_validation(opened(REFERENCE), opened(WORKING), spec_of())
    document = plan.to_dict()
    assert v.ExecutionPlan.from_dict(json.loads(json.dumps(document))) == plan
    assert [(step.layer_id, step.action) for step in plan.steps] == [(name, "run") for name in v.LAYERS]
    assert plan.estimate["cells"] == 6 and dict(plan.estimate["rows"]) == {"reference": 3, "working": 3}
    broken = v.plan_validation(opened(REFERENCE), opened(WORKING),
                               spec_of(v.MatchingConfig("key", (("nothing", "id"),))))
    assert "invalid_key" in [item.code for item in broken.diagnostics]
