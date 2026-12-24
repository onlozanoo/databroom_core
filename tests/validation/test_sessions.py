"""Sessions: which states are compared, what a change makes old, what can be used again and how results evolve
(stage V07)."""

import hashlib
import json
from dataclasses import replace

import polars as pl
import pytest

from databroom import validation as v
from databroom.validation import execution
from databroom.validation.revisions import dependency_closure

ID = v.MatchingConfig("key", (("id", "id"),))
POPULATION = pl.DataFrame({"id": ["A", "B", "C"], "exposure": [100.0, 200.0, 300.0]})
RECOVERIES = pl.DataFrame({"id": ["A", "A", "B", "C"], "paid": [30.0, 25.0, 124.0, 120.0]})
COLLATERAL = pl.DataFrame({"id": ["A", "B", "C"], "value": [10.0, 20.0, 30.0]})
S = v.StateRef


class Memory:
    """The states of some datasets: a source, and steps with an id that can use other states."""

    def __init__(self):
        self.sources, self.steps, self.kept, self.sampled = {}, {}, {}, set()
        self.resolved = []

    def add(self, name, source, *steps):
        self.sources[name], self.steps[name] = source, list(steps)

    def _until(self, ref):
        if ref.dataset_id not in self.steps:
            raise v.ValidationError("missing_state", f"There is no dataset '{ref.dataset_id}'")
        steps = self.steps[ref.dataset_id]
        if ref.step_id is None:
            return steps
        at = next((at for at, step in enumerate(steps) if step[0] == ref.step_id), None)
        if at is None:
            raise v.ValidationError("missing_state", f"There is no step '{ref.step_id}'")
        return steps[:at + 1]

    def frame(self, ref):
        if ref.mode == "pinned":
            if (ref.dataset_id, ref.revision) not in self.kept:
                raise v.ValidationError("missing_state", "The snapshot is gone")
            return self.kept[ref.dataset_id, ref.revision]
        steps = self._until(ref)
        frame = self.sources[ref.dataset_id]
        for _, function, *uses in steps:
            frame = function(frame, *(self.frame(used) for used in uses))
        return frame

    def pin(self, name, step_id=None):
        """Keep a state as it is now."""
        frame = self.frame(S(name, step_id))
        revision = self._digest(frame)
        self.kept[name, revision] = frame
        return S(name, step_id, revision, "pinned")

    @staticmethod
    def _digest(frame):
        return hashlib.sha256(repr((frame.schema, frame.rows())).encode()).hexdigest()

    def revision(self, ref):
        return self._digest(self.frame(ref))

    def state_dependencies(self, ref):
        return () if ref.mode == "pinned" else tuple(used for step in self._until(ref) for used in step[2:])

    def resolve(self, ref):
        self.resolved.append(ref)
        frame = self.frame(ref)
        return v.ResolvedState(ref, self._digest(frame), None, v.open_dataset(frame),
                               "sampled" if ref.dataset_id in self.sampled else "full")


def total(frame):
    return frame.group_by("id").agg(pl.col("paid").sum()).sort("id")


def lgd(frame, recoveries, collateral):
    return frame.join(recoveries, on="id").join(collateral, on="id").select(
        "id", lgd=1 - (pl.col("paid") + pl.col("value")) / pl.col("exposure"))


@pytest.fixture
def memory():
    """Population, Recoveries and Collateral, that end in one dataset. Each has its reference, but Collateral."""
    found = Memory()
    found.add("population", POPULATION)
    found.add("recoveries", RECOVERIES, ("total", total))
    found.add("collateral", COLLATERAL)
    found.add("lgd", POPULATION, ("join", lgd, S("recoveries"), S("collateral")))
    found.add("sas_population", POPULATION)
    found.add("sas_recoveries", total(RECOVERIES))
    found.add("sas_lgd", lgd(POPULATION, total(RECOVERIES), COLLATERAL))
    return found


def session(*bindings, **more):
    pairs = bindings or (("population", "sas_population"), ("recoveries", "sas_recoveries"), ("lgd", "sas_lgd"))
    return v.ValidationSession("s", bindings=tuple(
        one if isinstance(one, v.ValidationBinding) else
        v.ValidationBinding(one[0], working=S(one[0]), reference=S(one[1]), profile_id="strict", matching=ID)
        for one in pairs), **more)


def codes(told):
    return [item.code for item in told.reasons]


def refused(work, code):
    with pytest.raises(v.ValidationError) as error:
        work()
    assert error.value.code == code


# ---------------------------------------------------------------------------
# States and references
# ---------------------------------------------------------------------------

def test_reference_and_checkpoints(memory):
    """The same state with two references, and a step that is found by its id wherever it is."""
    memory.add("other_lgd", memory.frame(S("sas_lgd")).with_columns(lgd=pl.col("lgd") + 1))
    pinned = memory.pin("sas_lgd")
    both = session(
        v.ValidationBinding("sas", working=S("lgd"), reference=pinned, profile_id="strict", matching=ID, primary=True),
        v.ValidationBinding("other", working=S("lgd"), reference=S("other_lgd"), profile_id="strict", matching=ID),
        v.ValidationBinding("step", working=S("recoveries", "total"), reference=S("sas_recoveries"),
                            profile_id="strict", matching=ID))
    manager = v.SessionManager()
    results = {one.id: manager.run_binding(both, one.id, memory) for one in both.bindings}
    assert {name: one.equivalence for name, one in results.items()} == {
        "sas": "exact", "other": "rejected", "step": "exact"}
    assert results["sas"].revisions.reference == pinned.revision
    assert results["sas"].revisions.working == results["other"].revisions.working
    memory.steps["recoveries"] = [("first", lambda frame: frame.reverse()), *memory.steps["recoveries"],
                                  ("last", lambda frame: frame.with_columns(paid=pl.col("paid") * 2))]
    assert manager.freshness(both, results["step"], memory).status == "fresh"  # the same step, in another place
    assert manager.run_binding(both, "step", memory, reuse=False).equivalence == "exact"
    memory.kept.clear()
    refused(lambda: manager.run_binding(both, "sas", memory), "missing_state")
    refused(lambda: manager.run_binding(both, "nothing", memory), "invalid_spec")


def test_missing_pinned_state(memory):
    """It is never the current one instead."""
    pinned = memory.pin("sas_lgd")
    one = session(v.ValidationBinding("sas", working=S("lgd"), reference=pinned, profile_id="strict", matching=ID))
    manager = v.SessionManager()
    result = manager.run_binding(one, "sas", memory)
    memory.kept.clear()
    told = manager.freshness(one, result, memory)
    assert told.status == "unavailable" and codes(told) == ["missing_state"]
    assert told.reasons[0].details["side"] == "reference"
    assert manager.history("s", "sas") == (result,)

    class Careless(Memory):
        def resolve(self, ref):
            return super().resolve(S(ref.dataset_id))
    memory.__class__ = Careless
    refused(lambda: manager.run_binding(one, "sas", memory, reuse=False), "missing_state")


def test_a_resolver_that_says_another_state(memory):
    class Wrong(Memory):
        def resolve(self, ref):
            return super().resolve(S("population"))
    memory.__class__ = Wrong
    refused(lambda: v.SessionManager().run_binding(session(), "lgd", memory), "missing_state")


# ---------------------------------------------------------------------------
# What a change makes old
# ---------------------------------------------------------------------------

def test_live_vs_snapshot(memory):
    manager, one = v.SessionManager(), session()
    results = {name: manager.run_binding(one, name, memory) for name in ("population", "recoveries", "lgd")}
    assert {found.equivalence for found in results.values()} == {"exact"}
    assert manager.invalidate(one, S("recoveries"), memory.state_dependencies) == {"recoveries", "lgd"}
    assert manager.invalidate(one, S("collateral"), memory.state_dependencies) == {"lgd"}
    assert manager.invalidate(one, S("sas_lgd"), memory.state_dependencies) == {"lgd"}
    assert manager.invalidate(one, S("unknown"), memory.state_dependencies) == set()
    memory.sources["recoveries"] = pl.concat([RECOVERIES, RECOVERIES.head(1)])
    status = {name: manager.freshness(one, found, memory) for name, found in results.items()}
    assert {name: found.status for name, found in status.items()} == {
        "population": "fresh", "recoveries": "stale", "lgd": "stale"}
    assert codes(status["lgd"]) == ["state_changed"]
    assert list(status["lgd"].reasons[0].details["dependencies"]) == ["recoveries"]
    # the same join, made from a snapshot: only a new snapshot changes it
    memory.sources["recoveries"] = RECOVERIES
    pinned = memory.pin("recoveries")
    memory.steps["lgd"] = [("join", lgd, pinned, S("collateral"))]
    frozen = manager.run_binding(one, "lgd", memory, reuse=False)
    memory.sources["recoveries"] = pl.concat([RECOVERIES, RECOVERIES.head(1)])
    assert manager.invalidate(one, S("recoveries"), memory.state_dependencies) == {"recoveries"}
    assert manager.freshness(one, frozen, memory).status == "fresh"
    memory.steps["lgd"] = [("join", lgd, memory.pin("recoveries"), S("collateral"))]
    assert manager.invalidate(one, S("lgd"), memory.state_dependencies) == {"lgd"}
    assert manager.freshness(one, frozen, memory).status == "stale"


def test_dependencies_of_dependencies(memory):
    memory.add("report", memory.sources["population"], ("use", lambda frame, _: frame, S("lgd")))
    found = dependency_closure(S("report"), memory.state_dependencies)
    assert set(found) == {S("lgd"), S("recoveries"), S("collateral")}
    graph = {S("a"): (S("b"),), S("b"): (S("a"), S("c", revision="r", mode="pinned")),
             S("c", revision="r", mode="pinned"): (S("d"),)}
    assert set(dependency_closure(S("a"), graph)) == {S("b"), S("c", revision="r", mode="pinned")}  # it ends
    one = session(("a", "x"), ("c", "x"))
    assert v.SessionManager().invalidate(one, S("d"), graph) == set()
    assert v.SessionManager().invalidate(one, S("b"), graph) == {"a"}


def test_a_dependency_that_cannot_be_told_is_taken_for_changed(memory):
    del memory.steps["collateral"]
    memory.steps["lgd"].append(("more", lambda frame, _: frame, S("gone", "step")))
    assert v.SessionManager().invalidate(session(), S("recoveries"), memory.state_dependencies) >= {"lgd"}
    assert "lgd" in v.SessionManager().invalidate(session(), S("population"), memory.state_dependencies)


def test_reference_external_change(memory):
    manager, one = v.SessionManager(), session()
    result = manager.run_binding(one, "lgd", memory)
    before = json.dumps(v.dump_result(result))
    memory.sources["sas_lgd"] = memory.sources["sas_lgd"].with_columns(lgd=pl.lit(0.5))
    told = manager.freshness(one, result, memory)
    assert (told.status, codes(told), told.reasons[0].details["side"]) == ("stale", ["state_changed"], "reference")
    again = manager.run_binding(one, "lgd", memory)
    assert again.equivalence == "rejected" and manager.history("s", "lgd") == (result, again)
    assert json.dumps(v.dump_result(manager.history("s", "lgd")[0])) == before and result.execution == "completed"


def test_the_configuration_makes_a_result_old(memory):
    manager, one = v.SessionManager(), session()
    result = manager.run_binding(one, "lgd", memory)
    near = v.ValidationProfile("near", global_rule=v.ToleranceOverride(atol=0.1))
    changed = replace(one, profiles=(near,), bindings=tuple(
        replace(item, profile_id="near") if item.id == "lgd" else item for item in one.bindings))
    assert codes(manager.freshness(changed, result, memory)) == ["configuration_changed"]
    shown = replace(one, name="Another", presentation={"tab": "content"}, bindings=tuple(
        replace(item, primary=item.id == "lgd") for item in one.bindings))
    assert manager.freshness(shown, result, memory).status == "fresh"
    without = replace(one, bindings=one.bindings[:1])
    told = manager.freshness(without, result, memory)
    assert (told.status, codes(told)) == ("unavailable", ["binding_removed"])
    project = v.ToleranceOverride(atol=0.5)
    assert manager.freshness(one, result, memory, project=project).status == "fresh"  # strict takes none
    loose = manager.run_binding(changed, "lgd", memory, project=project)
    assert manager.freshness(changed, loose, memory, project=project).status == "fresh"
    assert manager.freshness(changed, loose, memory, project=v.ToleranceOverride(rtol=0.5)).status == "stale"


def test_what_cannot_be_checked_is_not_fresh(memory):
    class Unknown(Memory):
        def revision(self, ref):
            return None if ref.dataset_id == "lgd" else super().revision(ref)

        def resolve(self, ref):
            found = super().resolve(ref)
            return replace(found, revision=None) if ref.dataset_id == "lgd" else found
    memory.__class__ = Unknown
    manager, one = v.SessionManager(), session()
    first = manager.run_binding(one, "lgd", memory)
    told = manager.freshness(one, first, memory)
    assert (told.status, codes(told)) == ("unavailable", ["unverifiable"])
    assert manager.run_binding(one, "lgd", memory).run_id != first.run_id  # nor used again


# ---------------------------------------------------------------------------
# Using a result again
# ---------------------------------------------------------------------------

def test_cache_scope():
    one = session()
    spec = v.binding_spec(one, "lgd")
    known = v.Revisions("r", "w")
    key = v.cache_key(spec, known, {"engine": "auto"})
    assert key == v.cache_key(v.load_spec(json.loads(json.dumps(v.dump_spec(spec)))), known, {"engine": "auto"})
    near = v.ValidationProfile("near", global_rule=v.ToleranceOverride(atol=0.1))
    others = [
        v.cache_key(replace(spec, engine="pandas"), known, {"engine": "auto"}),
        v.cache_key(spec, known, {"engine": "pandas"}),
        v.cache_key(spec, v.Revisions("r2", "w"), {"engine": "auto"}),
        v.cache_key(spec, v.Revisions("r", "w2"), {"engine": "auto"}),
        v.cache_key(spec, v.Revisions("w", "r"), {"engine": "auto"}),
        v.cache_key(replace(spec, sample_config=v.SampleConfig(10, "first")), known, {"engine": "auto"}),
        v.cache_key(replace(spec, mode="quick"), known, {"engine": "auto"}),
        v.cache_key(replace(spec, layers=("structure",)), known, {"engine": "auto"}),
        v.cache_key(replace(spec, binding=replace(spec.binding, profile_id="near"), effective_profile=near), known,
                    {"engine": "auto"})]
    assert len({key, *others}) == len(others) + 1 and None not in others
    shown = replace(one, name="x", presentation={"tab": 1}, bindings=tuple(
        replace(item, primary=item.id == "lgd") for item in one.bindings))
    assert v.cache_key(v.binding_spec(shown, "lgd"), known, {"engine": "auto"}) == key
    for unknown in (v.Revisions(None, "w"), v.Revisions("r", None), v.Revisions(None, None)):
        assert v.cache_key(spec, unknown) is None


def test_a_result_is_used_again_only_for_the_same(memory, tmp_path):
    manager, one = v.SessionManager(), session()
    first = manager.run_binding(one, "lgd", memory)
    memory.resolved.clear()
    assert manager.run_binding(one, "lgd", memory) is first and memory.resolved == []  # nothing was loaded
    sample = v.SampleConfig(2, "first")
    some = manager.run_binding(one, "lgd", memory, sample=sample)
    assert some is not first and some.coverage == "sampled"
    assert manager.run_binding(one, "lgd", memory, sample=sample) is some
    assert manager.run_binding(one, "lgd", memory) is first
    quick = manager.run_binding(one, "lgd", memory, mode="quick")
    assert manager.run_binding(one, "lgd", memory, mode="quick") is not quick  # partial: it may say more another time
    engine = manager.run_binding(one, "lgd", memory, v.ExecutionContext(engine_preference="pandas"))
    assert engine is not first
    assert manager.run_binding(one, "lgd", memory, reuse=False) is not first
    reopened = v.SessionManager()
    for result in manager.history("s", "lgd"):
        reopened.add("s", v.load_result(json.loads(json.dumps(v.dump_result(result)))))
    assert reopened.run_binding(one, "lgd", memory).equivalence == "exact" and len(reopened.history("s", "lgd")) == len(
        manager.history("s", "lgd"))


def test_a_result_without_its_details_is_worked_out_again(memory, tmp_path):
    memory.sources["sas_lgd"] = memory.sources["sas_lgd"].with_columns(lgd=pl.col("lgd") + 1)
    store, manager, one = v.ArtifactStore(tmp_path), v.SessionManager(), session()

    def run(run_id):
        return manager.run_binding(one, "lgd", memory, v.ExecutionContext(artifact_store=store, run_id=run_id))
    first = run("1")
    assert run("2") is first
    store.evict()
    third = run("3")
    assert third.run_id == "3" and all(
        store.refresh(ref) == ref for layer in third.layers for ref in layer.artifacts)
    without = v.SessionManager()
    plain = without.run_binding(one, "lgd", memory)
    again = without.run_binding(one, "lgd", memory, v.ExecutionContext(artifact_store=store, run_id="4"))
    assert again is not plain  # it had no details, and now there is where to write them


def test_a_cancelled_run_takes_the_place_of_none(memory):
    manager, one = v.SessionManager(), session()
    first = manager.run_binding(one, "lgd", memory)
    stopped = manager.run_binding(one, "lgd", memory, v.ExecutionContext(
        cancel_token=v.CancelToken(lambda: True)), reuse=False)
    assert stopped.execution == "cancelled" and manager.history("s", "lgd") == (first,)


def test_a_late_result_is_not_the_last_one(memory):
    """A run that began before, with older data, ends after."""
    manager, one, inner = v.SessionManager(), session(), []

    def told(event):
        if event["phase"] == "layer" and event["layer"] == "content" and not inner:
            memory.sources["sas_lgd"] = memory.sources["sas_lgd"].with_columns(lgd=pl.lit(0.5))
            inner.append(manager.run_binding(one, "lgd", memory))
    late = manager.run_binding(one, "lgd", memory, v.ExecutionContext(progress=told))
    assert late.equivalence == "exact" and inner[0].equivalence == "rejected"
    assert manager.history("s", "lgd") == (late, inner[0])
    assert [manager.freshness(one, found, memory).status for found in (late, inner[0])] == ["stale", "fresh"]


def test_a_result_is_added_once(memory):
    manager, one = v.SessionManager(), session()
    result = manager.run_binding(one, "lgd", memory)
    manager.add("s", result)
    assert manager.history("s", "lgd") == (result,)
    refused(lambda: manager.add("s", replace(result, coverage="partial", equivalence="undetermined",
                                             acceptance="undetermined")), "invalid_spec")


# ---------------------------------------------------------------------------
# States that work on some rows
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("side", ["lgd", "sas_lgd"])
def test_data_that_is_a_sample_certifies_nothing(memory, side):
    memory.sampled.add(side)
    result = v.SessionManager().run_binding(session(), "lgd", memory)
    assert (result.execution, result.coverage, result.equivalence, result.acceptance) == (
        "completed", "sampled", "undetermined", "undetermined")
    assert all(layer.equivalence == "undetermined" and layer.coverage == "sampled" for layer in result.layers)
    assert result.provenance["data_coverage"] == "sampled"
    assert "sampled_data" in [item.code for item in result.diagnostics]


@pytest.mark.parametrize("rules", [(), (v.AcceptanceRule("content.rejected", "<=", 0),),
                                   (v.AcceptanceRule("matching.missing", "==", 0),)])
def test_rows_that_a_sample_does_not_have_are_not_missing(memory, rules):
    memory.sampled.add("lgd")
    memory.steps["lgd"].append(("some", lambda frame: frame.head(2).with_columns(lgd=pl.col("lgd") + 1)))
    one = session(v.ValidationBinding("lgd", working=S("lgd"), reference=S("sas_lgd"), profile_id="p", matching=ID),
                  profiles=(v.ValidationProfile("p", acceptance_rules=rules),))
    result = v.SessionManager().run_binding(one, "lgd", memory)
    assert (result.equivalence, result.acceptance) == ("undetermined", "undetermined")
    memory.steps["lgd"].append(("column", lambda frame: frame.rename({"lgd": "other"})))
    result = v.SessionManager().run_binding(one, "lgd", memory)
    assert result.equivalence == "undetermined"  # a step can make its columns out of the rows
    structure = next(one for one in result.layers if one.layer_id == "structure")
    assert next(one.value for one in structure.metrics if one.id == "structure.columns.missing") == 1  # and it is told


# ---------------------------------------------------------------------------
# History
# ---------------------------------------------------------------------------

def metric(comparison, name, column=None):
    found = [one for one in comparison.metrics if one.id == name and one.scope.column == column]
    assert len(found) == 1, (name, column)
    return found[0]


def test_history(memory, tmp_path):
    """Three differences; one is mended, another one stays, another one changes and a new one appears."""
    rows = [f"k{number}" for number in range(10)]
    truth = pl.DataFrame({"id": rows, "x": [float(number) for number in range(10)], "y": [1] * 10})

    def working(changes, drop=(), more=()):
        x = [changes.get(name, number) for name, number in zip(rows, truth["x"])]
        frame = truth.with_columns(x=pl.Series(x)).filter(~pl.col("id").is_in(list(drop)))
        added = pl.DataFrame({"id": list(more), "x": [0.0] * len(more), "y": [1] * len(more)}, schema=frame.schema)
        return pl.concat([frame.reverse(), added])
    memory.add("truth", truth)
    memory.add("work", working({"k1": 50.0, "k2": 50.0, "k3": 50.0}, drop=("k8", "k9"), more=("n1", "n2")))
    one, store, manager = session(("work", "truth")), v.ArtifactStore(tmp_path), v.SessionManager()

    def run(run_id):
        return manager.run_binding(one, "work", memory, v.ExecutionContext(artifact_store=store, run_id=run_id))
    old = run("old")
    memory.sources["work"] = working({"k2": 50.0, "k3": 60.0, "k4": 70.0}, drop=("k9", "k7"), more=("n2", "n3"))
    new = run("new")
    used = store.used_bytes
    found = v.compare_history(old, new)
    assert found.comparable and found.reasons == () and found.details == ()  # nobody asked for them
    change = metric(found, "content.rejected", "x")
    assert (change.old, change.new, change.delta, change.status) == (3, 3, 0, "same")
    assert metric(found, "content.error.max_abs", "x").delta == 66.0 - 49.0 and metric(
        found, "content.error.max_abs", "x").status == "changed"
    assert {name: state for name, state in found.columns.items()} == {"x": "persistent", "y": "clean"}
    found = v.compare_history(old, new, store=store)
    assert {one.kind: (one.resolved, one.introduced, one.persistent, one.changed) for one in found.details} == {
        "matching.missing": (1, 1, 1, None), "matching.extra": (1, 1, 1, None), "content.differences": (1, 1, 2, 1)}
    assert store.used_bytes == used and v.HistoryComparison.from_dict(
        json.loads(json.dumps(found.to_dict()))) == found
    memory.sources["work"] = truth
    mended = run("mended")
    found = v.compare_history(new, mended, store=store)
    assert found.columns["x"] == "resolved" and v.compare_history(mended, new).columns["x"] == "introduced"
    assert {one.kind: (one.resolved, one.introduced, one.persistent) for one in found.details} == {
        "matching.missing": (2, 0, 0), "matching.extra": (2, 0, 0), "content.differences": (3, 0, 0)}
    store.evict(run_id="new")
    found = v.compare_history(new, mended, store=store)
    assert {one.kind: (one.resolved, one.reason) for one in found.details} == {
        "matching.missing": (None, "details_unavailable"), "content.differences": (None, "details_unavailable"),
        "matching.extra": (2, None)}  # none is left: there is nothing to look up


def test_history_of_what_is_not_the_same_question(memory):
    manager, one = v.SessionManager(), session()
    first = manager.run_binding(one, "lgd", memory)
    memory.sources["recoveries"] = RECOVERIES.head(3)
    second = manager.run_binding(one, "lgd", memory)
    assert v.compare_history(first, second).comparable
    some = manager.run_binding(one, "lgd", memory, sample=v.SampleConfig(1, "first"))
    found = v.compare_history(first, some)
    assert not found.comparable and "configuration_changed" in codes(found) and found.metrics == ()
    memory.sources["sas_lgd"] = memory.sources["sas_lgd"].with_columns(lgd=pl.lit(0.5))
    third = manager.run_binding(one, "lgd", memory)
    assert codes(v.compare_history(second, third)) == ["reference_changed"]
    unknown = replace(third, revisions=v.Revisions(None, third.revisions.working))
    assert codes(v.compare_history(unknown, unknown)) == ["reference_unknown"]


def test_history_between_checkpoints(memory):
    """Two states with the same reference: how much each step mends."""
    memory.add("truth", total(RECOVERIES).with_columns(paid=pl.col("paid") * 2))
    memory.steps["recoveries"].append(("double", lambda frame: frame.with_columns(paid=pl.col("paid") * 2)))
    one = session(*(v.ValidationBinding(step, working=S("recoveries", step), reference=S("truth"), profile_id="strict",
                                        matching=ID) for step in ("total", "double")))
    manager = v.SessionManager()
    found = v.compare_history(*(manager.run_binding(one, step, memory) for step in ("total", "double")))
    assert found.comparable and found.columns["paid"] == "resolved"
    assert metric(found, "content.rejected").delta == -3


def test_history_of_a_part_tells_only_the_columns_that_both_looked_at(memory):
    """A layer that was not looked at whole does not say that something was mended."""
    memory.add("truth", pl.DataFrame({"id": [1, 2], "x": [1, 2], "z": ["a", "b"]}))
    memory.add("work", pl.DataFrame({"id": [1, 2], "x": [1, 5], "z": [1, 2]}))
    one, manager = session(("work", "truth")), v.SessionManager()
    old = manager.run_binding(one, "work", memory)
    assert next(one for one in old.layers if one.layer_id == "content").coverage == "partial"
    memory.sources["work"] = pl.DataFrame({"id": [1, 2], "x": [1, 2], "z": [1, 2]})
    new = manager.run_binding(one, "work", memory)
    found = v.compare_history(old, new)
    assert found.columns == {"x": "resolved"} and metric(found, "content.rejected", "x").delta == -1
    assert not [one for one in found.metrics if one.scope.layer == "content" and one.scope.column is None]
    assert found.layers["content"] == "partial" and found.layers["structure"] == "full"
    failed = replace(new, execution="error", layers=tuple(
        v.LayerResult("content", "error", "not_evaluated") if one.layer_id == "content" else one for one in new.layers),
        coverage="partial", equivalence="rejected")
    found = v.compare_history(old, failed)
    assert found.layers["content"] == "not_comparable" and found.columns == {}


def compared(memory, tmp_path, truth, before, after, matching=ID, **more):
    """What changed from comparing ``before`` to comparing ``after``, with details."""
    memory.add("truth", truth)
    one = session(v.ValidationBinding("work", working=S("work"), reference=S("truth"), profile_id="strict",
                                      matching=matching))
    store, manager, results = v.ArtifactStore(tmp_path), v.SessionManager(), []
    for name, frame in (("before", before), ("after", after)):
        memory.add("work", frame)
        results.append(manager.run_binding(one, "work", memory, v.ExecutionContext(artifact_store=store, run_id=name)))
    plain, found = v.compare_history(*results), v.compare_history(*results, store=store, **more)
    assert plain.details == ()
    return plain, {item.kind: item for item in found.details}, found


def test_what_was_not_compared_again_is_not_mended(memory, tmp_path):
    """The difference went away because its row did."""
    truth = pl.DataFrame({"id": [1, 2, 3], "x": [1, 2, 3], "y": [1, 2, 3]})
    before = truth.with_columns(x=pl.Series([9, 2, 3]))
    plain, details, found = compared(memory, tmp_path, truth, before, truth.filter(pl.col("id") > 1))
    assert plain.columns == found.columns == {"x": "not_comparable", "y": "clean"}
    gone = details["content.differences"]
    assert (gone.resolved, gone.introduced, gone.persistent, gone.not_comparable) == (0, 0, 0, 1)
    assert "denominators_changed" in [item.code for item in found.diagnostics]


def test_details_tell_what_the_counts_cannot(memory, tmp_path):
    truth = pl.DataFrame({"id": [1, 2, 3], "x": [1, 2, 3]})
    before = truth.with_columns(x=pl.Series([9, 2, 3]))
    plain, _, found = compared(memory, tmp_path, truth, before, truth.filter(pl.col("id") < 3))
    assert plain.columns == {"x": "not_comparable"} and found.columns == {"x": "resolved"}


def test_a_column_that_cannot_be_compared_any_more(memory, tmp_path):
    truth = pl.DataFrame({"id": [1, 2], "x": [1, 2], "y": [1, 2]})
    before = truth.with_columns(x=pl.Series([9, 2]), y=pl.Series([9, 2]))
    _, details, found = compared(memory, tmp_path, truth, before, truth.with_columns(x=pl.Series(["1", "2"])))
    gone = details["content.differences"]
    assert (gone.resolved, gone.not_comparable) == (1, 1) and found.columns == {"y": "resolved"}
    kinds = [item for item in found.metrics if item.scope.column == "x" and item.id == "types.logical.working"]
    assert [(item.old, item.new, item.status, item.delta) for item in kinds] == [("integer", "text", "changed", None)]
    assert [item.status for item in found.metrics if item.scope.column == "x" and item.id == "profile.min.working"] in (
        [], ["not_comparable"])


def test_repeated_keys_are_not_mended_nor_new(memory, tmp_path):
    truth = pl.DataFrame({"id": [1, 2, 3], "x": [1, 2, 3]})
    before = pl.DataFrame({"id": [2, 3], "x": [9, 3]})  # 1 is missing, 2 is different
    after = pl.DataFrame({"id": [1, 1, 2, 2, 3], "x": [1, 1, 2, 2, 3]})
    _, details, found = compared(memory, tmp_path, truth, before, after)
    assert {kind: (item.resolved, item.not_comparable) for kind, item in details.items()} == {
        "matching.missing": (0, 1), "matching.extra": (0, 0), "content.differences": (0, 1)}
    assert found.columns == {} and found.layers["matching"] == "partial"


@pytest.mark.parametrize("matching, extra, differences", [
    (v.MatchingConfig("positional"), "no_stable_identity", None),
    (v.MatchingConfig("multiset"), "no_stable_identity", "no_stable_identity"),
    (v.MatchingConfig("group", (("id", "id"),)), None, "no_stable_identity"),
    (v.MatchingConfig("occurrence", (("id", "id"),)), None, None)])
def test_what_tells_rows_apart(memory, tmp_path, matching, extra, differences):
    truth = pl.DataFrame({"id": [1, 1, 2], "x": [1, 1, 3]})
    before = pl.concat([truth, truth.tail(1)]).with_columns(x=pl.Series([1, 5, 3, 3]))
    after = pl.concat([truth, truth.tail(1)])
    _, details, _ = compared(memory, tmp_path, truth, before, after, matching)
    assert (details["matching.extra"].reason, details["content.differences"].reason) == (extra, differences)
    assert details["matching.missing"].reason is None


def test_details_have_a_budget_and_can_be_cancelled(memory, tmp_path):
    truth = pl.DataFrame({"id": range(5000), "x": range(5000)})
    before, after = truth.with_columns(x=pl.col("x") + 1), truth.with_columns(x=pl.col("x") + 2)
    _, details, found = compared(memory, tmp_path, truth, before, after, budget=v.ResourceBudget(1000))
    assert details["content.differences"].reason == "resource_exhausted" and found.columns == {"x": "persistent"}
    with pytest.raises(v.ValidationError) as error:
        compared(memory, tmp_path / "other", truth, before, after, cancel=v.CancelToken(lambda: True))
    assert error.value.code == "cancelled"


def test_the_id_of_a_run_is_not_used_twice(memory):
    """It is told before working for nothing."""
    manager, one = v.SessionManager(), session()
    context = v.ExecutionContext(run_id="r")
    result = manager.run_binding(one, "lgd", memory, context)
    memory.resolved.clear()
    refused(lambda: manager.run_binding(one, "population", memory, context), "invalid_spec")
    assert memory.resolved == []
    manager.forget("s", "r")
    assert manager.history("s") == ()
    assert manager.run_binding(one, "lgd", memory, context).equivalence == result.equivalence
    manager.forget("s")
    assert manager.history("s") == ()


def test_a_result_of_other_versions_is_not_used_again(memory, monkeypatch):
    manager, one = v.SessionManager(), session()
    first = manager.run_binding(one, "lgd", memory)
    versions = execution.package_versions()
    monkeypatch.setattr(execution, "package_versions", lambda: {**versions, "polars": "0"})
    second = manager.run_binding(one, "lgd", memory)
    assert second is not first and manager.freshness(one, first, memory).status == "fresh"
    assert [item.code for item in v.compare_history(first, second).diagnostics] == ["versions_changed"]


# ---------------------------------------------------------------------------
# All together
# ---------------------------------------------------------------------------

def test_a_replication_of_several_datasets(memory):
    """A duplicate in Recoveries is seen in its branch and in the end, and mending it is seen in both."""
    manager, one = v.SessionManager(), session()
    names = [binding.id for binding in one.bindings]
    good = memory.steps["recoveries"]
    memory.sources["recoveries"] = pl.concat([RECOVERIES, RECOVERIES.tail(1)])
    before = {name: manager.run_binding(one, name, memory) for name in names}
    assert {name: found.equivalence for name, found in before.items()} == {
        "population": "exact", "recoveries": "rejected", "lgd": "rejected"}
    memory.steps["recoveries"] = [("unique", lambda frame: frame.unique(maintain_order=True)), *good]
    affected = manager.invalidate(one, S("recoveries"), memory.state_dependencies)
    assert affected == {"recoveries", "lgd"}
    memory.resolved.clear()
    after = {name: manager.run_binding(one, name, memory) for name in names}
    assert after["population"] is before["population"] and S("population") not in memory.resolved
    assert {found.equivalence for found in after.values()} == {"exact"}
    assert all(v.compare_history(before[name], after[name]).comparable for name in affected)
    told = after["lgd"].provenance["dependencies"]
    assert {(item["state"]["dataset_id"], bool(item["revision"])) for item in told} == {
        ("recoveries", True), ("collateral", True)}
    assert after["lgd"].provenance["session_id"] == "s"
    assert v.load_result(json.loads(json.dumps(v.dump_result(after["lgd"])))) == after["lgd"]


def test_the_specification_of_a_binding():
    near = v.ValidationProfile("near", global_rule=v.ToleranceOverride(rtol=0.1))
    one = session(v.ValidationBinding("a", working=S("w"), reference=S("r"), profile_id="near", primary=True),
                  profiles=(near,), settings=v.SessionSettings(engine="polars"))
    spec = v.binding_spec(one, "a", project=v.ToleranceOverride(atol=0.5), mode="quick", layers=("structure",))
    assert (spec.engine, spec.mode, spec.layers, spec.binding.primary) == ("polars", "quick", ("structure",), False)
    rule = spec.effective_profile.global_rule
    assert (rule.atol, rule.rtol) == (0.5, 0.1)
    assert v.binding_spec(session(), "lgd", project=v.ToleranceOverride(atol=0.5)).effective_profile.id == "strict"
