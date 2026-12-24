"""What the independent review of the sessions found (stage V07)."""

import json
import threading
from dataclasses import replace
from decimal import Decimal

import polars as pl
import pytest

from databroom import validation as v
from databroom.validation import revisions as rv

S = v.StateRef
ID = v.MatchingConfig("key", (("id", "id"),))


class Tables:
    """Datasets without steps, each with the revision that it is given."""

    def __init__(self, **frames):
        self.frames, self.sampled, self.uses, self.revisions = frames, set(), {}, {}

    def resolve(self, ref):
        return v.ResolvedState(ref, self.revision(ref), None, v.open_dataset(self.frames[ref.dataset_id]),
                               "sampled" if ref.dataset_id in self.sampled else "full")

    def revision(self, ref):
        frame = self.frames[ref.dataset_id]
        return self.revisions.get(ref.dataset_id, str((frame.schema, frame.rows())))

    def state_dependencies(self, ref):
        return self.uses.get(ref.dataset_id, ())


def session(matching=ID, profile=None, mapping=None, working=S("work"), reference=S("truth")):
    return v.ValidationSession("s", profiles=() if profile is None else (profile,), bindings=(v.ValidationBinding(
        "b", working=working, reference=reference, matching=matching, mapping=mapping,
        profile_id="strict" if profile is None else profile.id),))


def context(tmp_path, run_id, **more):
    return v.ExecutionContext(artifact_store=v.ArtifactStore(tmp_path), run_id=run_id, **more)


def two(tmp_path, truth, before, after, matching=ID, sampled=(False, False), **more):
    """Both results, and what changed with details."""
    tables, manager, one = Tables(truth=truth), v.SessionManager(), session(matching, **more)
    found = []
    for name, frame, some in zip(("before", "after"), (before, after), sampled):
        tables.frames["work"], tables.sampled = frame, {"work"} if some else set()
        found.append(manager.run_binding(one, "b", tables, context(tmp_path, name)))
    return (*found, v.compare_history(*found, store=v.ArtifactStore(tmp_path)))


def detail(comparison, kind):
    return next(item for item in comparison.details if item.kind == kind)


def refused(work, code="invalid_spec"):
    with pytest.raises(v.ValidationError) as error:
        work()
    assert error.value.code == code


# -- metrics ------------------------------------------------------------------------------------------

def test_an_infinite_error_that_is_mended(tmp_path):
    truth = pl.DataFrame({"id": [1, 2], "x": [0.0, 2.0]})
    old, new, found = two(tmp_path, truth, truth.with_columns(x=pl.Series([5.0, 2.0])), truth)
    share = next(item for item in found.metrics if item.id == "content.error.max_relative")
    assert (share.old, share.new, share.delta, share.status) == (float("inf"), 0.0, float("-inf"), "changed")
    assert found.columns == {"x": "resolved"} and v.compare_history(new, old).columns == {"x": "introduced"}
    same = next(item for item in v.compare_history(old, old).metrics if item.id == "content.error.max_relative")
    assert same.status == "same"
    assert v.HistoryComparison.from_dict(json.loads(json.dumps(found.to_dict()))).metrics == found.metrics


def with_metric(result, layer_id, **changes):
    """The result with its first metric of a layer changed."""
    return replace(result, layers=tuple(replace(layer, metrics=(replace(layer.metrics[0], **changes),
                                                                *layer.metrics[1:]))
                                        if layer.layer_id == layer_id else layer for layer in result.layers))


def test_metrics_that_cannot_be_subtracted(tmp_path):
    truth = pl.DataFrame({"id": [1, 2], "x": [0.0, 2.0]})
    old, new, _ = two(tmp_path, truth, truth, truth.head(1))

    def first(one, other):
        return v.compare_history(one, other).metrics[0]
    for value in ("abc", "1/0"):
        assert first(with_metric(old, "structure", value=value, unit="decimal"), new).status == "not_comparable"
    mixed = first(with_metric(old, "structure", value="three"), new)
    assert (mixed.status, mixed.delta) == ("not_comparable", None)
    assert first(with_metric(old, "structure", value=7, exactness="approximate"), new).status == "not_comparable"


# -- samples ------------------------------------------------------------------------------------------

@pytest.mark.parametrize("sampled", [(False, True), (True, False), (True, True)])
def test_data_that_is_a_sample_has_no_history(tmp_path, sampled):
    """Also when the matching was partial already."""
    truth = pl.DataFrame({"id": [1, 1, 2, 3, 4], "x": [1, 1, 2, 3, 4]})
    _, _, found = two(tmp_path, truth, truth, truth.head(3), sampled=sampled)
    assert set(found.layers.values()) == {"not_comparable"} and found.metrics == () and found.columns == {}
    assert {item.reason for item in found.details} == {"sampled"}


def test_a_sample_of_the_run_has_no_history(tmp_path):
    truth = pl.DataFrame({"id": [1, 2, 3], "x": [1, 2, 3]})
    tables, manager = Tables(truth=truth, work=truth.with_columns(x=pl.col("x") + 1)), v.SessionManager()
    found = []
    for name in ("a", "b"):
        found.append(manager.run_binding(session(), "b", tables, context(tmp_path, name),
                                         sample=v.SampleConfig(1, "first"), reuse=False))
    compared = v.compare_history(*found, store=v.ArtifactStore(tmp_path))
    assert compared.comparable and compared.layers["content"] == compared.layers["profile"] == "not_comparable"
    assert detail(compared, "content.differences").reason == "sampled" and compared.columns == {}


# -- rows and columns ---------------------------------------------------------------------------------

@pytest.mark.parametrize("matching", [v.MatchingConfig("multiset"), v.MatchingConfig("group", (("id", "id"),))])
def test_whole_rows_do_not_tell_which_column_is_wrong(tmp_path, matching):
    truth = pl.DataFrame({"id": [1, 2, 3], "x": [1, 2, 3]})
    wrong = truth.with_columns(x=pl.Series([9, 2, 3]))
    for name, before, after in (("1", wrong, wrong.with_columns(x=pl.Series([7, 2, 3]))), ("2", wrong, truth),
                                ("3", truth, wrong)):
        _, _, found = two(tmp_path / name, truth, before, after, matching)
        assert found.columns["x"] == "not_comparable"
    _, _, found = two(tmp_path / "4", truth, truth, truth.reverse(), matching)
    assert found.columns["x"] == "clean"


def test_the_same_number_written_in_another_way_did_not_change(tmp_path):
    truth = pl.DataFrame({"id": [1, 2, 3], "x": [1, 2, 3]})
    wrong = truth.with_columns(x=pl.Series([9, 10, 3]))
    for name, after in (("float", wrong.with_columns(pl.col("x").cast(pl.Float64))),
                        ("decimal", wrong.with_columns(pl.col("x").cast(pl.Decimal(10, 2))))):
        _, _, found = two(tmp_path / name, truth, wrong, after)
        item = detail(found, "content.differences")
        assert (item.persistent, item.changed) == (2, 0)
    texts = pl.DataFrame({"id": [1, 2], "x": ["a", "b"]})
    _, _, found = two(tmp_path / "text", texts, texts.with_columns(x=pl.Series(["9", "b"])),
                      texts.with_columns(x=pl.Series(["9.0", "b"])))
    assert detail(found, "content.differences").changed == 1  # texts are what they say


def test_an_accepted_difference_that_is_rejected_now(tmp_path):
    """It was a difference already; the column had no rejected value and now it has."""
    truth = pl.DataFrame({"id": [1, 2], "x": [1.0, 2.0]})
    near = v.ValidationProfile("near", global_rule=v.ToleranceOverride(atol=0.5))
    _, _, found = two(tmp_path, truth, truth.with_columns(x=pl.Series([1.25, 2.0])),
                      truth.with_columns(x=pl.Series([1.75, 2.0])), profile=near)
    item = detail(found, "content.differences")
    assert (item.persistent, item.changed) == (1, 1) and found.columns == {"x": "introduced"}


def test_an_extra_row_that_lost_its_key_is_not_gone(tmp_path):
    truth = pl.DataFrame({"id": [1, 2], "x": [1, 2]})
    before = pl.DataFrame({"id": [1, 2, 8, 9], "x": [1, 2, 3, 4]})
    after = pl.DataFrame({"id": [1, 2, None], "x": [1, 2, 3]})
    _, _, found = two(tmp_path, truth, before, after)
    item = detail(found, "matching.extra")
    assert (item.resolved, item.introduced, item.persistent, item.not_comparable) == (1, 0, 0, 1)


def test_extra_rows_with_the_same_key(tmp_path):
    truth = pl.DataFrame({"id": [1], "x": [1]})
    before, after = (pl.DataFrame({"id": [1] + [9] * many, "x": [1] * (many + 1)}) for many in (3, 1))
    _, _, found = two(tmp_path, truth, before, after)
    item = detail(found, "matching.extra")
    assert (item.resolved, item.introduced, item.persistent) == (2, 0, 1)
    _, _, found = two(tmp_path / "types", truth, before, after.with_columns(pl.col("id").cast(pl.Float64)))
    assert detail(found, "matching.extra").reason == "different_types"


def test_details_that_are_not_what_they_say(tmp_path):
    truth = pl.DataFrame({"id": [1, 2, 3], "x": [1, 2, 3]})
    old, new, _ = two(tmp_path, truth, pl.DataFrame({"id": [1, 8], "x": [1, 2]}),
                      pl.DataFrame({"id": [1, 9], "x": [1, 2]}))
    store = v.ArtifactStore(tmp_path)

    def altered(change):
        return replace(old, layers=tuple(replace(layer, artifacts=tuple(change(ref) for ref in layer.artifacts))
                                         if layer.layer_id == "matching" else layer for layer in old.layers))
    other = {"matching.missing": "matching.extra", "matching.extra": "matching.missing"}
    swapped = altered(lambda ref: replace(ref, kind=other.get(ref.kind, ref.kind)))
    assert {item.reason for item in v.compare_history(swapped, new, store=store).details} == {
        "details_unavailable", None}
    fewer = replace(old, layers=tuple(replace(layer, metrics=tuple(
        replace(one, value=1) if one.id == "matching.missing" else one for one in layer.metrics))
        for layer in old.layers))  # the file has two rows
    assert detail(v.compare_history(fewer, new, store=store), "matching.missing").reason == "details_unavailable"


# -- the same question --------------------------------------------------------------------------------

def test_each_part_of_the_question_counts(tmp_path):
    truth = pl.DataFrame({"id": [1, 2], "k": [1, 2], "x": [1.0, 2.0]})
    tables, manager = Tables(truth=truth, work=truth), v.SessionManager()
    first = manager.run_binding(session(), "b", tables)
    near = v.ValidationProfile("near", global_rule=v.ToleranceOverride(atol=0.5))
    for other in (session(v.MatchingConfig("key", (("k", "k"),))), session(profile=near),
                  session(mapping=v.ColumnMap((("id", "id"), ("x", "x"))))):
        second = manager.run_binding(other, "b", tables)
        assert [item.code for item in v.compare_history(first, second).reasons] == ["configuration_changed"]
    named = [manager.run_binding(session(profile=replace(near, id=name)), "b", tables) for name in ("one", "two")]
    assert v.compare_history(*named).comparable


# -- results that come from a file --------------------------------------------------------------------

def test_the_key_of_a_result_is_not_believed():
    truth = pl.DataFrame({"id": [1], "x": [1]})
    tables, manager, one = Tables(truth=truth, work=truth), v.SessionManager(), session()
    old = manager.run_binding(one, "b", tables)
    tables.frames["work"] = truth.with_columns(x=pl.Series([2]))
    new = manager.run_binding(one, "b", tables)
    for lie in ({"cache_key": new.provenance["cache_key"]},
                {"cache_key": new.provenance["cache_key"], "specification": {}}):
        reopened = v.SessionManager()
        reopened.add("s", replace(old, provenance={**old.provenance, **lie}))
        assert reopened.run_binding(one, "b", tables).equivalence == "rejected"


def test_a_result_that_failed_is_not_used_again():
    truth = pl.DataFrame({"id": [1], "x": [1]})
    tables, one, manager = Tables(truth=truth, work=truth), session(), v.SessionManager()
    good = manager.run_binding(one, "b", tables)
    layers = tuple(replace(layer, execution="error", coverage="not_evaluated", equivalence="undetermined", metrics=())
                   if layer.layer_id == "content" else layer for layer in good.layers)
    failed = replace(good, execution="error", coverage="sampled", equivalence="undetermined",
                     acceptance="undetermined", layers=layers)
    reopened = v.SessionManager()
    reopened.add("s", failed)
    assert reopened.run_binding(one, "b", tables).execution == "completed"


@pytest.mark.parametrize("dependencies", [None, 5, "text", [1], [{}], [{"state": 1, "revision": None}]])
def test_what_a_file_says_of_its_dependencies(dependencies):
    truth = pl.DataFrame({"id": [1], "x": [1]})
    tables, manager, one = Tables(truth=truth, work=truth), v.SessionManager(), session()
    result = manager.run_binding(one, "b", tables)
    tables.frames["work"] = truth.with_columns(x=pl.Series([2]))
    told = manager.freshness(one, replace(result, provenance={**result.provenance, "dependencies": dependencies}),
                             tables)
    assert told.status == "stale" and list(told.reasons[0].details["dependencies"]) == []


def test_a_specification_that_is_not_the_one_of_the_result():
    truth = pl.DataFrame({"id": [1], "x": [1]})
    tables, manager, one = Tables(truth=truth, work=truth), v.SessionManager(), session()
    result = manager.run_binding(one, "b", tables)
    other = v.dump_spec(v.binding_spec(one, "b", mode="quick"))
    lying = replace(result, provenance={**result.provenance, "specification": other})
    assert [item.code for item in manager.freshness(one, lying, tables).reasons] == ["unverifiable"]
    assert [item.code for item in v.compare_history(result, lying).reasons] == ["configuration_unknown"]


def test_results_go_where_their_date_says():
    truth = pl.DataFrame({"id": [1], "x": [1]})
    tables, manager, one = Tables(truth=truth, work=truth), v.SessionManager(), session()
    first = manager.run_binding(one, "b", tables)
    old = replace(first, run_id="old", provenance={**first.provenance, "started_at": "2001-01-01T00:00:00.000Z"})
    manager.add("s", old)
    assert first.provenance["started_at"] > "2026" and manager.history("s") == (old, first)


# -- runs at once -------------------------------------------------------------------------------------

def test_a_run_id_that_is_working_is_not_used(tmp_path):
    truth = pl.DataFrame({"id": [1, 2], "x": [1, 2]})
    tables, manager, one, told = Tables(truth=truth, work=truth.reverse()), v.SessionManager(), session(), []

    def again(event):
        if event["phase"] == "layer" and not told:
            refused(lambda: manager.run_binding(one, "b", tables, v.ExecutionContext(run_id="r"), reuse=False))
            told.append(True)
    result = manager.run_binding(one, "b", tables, context(tmp_path, "r", progress=again))
    assert told and manager.history("s") == (result,)
    manager.forget("s")
    with pytest.raises(KeyError):  # and it is free when a run ends badly
        manager.run_binding(one, "b", tables, v.ExecutionContext(run_id="x", progress=lambda event: {}["no"]))
    assert manager.run_binding(one, "b", tables, v.ExecutionContext(run_id="x")).equivalence == "exact"


def test_many_at_once(tmp_path):
    truth = pl.DataFrame({"id": [1, 2], "x": [1, 2]})
    tables, manager, one = Tables(truth=truth, work=truth.reverse()), v.SessionManager(), session()
    found, failed = [], []

    def work():
        try:
            found.append(manager.run_binding(one, "b", tables, context(tmp_path, "same"), reuse=False))
        except v.ValidationError as exc:
            failed.append(exc.code)
    threads = [threading.Thread(target=work) for _ in range(4)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    assert len(found) == 1 and failed == ["invalid_spec"] * 3 and manager.history("s") == tuple(found)


# -- resolvers and dependencies -----------------------------------------------------------------------

def test_a_dictionary_of_datasets_tells_about_their_steps():
    graph = {S("lgd"): (S("rec"),), S("report"): (S("lgd", "join"),)}
    one = v.ValidationSession("s", bindings=tuple(
        v.ValidationBinding(name, working=state, reference=S("sas")) for name, state in (
            ("lgd", S("lgd", "join")), ("report", S("report")), ("other", S("other")))))
    manager = v.SessionManager()
    assert manager.invalidate(one, S("rec"), graph) == {"lgd", "report"}
    assert manager.invalidate(one, S("rec"), {S("lgd", "join"): (S("rec"),), S("report"): (S("lgd"),)}) == {
        "lgd", "report"}
    assert manager.invalidate(one, S("rec"), {S("lgd", "join"): (), S("lgd", "more"): (S("rec"),)}) == set()


def test_a_pinned_state_that_changes():
    """It was deleted, or written again: whatever compares it, or is made from it, is affected."""
    pinned = S("rec", revision="r", mode="pinned")
    later = v.StateRef.from_dict({**pinned.to_dict(), "of_a_later_version": 1})
    one = v.ValidationSession("s", bindings=(
        v.ValidationBinding("direct", working=S("a"), reference=pinned),
        v.ValidationBinding("made", working=S("lgd"), reference=S("sas")),
        v.ValidationBinding("live", working=S("rec"), reference=S("sas"))))
    for changed in (pinned, later):
        assert v.SessionManager().invalidate(one, changed, {S("lgd"): (pinned,)}) == {"direct", "made"}


def test_a_resolver_that_gives_the_same_state_without_what_it_does_not_know():
    truth = pl.DataFrame({"id": [1], "x": [1]})
    tables = Tables(truth=truth, work=truth)
    later = v.StateRef.from_dict({**S("work").to_dict(), "of_a_later_version": 1})
    given = tables.resolve
    tables.resolve = lambda ref: given(S(ref.dataset_id))
    assert v.SessionManager().run_binding(session(working=later), "b", tables).equivalence == "exact"


def test_a_resolver_that_fails():
    truth = pl.DataFrame({"id": [1], "x": [1]})
    tables, manager, one = Tables(truth=truth, work=truth), v.SessionManager(), session()

    def broken(ref):
        raise KeyError(ref)
    tables.state_dependencies = broken
    result = manager.run_binding(one, "b", tables)  # they only help to explain
    assert result.equivalence == "exact" and result.provenance["dependencies"] == ()
    assert manager.invalidate(one, S("far"), broken) == {"b"}
    tables.revisions = {"work": 5}
    refused(lambda: manager.freshness(one, result, tables))
    refused(lambda: manager.run_binding(one, "b", tables))

    def stopped(ref):
        raise v.ValidationError("resource_exhausted", "No memory")
    tables.revision = stopped
    refused(lambda: manager.freshness(one, result, tables), "resource_exhausted")


def test_a_dependency_that_nobody_knows_did_not_change():
    truth = pl.DataFrame({"id": [1], "x": [1]})
    tables, manager, one = Tables(truth=truth, work=truth, dep=truth), v.SessionManager(), session()
    tables.uses = {"work": (S("dep"),)}
    result = manager.run_binding(one, "b", tables)
    tables.frames["work"] = truth.with_columns(x=pl.Series([2]))
    tables.revisions = {"dep": None}
    assert list(manager.freshness(one, result, tables).reasons[0].details["dependencies"]) == []


def test_a_pinned_state_that_became_another():
    truth = pl.DataFrame({"id": [1], "x": [1]})
    tables, manager = Tables(truth=truth, work=truth), v.SessionManager()
    tables.revisions = {"truth": "one"}
    one = session(reference=S("truth", revision="one", mode="pinned"))
    result = manager.run_binding(one, "b", tables)
    assert manager.freshness(one, result, tables).status == "fresh"
    tables.revisions = {"truth": "two"}
    told = manager.freshness(one, result, tables)
    assert (told.status, [item.code for item in told.reasons]) == ("unavailable", ["missing_state"])


def test_decimals_in_metrics(tmp_path):
    truth = pl.DataFrame({"id": [1, 2], "x": [Decimal("1.10"), Decimal("2.00")]})
    _, _, found = two(tmp_path, truth, truth, truth.with_columns(x=pl.Series([Decimal("1.10"), Decimal("5.00")])))
    sums = next(item for item in found.metrics if item.id == "profile.sum.working" and item.scope.column == "x")
    assert (sums.status, Decimal(sums.delta), sums.unit) == ("changed", Decimal(3), "decimal")
    assert rv.same_state(S("a"), S("a")) and not rv.same_state(S("a"), S("a", "b"))
