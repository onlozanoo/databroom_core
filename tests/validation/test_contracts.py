"""The validation contracts (stage V01): what is valid, round trips, versions and digests."""

import copy
import json
import math
import pickle
import subprocess
import sys
from pathlib import Path

import jsonschema
import pytest

from databroom import validation as v

SPEC_DIGEST = "4ba962447b3c7fd608cad43199b8714494193ed6108e49a6e0da3e21a6d89988"

FIXTURES = Path(__file__).resolve().parent / "fixtures"


def read(name):
    return json.loads((FIXTURES / name).read_text(encoding="utf-8"))


@pytest.fixture
def session():
    return read("session.json")


@pytest.fixture
def result():
    return read("result.json")


def changed(document, change):
    document = copy.deepcopy(document)
    change(document)
    return document


def strict_json(document):
    """As any JSON reader takes it: NaN and Infinity are not JSON."""
    return json.loads(json.dumps(document, allow_nan=False))


# -- sessions ---------------------------------------------------------------

def test_session_roundtrip(session):
    loaded = v.load_session(session)
    assert v.dump_session(loaded) == session
    assert v.load_session(strict_json(v.dump_session(loaded))) == loaded
    main, other = loaded.bindings
    assert (main.id, other.id) == ("main", "main_v2")
    assert main.working == other.working and main.reference != other.reference
    assert main.primary and not other.primary
    assert main.mapping.pairs == (("LGD", "lgd"), ("ID", "id")) and other.mapping is None
    assert other.extra["x_note"]["weights"] == (1, 2.5) and loaded.extra["x_future"]["kept"] == (None, True, "ñ")


def test_a_session_made_in_python_is_the_same_as_its_document():
    current, pinned = v.StateRef("work"), v.StateRef("ref", revision="r1", mode="pinned")
    made = v.ValidationSession("s", bindings=[v.ValidationBinding("b", current, pinned)])
    document = v.dump_session(made)
    assert v.load_session(document) == made
    assert document["format"] == v.SESSION_FORMAT and document["version"] == v.SESSION_VERSION
    assert document["bindings"][0]["profile_id"] == v.STRICT_PROFILE_ID
    minimal = {"format": v.SESSION_FORMAT, "version": 1, "id": "s", "bindings": [
        {"id": "b", "working": {"dataset_id": "work"},
         "reference": {"dataset_id": "ref", "revision": "r1", "mode": "pinned"}}]}
    assert v.load_session(minimal) == made
    assert v.canonical_digest(minimal) == v.canonical_digest(document)


def test_the_document_is_copied_and_the_contracts_cannot_change(session):
    loaded = v.load_session(session)
    before = v.dump_session(loaded)
    session["presentation"]["tab"] = "other"
    session["x_future"]["kept"].append("more")
    v.dump_session(loaded)["bindings"][0]["id"] = "other"
    assert v.dump_session(loaded) == before
    with pytest.raises(AttributeError):
        loaded.id = "x"
    with pytest.raises(TypeError):
        loaded.presentation["tab"] = "x"
    assert pickle.loads(pickle.dumps(loaded)) == loaded == copy.deepcopy(loaded)
    assert len({binding.working for binding in loaded.bindings}) == 1  # states can be the nodes of a graph


def test_presentation_does_not_change_the_digest(session):
    digest = v.canonical_digest(session)
    assert v.canonical_digest(changed(session, lambda d: d.update(presentation={"tab": "content"}))) == digest
    assert v.canonical_digest(changed(session, lambda d: d.pop("presentation"))) == digest
    assert v.canonical_digest(changed(session, lambda d: d.update(name="Other"))) == digest
    assert v.canonical_digest(dict(reversed(list(session.items())))) == digest
    for change in (lambda d: d["bindings"][0]["reference"].update(revision="sha256:zz"),
                   lambda d: d["profiles"][0]["column_overrides"]["LGD"].update(atol=0.1),
                   lambda d: d["settings"].update(engine="polars"),
                   lambda d: d["bindings"][0]["mapping"]["pairs"].pop(0),
                   lambda d: d["bindings"][0]["matching"]["keys"].pop(),
                   lambda d: d["bindings"][0].update(primary=False),
                   lambda d: d["x_future"].update(kept=[])):  # unknown, so it may matter
        assert v.canonical_digest(changed(session, change)) != digest


def test_the_digest_is_stable_and_strict():
    # written down: a digest kept with a result must be the same in another process and version
    assert v.canonical_digest({"b": [1.0, True, None], "a": "ñ"}) == \
        "0d5115b86070cfce0d7e6df7bd660ed6640c6bbadde2e28774b8a09e3b7dac01"
    assert v.canonical_digest({"a": 1}) == v.canonical_digest({"a": 1.0})  # JavaScript writes 1.0 as 1
    assert v.canonical_digest({"a": 1}) != v.canonical_digest({"a": True})
    assert v.canonical_digest({"a": -0.0}) == v.canonical_digest({"a": 0})
    assert v.canonical_digest({"presentation": 1}) != v.canonical_digest({"presentation": 2})  # only of a session
    for value in (math.nan, math.inf, object(), {1: "a"}, {1, 2}):
        with pytest.raises(v.ValidationError) as error:
            v.canonical_digest({"a": value})
        assert error.value.code == "invalid_spec"


def test_unknown_version(session, result):
    for document, key, load in ((session, "version", v.load_session), (result, "schema_version", v.load_result)):
        document[key] = 999
        before = copy.deepcopy(document)
        with pytest.raises(v.ValidationError) as error:
            load(document)
        assert error.value.code == "unsupported_version" and "999" in str(error.value)
        assert document == before


def test_a_pinned_state_needs_its_revision(session):
    session["bindings"][0]["reference"]["revision"] = None
    with pytest.raises(v.ValidationError) as error:
        v.load_session(session)
    assert error.value.code == "invalid_spec" and error.value.path == "bindings[0].reference.revision"
    with pytest.raises(v.ValidationError):  # a current state follows its dataset: a revision would be ignored
        v.StateRef("d", revision="r1")


@pytest.mark.parametrize("code, change", [
    ("invalid_spec", lambda d: d.pop("format")),
    ("invalid_spec", lambda d: d.update(format="databroom-workflow")),
    ("invalid_spec", lambda d: d.update(version="1")),
    ("invalid_spec", lambda d: d.update(version=True)),
    ("invalid_spec", lambda d: d.update(version=0)),
    ("invalid_spec", lambda d: d.update(id=" ")),
    ("invalid_spec", lambda d: d.update(name=3)),
    ("invalid_spec", lambda d: d.update(bindings={})),
    ("invalid_spec", lambda d: d.update(presentation=[])),
    ("invalid_spec", lambda d: d.update(x_future=math.nan)),
    ("invalid_spec", lambda d: d["settings"].update(engine="duckdb")),
    ("invalid_spec", lambda d: d["settings"].update(execution_mode="always")),
    ("invalid_spec", lambda d: d["bindings"].append(d["bindings"][0])),
    ("invalid_spec", lambda d: d["bindings"][1].update(primary=True)),
    ("invalid_spec", lambda d: d["bindings"][1].update(primary="yes")),
    ("invalid_spec", lambda d: d["bindings"][0].update(profile_id="missing")),
    ("invalid_spec", lambda d: d["bindings"][0].pop("working")),
    ("invalid_spec", lambda d: d["bindings"][0]["working"].update(mode="latest")),
    ("invalid_mapping", lambda d: d["bindings"][0]["mapping"]["pairs"].append(["ID", "other"])),
    ("invalid_mapping", lambda d: d["bindings"][0]["mapping"]["pairs"].append(["OTHER", "id"])),
    ("invalid_mapping", lambda d: d["bindings"][0]["mapping"].update(pairs=[["ID"]])),
    ("invalid_mapping", lambda d: d["bindings"][0]["mapping"].update(pairs=["ID"])),
    ("invalid_spec", lambda d: d["bindings"][0]["matching"].update(strategy="fuzzy")),
    ("invalid_spec", lambda d: d["bindings"][0]["matching"].update(null_policy="join")),
    ("invalid_key", lambda d: d["bindings"][0]["matching"].update(keys=[])),
    ("invalid_key", lambda d: d["bindings"][0]["matching"].update(strategy="multiset")),
    ("invalid_key", lambda d: d["bindings"][0]["matching"].update(keys=[["ID", "id"], ["ID", "id"]])),
    ("invalid_key", lambda d: d["bindings"][0]["matching"].update(keys=[["ID", "lgd"]])),
    ("invalid_spec", lambda d: d["profiles"].append(d["profiles"][0])),
    ("invalid_spec", lambda d: d["profiles"][0].update(id="strict")),
    ("invalid_spec", lambda d: d["profiles"][0].update(revision=0)),
    ("invalid_spec", lambda d: d["profiles"][0]["global_rule"].update(atol=-1)),
    ("invalid_spec", lambda d: d["profiles"][0]["global_rule"].update(atol=math.inf)),
    ("invalid_spec", lambda d: d["profiles"][0]["global_rule"].update(rtol="0.1")),
    ("invalid_spec", lambda d: d["profiles"][0]["global_rule"].update(case_sensitive=1)),
    ("invalid_spec", lambda d: d["profiles"][0]["type_overrides"].update(float=[])),
    ("invalid_spec", lambda d: d["profiles"][0]["acceptance_rules"][0].update(operator="=<")),
    ("invalid_spec", lambda d: d["profiles"][0]["acceptance_rules"][0].update(threshold=None)),
    ("invalid_spec", lambda d: d["profiles"][0]["acceptance_rules"][0].update(threshold=True)),
    ("invalid_spec", lambda d: d["profiles"][0]["acceptance_rules"][0].update(threshold="0")),
    ("invalid_spec", lambda d: d["profiles"][0]["acceptance_rules"][0]["scope"].update(level="segment")),
    ("invalid_spec", lambda d: d["profiles"][0]["acceptance_rules"][0]["scope"].update(column=None)),
    ("invalid_spec", lambda d: d["profiles"][0]["acceptance_rules"][0].update(scope={"level": "layer"})),
    ("invalid_spec", lambda d: d["profiles"][0]["acceptance_rules"][0].update(
        scope={"level": "global", "column": "LGD"})),
    ("invalid_spec", lambda d: d["profiles"][0]["acceptance_rules"][0].update(
        scope={"level": "global", "layer": "content"})),
])
def test_invalid_sessions_are_refused(session, code, change):
    with pytest.raises(ValueError) as error:
        v.load_session(changed(session, change))
    assert isinstance(error.value, v.ValidationError) and error.value.code == code


@pytest.mark.parametrize("path, change", [
    ("settings.engine", lambda d: d["settings"].update(engine="x")),
    ("bindings[1].working.dataset_id", lambda d: d["bindings"][1]["working"].pop("dataset_id")),
    ('profiles[0].column_overrides["a.b"].atol',
     lambda d: d["profiles"][0]["column_overrides"].update({"a.b": {"atol": -1}})),
    ("profiles[0].acceptance_rules[1].operator", lambda d: d["profiles"][0]["acceptance_rules"][1].update(operator="")),
    ("presentation", lambda d: d["presentation"].update(tab=math.nan)),
    ("bindings[1].x_note", lambda d: d["bindings"][1].update(x_note=math.inf)),
])
def test_an_error_says_where_it_is(session, path, change):
    with pytest.raises(v.ValidationError) as error:
        v.load_session(changed(session, change))
    assert error.value.path == path


def nodes(value, path=()):
    yield path
    items = value.items() if isinstance(value, dict) else enumerate(value) if isinstance(value, list) else ()
    for key, item in items:
        yield from nodes(item, path + (key,))


@pytest.mark.parametrize("name, load, dump", [("session.json", v.load_session, v.dump_session),
                                              ("result.json", v.load_result, v.dump_result)])
def test_a_broken_document_is_refused_or_read_and_nothing_else(name, load, dump):
    deep = []
    for _ in range(600):
        deep = [deep]
    accepted = 0
    for path in list(nodes(read(name)))[1:]:
        for value in (None, [], {}, "", 0, -1, 1.5, True, math.inf, 10 ** 400, [[]], {"a": None}, {1: 2}, deep):
            document = read(name)
            parent = document
            for key in path[:-1]:
                parent = parent[key]
            parent[path[-1]] = value
            try:
                dumped = dump(load(document))
            except v.ValidationError:
                continue
            accepted += 1
            assert dump(load(strict_json(dumped))) == dumped, (path, value)
    assert accepted > 100


@pytest.mark.parametrize("document", [None, [], "x", 1])
def test_other_things_are_not_a_session(document):
    for load in (v.load_session, v.load_result, v.load_spec):
        with pytest.raises(v.ValidationError) as error:
            load(document)
        assert error.value.code == "invalid_spec"


def test_loading_opens_no_file(session, monkeypatch):
    session["bindings"][0]["reference"]["dataset_id"] = "C:/does/not/exist.csv"
    monkeypatch.setattr("builtins.open", lambda *a, **k: pytest.fail("a file was opened"))
    v.load_session(session)


# -- tolerances -------------------------------------------------------------

def test_strict_is_the_default():
    rule = v.ToleranceRule()
    assert (rule.atol, rule.rtol) == (0.0, 0.0)
    assert not rule.allow_compatible_dtype and not rule.null_equivalence
    assert rule.case_sensitive and rule.order_required


def test_an_override_changes_only_its_fields():
    rule = v.ToleranceRule(atol=0.01).override(v.ToleranceOverride(rtol=0.5)).override(
        v.ToleranceOverride(atol=0, null_equivalence=True))
    assert rule == v.ToleranceRule(atol=0.0, rtol=0.5, null_equivalence=True)
    assert v.ToleranceOverride(atol=0).to_dict() == {"atol": 0.0} and v.ToleranceOverride().to_dict() == {}
    assert v.ToleranceOverride.from_dict({"later": 1}).to_dict() == {"later": 1}


# -- what a run is asked for ------------------------------------------------

def spec(**changes):
    binding = v.ValidationBinding("b", v.StateRef("w"), v.StateRef("r", revision="r1", mode="pinned"), profile_id="p")
    return v.ValidationSpec(binding, v.ValidationProfile("p"), **changes)


def test_a_spec_round_trip():
    made = spec(layers=["structure", "types"], mode="quick", sample_config=v.SampleConfig(100, seed=7),
                engine="polars")
    document = strict_json(v.dump_spec(made))
    assert v.load_spec(document) == made and v.dump_spec(v.load_spec(document)) == document
    assert spec().layers == v.LAYERS and spec().mode == "full" and spec().sample_config is None
    assert v.canonical_digest(v.dump_spec(spec())) != v.canonical_digest(document)
    with pytest.raises(v.ValidationError) as error:
        v.load_spec(dict(document, version=2))
    assert error.value.code == "unsupported_version"
    minimal = {"format": v.SPEC_FORMAT, "version": 1, "effective_profile": {"id": "p"}, "binding": {
        "id": "b", "profile_id": "p", "working": {"dataset_id": "w"},
        "reference": {"dataset_id": "r", "revision": "r1", "mode": "pinned"}}}
    assert v.load_spec(minimal) == spec()
    # written down: a new optional key, or writing the defaults, must not change the digests that results keep
    assert v.canonical_digest(minimal) == v.canonical_digest(v.dump_spec(spec())) == SPEC_DIGEST


def test_the_profile_of_a_spec_is_the_one_of_its_binding():
    current, pinned = v.StateRef("w"), v.StateRef("r", revision="r1", mode="pinned")
    strict = v.ValidationBinding("b", current, pinned)
    rules = [v.AcceptanceRule("matching.extra", "==", 0)]
    assert v.ValidationSpec(strict, v.ValidationProfile("strict", acceptance_rules=rules))
    for profile in (v.ValidationProfile("other"),
                    v.ValidationProfile("strict", global_rule=v.ToleranceOverride(atol=5)),
                    v.ValidationProfile("strict", type_overrides={"text": v.ToleranceOverride(case_sensitive=False)}),
                    v.ValidationProfile("strict", column_overrides={"a": v.ToleranceOverride(rtol=0.1)})):
        with pytest.raises(v.ValidationError):
            v.ValidationSpec(strict, profile)


def test_the_header_of_a_document_is_not_an_extra_key():
    for key in ("format", "version"):
        with pytest.raises(v.ValidationError):
            v.ValidationSession("s", extra={key: "x"})
    with pytest.raises(v.ValidationError):
        outcome(extra={"format": "x"})


@pytest.mark.parametrize("changes", [
    {"layers": []}, {"layers": ["structure", "structure"]}, {"layers": ["other"]}, {"layers": "types"},
    {"mode": "incremental"}, {"engine": "spark"}, {"sample_config": 100},
])
def test_invalid_specs_are_refused(changes):
    with pytest.raises(v.ValidationError) as error:
        spec(**changes)
    assert error.value.code == "invalid_spec"


@pytest.mark.parametrize("arguments", [{"rows": 0, "seed": 1}, {"rows": 10}, {"rows": 10, "seed": -1},
                                       {"rows": 10, "take": "best"}, {"rows": 10, "take": "first", "seed": 1}])
def test_a_random_sample_can_be_repeated(arguments):
    with pytest.raises(v.ValidationError):
        v.SampleConfig(**arguments)


# -- results ----------------------------------------------------------------

def layer(layer_id="content", **changes):
    return v.LayerResult(layer_id, **{"execution": "completed", "coverage": "full", **changes})


def excluded(layer_id):
    return layer(layer_id, coverage="not_evaluated", excluded=True)


def every_layer(**changes):
    """All the layers of a run, without differences; ``changes`` has other fields for some of them."""
    found = []
    for name in v.LAYERS:
        fields = {"equivalence": "undetermined" if name == "profile" else "exact", **changes.get(name, {})}
        found.append(layer(name, **fields))
    return found


REJECTED = {"content": {"equivalence": "rejected"}}


def outcome(**changes):
    return v.ValidationResult(**{"run_id": "r", "binding_id": "b", "revisions": v.Revisions("r1", "w1"),
                                 "spec_digest": "d", "execution": "completed", "coverage": "full",
                                 "layers": every_layer(), **changes})


def test_result_roundtrip(result):
    loaded = v.load_result(result)
    assert v.dump_result(loaded) == result
    assert v.load_result(strict_json(v.dump_result(loaded))) == loaded
    assert loaded.layers[4].metrics[1].value == math.inf
    result["x_future"] = {"a": 1}
    result["layers"][0]["x_future"] = 2
    assert v.dump_result(v.load_result(result)) == result


def test_result_status_dimensions():
    """Execution, coverage, equivalence and acceptance are told apart, and none promises what the others deny."""
    different = every_layer(**REJECTED)
    assert outcome(equivalence="rejected", acceptance="rejected", layers=different).equivalence == "rejected"
    assert outcome(equivalence="rejected", acceptance="passed", layers=different).acceptance == "passed"
    tolerated = every_layer(content={"equivalence": "accepted"})
    assert outcome(equivalence="accepted", acceptance="rejected", layers=tolerated)  # another criterion failed
    assert outcome(equivalence="exact", acceptance="passed").coverage == "full"
    assert outcome().equivalence == outcome().acceptance == "undetermined"
    for coverage in ("sampled", "partial"):
        part = [layer(coverage=coverage, equivalence="rejected")]
        assert outcome(coverage=coverage, equivalence="rejected", layers=part)  # differences seen are real
        for claim in ({"equivalence": "exact"}, {"equivalence": "accepted"}, {"acceptance": "passed"}):
            with pytest.raises(v.ValidationError):
                outcome(coverage=coverage, layers=[layer(coverage=coverage)], **claim)
        for equivalence in ("exact", "accepted"):
            with pytest.raises(v.ValidationError):
                layer(coverage=coverage, equivalence=equivalence)


def test_full_is_about_the_layers_that_were_not_excluded():
    """Without a key only the structure, the types and the profile can be looked at. That is a full run of what was
    asked for, and it says what it left out; it can pass its criteria, but it never says that the data is the same."""
    layers = [layer("structure", equivalence="exact"), layer("types", equivalence="exact"), layer("profile"),
              excluded("matching"), excluded("content")]
    assert outcome(layers=layers, acceptance="passed").equivalence == "undetermined"
    for equivalence in ("exact", "accepted"):
        with pytest.raises(v.ValidationError):
            outcome(layers=layers, equivalence=equivalence)
    with pytest.raises(v.ValidationError):  # a layer that is not there is not told about
        outcome(layers=layers[:3])
    without_profile = [excluded("profile") if item.layer_id == "profile" else item for item in every_layer()]
    assert outcome(layers=without_profile, equivalence="exact")
    assert outcome(layers=every_layer() + [layer("another")])
    with pytest.raises(v.ValidationError):  # a layer of a later version that did not say it is the same
        outcome(layers=every_layer() + [layer("another")], equivalence="exact")
    for claim in ({"coverage": "full"}, {"coverage": "sampled"}, {"excluded": 1}):
        with pytest.raises(v.ValidationError):
            layer(**{"coverage": "not_evaluated", "excluded": True, **claim})


ARTIFACT = v.ArtifactRef("a", "missing", "parquet", 1, "omitted")


@pytest.mark.parametrize("changes", [
    {"layers": every_layer(content={"coverage": "partial", "equivalence": "undetermined"})},
    {"layers": every_layer(types={"coverage": "not_evaluated", "equivalence": "undetermined"})},
    {"layers": []},
    {"equivalence": "exact", "layers": every_layer(content={"equivalence": "accepted"})},
    {"equivalence": "exact", "layers": every_layer(types={"equivalence": "undetermined"})},
    {"equivalence": "accepted", "layers": every_layer(**REJECTED)},
    {"equivalence": "rejected"},
    {"equivalence": "undetermined", "layers": every_layer(**REJECTED)},
    {"coverage": "not_evaluated"},
    {"coverage": "partial", "layers": []},
    {"coverage": "not_evaluated", "acceptance": "rejected", "layers": []},
    {"execution": "cancelled"}, {"execution": "running"}, {"execution": "error"},
    {"coverage": "partial", "layers": [layer(execution="running", coverage="partial")]},
    {"layers": every_layer() + [layer()]},
    {"layers": every_layer(types={"artifacts": [ARTIFACT]}, content={"artifacts": [ARTIFACT]})},
    {"artifacts": [ARTIFACT, ARTIFACT]},
    {"schema_version": 2}, {"run_id": ""}, {"revisions": {}}, {"provenance": {"at": object()}},
])
def test_a_result_cannot_claim_more_than_its_layers(changes):
    with pytest.raises(v.ValidationError):
        outcome(**changes)


def test_a_layer_that_did_not_start_saw_nothing():
    assert layer(execution="pending", coverage="not_evaluated") and layer(execution="running", coverage="partial")
    with pytest.raises(v.ValidationError):
        layer(execution="pending", coverage="partial")


def test_a_run_that_did_not_end_is_a_result_too():
    for execution in ("pending", "running", "cancelled", "error"):
        ended = outcome(execution=execution, coverage="not_evaluated", layers=[])
        assert v.load_result(v.dump_result(ended)) == ended
    some = [layer("structure"), layer("content", execution="cancelled", coverage="partial", equivalence="rejected")]
    for equivalence in ("rejected", "undetermined"):
        assert outcome(execution="cancelled", coverage="partial", equivalence=equivalence, layers=some)


@pytest.mark.parametrize("number, name", [(math.nan, "nan"), (math.inf, "inf"), (-math.inf, "-inf")])
def test_non_finite_numbers_are_legal_json(number, name):
    metric = v.Metric("m", number)
    document = strict_json(metric.to_dict())
    assert document["value"] == {"non_finite": name}
    assert v.Metric.from_dict(document) == metric  # also NaN, which is not equal to itself
    assert v.Metric("m", name).to_dict()["value"] == name  # the text is not taken for the number
    page = v.QueryPage([{"ref": number, "work": 1.5}], total=1, offset=0, limit=10)
    assert strict_json(page.to_dict())["rows"] == [{"ref": {"non_finite": name}, "work": 1.5}]
    assert strict_json(v.QueryPage.from_dict(strict_json(page.to_dict())).to_dict()) == strict_json(page.to_dict())
    with pytest.raises(v.ValidationError):
        v.Diagnostic("c", "m", details={"value": number})


def test_data_that_looks_like_a_mark_is_not_taken_for_one():
    page = v.QueryPage([{"non_finite": "nan"}], total=1, offset=0, limit=1)  # a table with a column of that name
    assert page.rows[0]["non_finite"] == "nan" and v.QueryPage.from_dict(strict_json(page.to_dict())) == page
    with pytest.raises(v.ValidationError):  # it could not be told from a number once written
        v.QueryPage([{"a": {"non_finite": "nan"}}], total=1, offset=0, limit=1)


@pytest.mark.parametrize("changes", [
    {"value": object()}, {"value": [1]}, {"value": {"a": 1}}, {"exactness": "close"}, {"denominator": -1},
    {"denominator": math.nan}, {"value": 1, "exactness": "not_evaluated"}, {"unit": 3}, {"scope": "global"},
])
def test_invalid_metrics_are_refused(changes):
    with pytest.raises(v.ValidationError):
        v.Metric(**{"id": "m", "value": 1, **changes})


def test_a_metric_is_given_once_per_scope():
    column = v.Scope("column", column="a")
    assert len(layer(metrics=[v.Metric("m", 1), v.Metric("m", 1, scope=column)]).metrics) == 2
    with pytest.raises(v.ValidationError):
        layer(metrics=[v.Metric("m", 1), v.Metric("m", 2)])


def test_artifacts_and_pages_have_limits():
    assert v.ArtifactRef("a", "missing", "parquet", None, "omitted").locator is None
    for arguments in (("a", "missing", "parquet", 1, "persisted"), ("a", "missing", "parquet", -1, "omitted"),
                      ("a", "missing", "parquet", 1, "gone")):
        with pytest.raises(v.ValidationError):
            v.ArtifactRef(*arguments)
    assert v.QueryPage([], total=0, offset=5, limit=1000).rows == ()
    for arguments in (([], 0, 0, 0), ([], 0, 0, 1001), ([], 0, -1, 10), ([{}, {}], 5, 0, 1), ([{}], 0, 0, 10),
                      ([1], 1, 0, 10)):
        with pytest.raises(v.ValidationError):
            v.QueryPage(*arguments)


# -- what is given while running ----------------------------------------------

def test_a_dataset_handle_is_anything_with_its_methods():
    class Handle:
        engine = "pandas"
        capabilities = frozenset()

        def schema(self):
            return (v.ColumnSpec("c0", "a", "int64", "integer", False),)

        def row_count(self):
            return None

        def iter_batches(self, columns, batch_rows):
            return iter(())

        def identity(self):
            return None

    state = v.ResolvedState(v.StateRef("d"), None, None, Handle(), "sampled")
    assert isinstance(state.dataset, v.DatasetHandle) and not isinstance(object(), v.DatasetHandle)
    with pytest.raises(v.ValidationError):
        v.ResolvedState(v.StateRef("d"), None, None, object(), "full")
    with pytest.raises(v.ValidationError):  # another revision than the pinned one is never taken in its place
        v.ResolvedState(v.StateRef("d", revision="r1", mode="pinned"), "r2", None, Handle(), "full")
    found = v.MatchingResult("key", "full", matched=2, missing=1, extra=1, handles={"missing": Handle()})
    assert found.ambiguous == 0 and set(found.handles) == {"missing"}
    with pytest.raises(TypeError):
        found.handles["other"] = Handle()
    for handles in (None, {"missing": object()}):
        with pytest.raises(v.ValidationError):
            v.MatchingResult("key", "full", matched=0, missing=0, extra=0, handles=handles)
    with pytest.raises(v.ValidationError):
        v.ResolvedState(v.StateRef("d"), None, None, Handle(), "most")
    with pytest.raises(v.ValidationError):
        v.MatchingResult("key", "full", matched=-1, missing=0, extra=0)
    with pytest.raises(v.ValidationError):  # it depends on the order of the rows, and says so
        v.MatchingResult("occurrence", "full", matched=1, missing=0, extra=0)


def test_cancelling_is_an_error_with_a_code():
    asked = []
    token = v.CancelToken(lambda: bool(asked))
    context = v.ExecutionContext(cancel_token=token)
    context.cancel_token.check()
    asked.append(1)
    with pytest.raises(v.ValidationError) as error:
        context.cancel_token.check()
    assert error.value.code == "cancelled" and error.value.code in v.ERROR_CODES
    v.ExecutionContext().cancel_token.check()  # nothing can cancel it
    with pytest.raises(v.ValidationError):
        v.ResourceBudget(memory_bytes=0)
    with pytest.raises(ValueError):
        v.ValidationError("whatever", "not one of the codes")


# -- schemas and the package ------------------------------------------------

def test_the_json_schemas_agree_with_the_readers(session, result):
    for schema, documents in ((v.session_schema(), [session, v.dump_session(v.ValidationSession("s"))]),
                              (v.result_schema(), [result, v.dump_result(outcome())])):
        jsonschema.Draft202012Validator.check_schema(schema)
        for document in documents:
            jsonschema.validate(document, schema)
    for change in (lambda d: d.update(version=2), lambda d: d.pop("id"), lambda d: d["settings"].update(engine="x"),
                   lambda d: d["bindings"][0]["reference"].update(revision=None),
                   lambda d: d["bindings"][0]["working"].update(revision="r1"),
                   lambda d: d["bindings"][0]["matching"].update(strategy="fuzzy"),
                   lambda d: d["profiles"][0]["global_rule"].update(atol=-1),
                   lambda d: d["profiles"][0]["acceptance_rules"][0]["scope"].update(level="segment")):
        with pytest.raises(jsonschema.ValidationError):
            jsonschema.validate(changed(session, change), v.session_schema())
    for change in (lambda d: d.update(coverage="most"), lambda d: d["layers"][4]["metrics"][0].update(value=[1]),
                   lambda d: d["layers"][4]["artifacts"][0].update(row_count=-1)):
        with pytest.raises(jsonschema.ValidationError):
            jsonschema.validate(changed(result, change), v.result_schema())


def test_every_name_is_exported():
    assert len(set(v.__all__)) == len(v.__all__)
    assert [name for name in v.__all__ if not hasattr(v, name)] == []


def test_the_contracts_need_no_engine_and_no_interface():
    code = ("import sys; before = set(sys.modules); import databroom.validation.schema; "
            "new = set(sys.modules) - before; "
            "print(sorted(m for m in new if m.startswith('databroom.workflow') or 'databroom_gui' in m))")
    done = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True)
    assert done.returncode == 0, done.stderr
    assert done.stdout.strip() == "[]"
