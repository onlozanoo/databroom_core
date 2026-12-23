"""Branches at the same time: they really are, they give the same as one after another, and what stops one stops all."""

import contextlib
import threading
import time
import warnings

import pandas as pd
import pytest

from databroom import workflow as wf
from databroom.core import custom, memory
from databroom.workflow import executor
from tests.workflow.graphs import concat, edge, flow, operation, output, source
from tests.workflow.graphs_own import custom as custom_node
from tests.workflow.graphs_own import pipeline, subpipeline
from tests.workflow.runs import chain, files, loans, statuses, totals

SECONDS = 20  # more than anything here takes: a test that waits this long has failed


def fan(count, make=operation, tail=()):
    """One source and ``count`` branches of it, "n0", "n1"…, each with its output."""
    names = [f"n{number}" for number in range(count)]
    return flow([source("s", "loans"), *[make(name) for name in names], *[output(f"out_{name}") for name in names]],
                [link for name in names for link in (edge("s", name), edge(name, f"out_{name}"))])


@contextlib.contextmanager
def watched(during=lambda name: None):
    """What runs while each operation does: ``active`` (now), ``most`` (at once), ``order`` and ``threads``."""
    lock, real = threading.Lock(), executor._run_operation
    seen = {"active": set(), "most": 0, "order": [], "threads": {}}

    def run(node, inputs):
        with lock:
            seen["active"].add(node["id"])
            seen["order"].append(node["id"])
            seen["threads"][node["id"]] = threading.current_thread()
            seen["most"] = max(seen["most"], len(seen["active"]))
        try:
            during(node["id"])
            return real(node, inputs)
        finally:
            with lock:
                seen["active"].discard(node["id"])

    patch = pytest.MonkeyPatch()
    patch.setattr(executor, "_run_operation", run)
    try:
        yield seen
    finally:
        patch.undo()


def meeting(count):
    """Only ends when ``count`` nodes are inside at the same time."""
    barrier = threading.Barrier(count, timeout=SECONDS)
    return lambda name: barrier.wait()


@pytest.mark.parametrize("asked, at_once", [({}, 2), ({"limits": {"parallel": 3}}, 3)])
def test_branches_run_at_the_same_time(tmp_path, asked, at_once):
    with watched(meeting(at_once)) as seen:
        result = wf.run_workflow(fan(at_once), inputs=loans(tmp_path), **asked)
    assert result.status == "success" and seen["most"] == at_once
    assert list(result.nodes) == ["s", *[f"n{n}" for n in range(at_once)], *[f"out_n{n}" for n in range(at_once)]]


def test_never_more_than_the_limit_and_one_at_a_time_needs_no_thread(tmp_path):
    with watched(lambda name: time.sleep(0.01)) as seen:
        wf.run_workflow(fan(6), inputs=loans(tmp_path), limits={"parallel": 2})
    assert seen["most"] <= 2
    with watched() as seen:
        wf.run_workflow(fan(3), inputs=loans(tmp_path), limits={"parallel": 1})
    assert seen["most"] == 1 and seen["order"] == ["n0", "n1", "n2"]
    assert set(seen["threads"].values()) == {threading.current_thread()}


def test_a_chain_stays_in_the_thread_that_asked_for_it(tmp_path):
    with watched() as seen:
        wf.run_workflow(chain(operation("one"), operation("two")), inputs=loans(tmp_path), limits={"parallel": 4})
    assert set(seen["threads"].values()) == {threading.current_thread()}


@pytest.mark.parametrize("room", [0, 2**20])
def test_the_same_step_in_two_branches_is_computed_once(tmp_path, room):
    with watched(lambda name: time.sleep(0.05)) as seen:
        result = wf.run_workflow(fan(4), inputs=loans(tmp_path), limits={"parallel": 4},
                                 cache=wf.MemoryCache(max_bytes=room))
    assert result.status == "success" and len(seen["order"]) == 1
    assert sorted(result.nodes[f"n{n}"].cached for n in range(4)) == [False, True, True, True]
    assert all(len(result.data(f"out_n{n}")) == 3 for n in range(4))


def test_when_the_first_of_two_equal_steps_fails_the_other_tries(tmp_path):
    tries = []

    def during(name):
        time.sleep(0.05)
        tries.append(name)
        if len(tries) == 1:
            raise OSError("only this once")

    with watched(during):
        result = wf.run_workflow(fan(2), inputs=loans(tmp_path), cache=wf.MemoryCache(), error_policy="fail_branch")
    assert len(tries) == 2 and sorted(statuses(result)[name] for name in ("n0", "n1")) == ["failed", "success"]


def test_with_little_free_memory_one_waits_for_the_other(tmp_path, monkeypatch):
    monkeypatch.setattr(memory, "available_memory", lambda: 2**20)
    with watched(lambda name: time.sleep(0.02)) as seen:
        result = wf.run_workflow(fan(4), inputs=loans(tmp_path), limits={"parallel": 4})
    assert result.status == "success" and seen["most"] == 1


def failing(name):
    """Two branches: "bad" fails as soon as "late" is running."""
    return flow([source("s", "loans"), operation("bad", "sort_rows", by=["gone"]), name, output("out_bad"),
                 output("out_late")],
                [edge("s", "bad"), edge("s", name["id"]), edge("bad", "out_bad"), edge(name["id"], "out_late")])


@contextlib.contextmanager
def failing_while_slow_works(after):
    """"bad" waits for the first step of the subpipeline "late", which then waits for ``after``."""
    inside, real, patch = threading.Event(), executor._apply_at, pytest.MonkeyPatch()

    def apply(broom, steps, index, sample):
        if steps[index]["function"] == "sort_rows":
            assert inside.wait(SECONDS)
        elif index == 0:
            inside.set()
            assert after.wait(SECONDS)
        return real(broom, steps, index, sample)

    patch.setattr(executor, "_apply_at", apply)
    try:
        yield
    finally:
        patch.undo()


TWO_STEPS = pipeline(("drop_duplicates", {}), ("filter_rows", {"where": "balance > 0"}))


def test_a_failure_stops_what_is_running_between_its_steps(tmp_path):
    stop = threading.Event()
    asked = []

    def interrupt():
        asked.append(True)
        stop.set()

    with failing_while_slow_works(stop):
        result = wf.run_workflow(failing(subpipeline("late", TWO_STEPS)), inputs=loans(tmp_path), interrupt=interrupt)
    assert result.status == "failed" and asked == [True]
    assert statuses(result) == {"s": "success", "bad": "failed", "late": "not_run", "out_bad": "blocked",
                                "out_late": "not_run"}


def test_with_fail_branch_the_others_get_to_their_end(tmp_path):
    failed = threading.Event()
    with failing_while_slow_works(failed):
        result = wf.run_workflow(failing(subpipeline("late", TWO_STEPS)), inputs=loans(tmp_path),
                                 error_policy="fail_branch",
                                 progress=lambda name, status: failed.set() if status == "failed" else None)
    assert result.status == "partial" and result.outputs == {"out_late": "out_late"}
    assert statuses(result)["late"] == "success" and statuses(result)["out_bad"] == "blocked"


def test_giving_up_stops_all_of_them(tmp_path):
    cancelled = threading.Event()
    inside = meeting(2)

    def during(name):
        inside(name)
        cancelled.set()

    with watched(during):
        result = wf.run_workflow(fan(4), inputs=loans(tmp_path), cancel=cancelled.is_set)
    assert result.status == "cancelled" and result.outputs == {}
    assert all(statuses(result)[name] == "cancelled" for name in ("n2", "n3", "out_n0", "out_n3"))


def test_each_one_is_tried_again_on_its_own(tmp_path):
    met, tries = meeting(2), []

    def during(name):
        if len(tries) < 2:
            tries.append(name)
            met(name)
            raise OSError("the disk did not answer")

    def retried(name):
        return {**operation(name), "on_error": {"retries": 1, "wait_seconds": 0}}

    with watched(during):
        result = wf.run_workflow(fan(2, retried), inputs=loans(tmp_path))
    assert result.status == "success" and [len(result.nodes[name].failures) for name in ("n0", "n1")] == [1, 1]


def test_your_own_code_never_overlaps_and_keeps_the_order_of_the_workflow(tmp_path):
    """"own2" could run first: its input is there long before that of "own1"."""
    nodes = [source("s", "loans"), operation("before"), custom_node("own1"), custom_node("own2"), operation("other"),
             output("o1"), output("o2"), output("o3")]
    flow_ = flow(nodes, [edge("s", "before"), edge("before", "own1"), edge("s", "own2"), edge("s", "other"),
                         edge("own1", "o1"), edge("own2", "o2"), edge("other", "o3")])
    with custom.trusted(), watched(lambda name: time.sleep(0.05 if name == "before" else 0.02)) as seen:
        result = wf.run_workflow(flow_, inputs=loans(tmp_path), limits={"parallel": 4}, engine="pandas")
    assert result.status == "success"  # and each thread knew that the code was allowed
    order = [name for name in seen["order"] if name.startswith("own")]
    assert order == ["own1", "own2"]

    running = []

    def alone(name):
        if name.startswith("own"):
            assert not running
            running.append(name)
            time.sleep(0.02)
            running.remove(name)

    with custom.trusted(), watched(alone):
        assert wf.run_workflow(fan(4, lambda name: custom_node(name.replace("n", "own")) | {"id": name}),
                               inputs=loans(tmp_path), limits={"parallel": 4}, engine="pandas").status == "success"


def test_progress_is_told_one_at_a_time_and_every_node_begins_before_it_ends(tmp_path):
    said, inside = [], []

    def progress(name, status):
        assert not inside
        inside.append(name)
        time.sleep(0.001)
        said.append((name, status))
        inside.remove(name)

    wf.run_workflow(fan(5), inputs=loans(tmp_path), limits={"parallel": 4}, progress=progress)
    assert len(said) == 22
    for name in {name for name, _ in said}:
        assert [status for other, status in said if other == name] == ["running", "success"]


def test_an_error_of_who_listens_waits_for_what_is_running(tmp_path):
    finished = []

    def during(name):
        time.sleep(0.1)
        finished.append(name)

    def progress(name, status):
        if name == "n1" and status == "running":
            raise KeyboardInterrupt

    with watched(during), pytest.raises(KeyboardInterrupt):
        wf.run_workflow(fan(2), inputs=loans(tmp_path), progress=progress)
    assert finished == ["n0"] and not [thread for thread in threading.enumerate() if "databroom" in thread.name]


def test_the_warning_filters_are_left_as_they_were(tmp_path):
    def during(name):
        caught = warnings.catch_warnings()
        caught.__enter__()
        warnings.simplefilter("ignore", FutureWarning)
        time.sleep(0.01 if name == "n0" else 0.03)
        caught.__exit__(None, None, None)

    before = list(warnings.filters)
    with watched(during):
        wf.run_workflow(fan(2), inputs=loans(tmp_path))
    assert warnings.filters == before


# ---------------------------------------------------------------------------
# The same results however it runs
# ---------------------------------------------------------------------------

def stacked():
    """The clients twice, by two ways, one over the other: the order of the rows is part of the result."""
    return flow([source("sClients", "clients"), operation("a", "sort_rows", by=["segment"]),
                 operation("b", "filter_rows", where="client_id > 10"), concat("both"), output("out")],
                [edge("sClients", "a"), edge("sClients", "b"), edge("a", "both", "inputs", order=0),
                 edge("b", "both", "inputs", order=1), edge("both", "out")])


CASES = {"totals": totals, "stacked": stacked,
         "pipeline": lambda: chain(subpipeline("pipe", TWO_STEPS), operation("last", "sort_rows", by=["balance"]))}


@pytest.mark.parametrize("engine", ["pandas", "polars"])
@pytest.mark.parametrize("name", CASES)
def test_the_result_is_the_same_however_it_runs(tmp_path, engine, name):
    workflow, given = CASES[name](), files(tmp_path)
    given = {key: given[key] for key in given
             if key in [node["config"].get("source") for node in workflow.nodes]}
    expected = wf.run_workflow(workflow, inputs=given, engine=engine, limits={"parallel": 1})
    document = workflow.document
    document["execution"] = {"cache_policy": "disk"}
    everywhere = wf.parse_workflow(document)
    for parallel in (1, 2, 4):
        caches = {"none": lambda: None, "no room": lambda: wf.MemoryCache(max_bytes=0),
                  "disk": lambda: wf.MemoryCache(max_bytes=0, disk=wf.DiskCache(tmp_path / f"cache{parallel}"))}
        for kind, make in caches.items():
            for keep in ("all", "results"):
                for turn in range(2):  # and again, with what the first one left
                    found = wf.run_workflow(everywhere, inputs=given, engine=engine, cache=make(), keep=keep,
                                            limits={"parallel": parallel})
                    assert found.status == "success", (parallel, kind, keep, turn)
                    for node_id in expected.outputs:
                        one, other = expected.data(node_id), found.data(node_id)
                        if engine == "pandas":
                            pd.testing.assert_frame_equal(one, other)
                        else:
                            assert one.equals(other) and one.schema == other.schema
                    for node_id, node in expected.nodes.items():
                        assert (found.nodes[node_id].rows, found.nodes[node_id].columns) == (node.rows, node.columns)


@pytest.mark.slow
def test_a_table_read_by_several_at_once_is_read_well(tmp_path):
    """Labels and columns are looked up in tables pandas builds the first time: each branch has its own."""
    names = [f"column_{number}" for number in range(300)]
    table = pd.DataFrame({name: range(200) for name in names})
    branches = fan(4, lambda name: operation(name, "sort_rows", by=names[-3:]))
    for _ in range(40):
        result = wf.run_workflow(branches, inputs={"loans": table.copy()}, limits={"parallel": 4}, engine="pandas")
        assert result.status == "success"
        for number in range(4):
            assert list(result.data(f"out_n{number}")[names[-1]]) == list(range(200))
