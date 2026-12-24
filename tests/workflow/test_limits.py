"""How much memory, disk and how many nodes at once a run may use, and where each result may be kept."""

import pytest

from databroom import workflow as wf
from tests.workflow.graphs import diamond, operation
from tests.workflow.runs import chain, loans


def with_execution(workflow, **execution):
    document = workflow.document
    document["execution"] = execution
    return wf.parse_workflow(document)


def with_cache(workflow, **policies):
    document = workflow.document
    for node in document["definition"]["nodes"]:
        if node["id"] in policies:
            node["cache"] = policies[node["id"]]
    return wf.parse_workflow(document)


def test_without_settings_two_nodes_run_at_once_and_the_cache_keeps_its_own_size():
    found = wf.resolve_limits(diamond())
    assert (found.memory_mb, found.disk_mb, found.parallel) == (None, None, 2) == (None, None, wf.DEFAULT_PARALLEL)


def test_the_closest_limit_wins_one_by_one():
    flow = with_execution(diamond(), limits={"memory_mb": 100, "parallel": 3})
    general = {"memory_mb": 512, "disk_mb": 2048, "parallel": 1}
    found = wf.resolve_limits(flow, default_limits=general)
    assert (found.memory_mb, found.disk_mb, found.parallel) == (100, 2048, 3)
    asked = wf.resolve_limits(flow, limits={"parallel": 4, "memory_mb": None}, default_limits=general)
    assert (asked.memory_mb, asked.disk_mb, asked.parallel) == (100, 2048, 4)


@pytest.mark.parametrize("limits", [
    {"memory_mb": -1}, {"memory_mb": "512"}, {"disk_mb": True}, {"parallel": 0}, {"parallel": 1.5}, {"parallel": 17},
    {"parallel": True}, {"disk_mb": float("inf")}, "all",
])
def test_a_wrong_limit_is_refused_wherever_it_comes_from(limits, tmp_path):
    with pytest.raises(wf.WorkflowError) as error:
        wf.run_workflow(chain(), inputs=loans(tmp_path), limits=limits)
    assert error.value.code == "invalid_request"
    if limits == {"disk_mb": float("inf")}:  # not JSON, so it cannot be in a file
        return
    with pytest.raises(wf.WorkflowError) as error:
        with_execution(diamond(), limits=limits)
    assert error.value.code == "invalid_format"


def test_a_limit_with_a_name_nobody_knows_is_kept_in_the_file_and_refused_in_a_run(tmp_path):
    flow = with_execution(diamond(), limits={"gpu": 1})
    assert flow.document["execution"]["limits"] == {"gpu": 1}
    with pytest.raises(wf.WorkflowError):
        wf.run_workflow(chain(), inputs=loans(tmp_path), limits={"gpu": 1})


def test_where_a_result_may_be_kept_is_said_by_the_node_and_then_by_the_workflow():
    flow = with_cache(with_execution(diamond(), cache_policy="memory"), C="disk", D="auto", J="off")
    found = wf.resolve_cache_policies(flow)
    assert {name: found[name] for name in ("sA", "C", "D", "J", "E")} == {
        "sA": "memory", "C": "disk", "D": "auto", "J": "off", "E": "memory"}
    assert set(wf.resolve_cache_policies(diamond()).values()) == {"auto"}


def test_a_wrong_policy_is_refused():
    with pytest.raises(wf.WorkflowError) as error:
        with_cache(diamond(), C="pickle")
    assert (error.value.code, error.value.node_id) == ("invalid_format", "C")
    with pytest.raises(wf.WorkflowError):
        with_execution(diamond(), cache_policy="pickle")


def test_none_of_it_changes_what_is_computed():
    flow = with_cache(with_execution(diamond(), cache_policy="off", limits={"parallel": 1}), C="disk")
    assert wf.semantic_digest(flow) == wf.semantic_digest(diamond())
    assert wf.node_digests(flow) == wf.node_digests(diamond())


@pytest.mark.parametrize("policies, expected", [
    (("disk", "disk"), "disk"), (("disk", None), "disk"), (("disk", "memory"), "memory"), (("memory", "off"), "off"),
    ((None, None), None), (("auto", None), None),
])
def test_a_subpipeline_takes_the_strictest_policy_of_its_nodes(policies, expected):
    flow = chain(operation("one"), operation("two"))
    flow = with_cache(flow, **{name: value for name, value in zip(("one", "two"), policies) if value})
    made, node_id = wf.collapse_to_subpipeline(flow, ["one", "two"])
    node = next(node for node in made.nodes if node["id"] == node_id)
    assert node.get("cache") == expected


def test_a_subpipeline_never_writes_what_one_of_its_nodes_keeps_off_the_disk():
    flow = with_cache(with_execution(chain(operation("one"), operation("two")), cache_policy="memory"), one="disk")
    made, node_id = wf.collapse_to_subpipeline(flow, ["one", "two"])
    assert wf.resolve_cache_policies(made)[node_id] == "memory"
