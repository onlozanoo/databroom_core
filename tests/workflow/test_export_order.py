"""The order in which a script writes the nodes: automatic, assisted or manual, never against what depends on what."""

import random

import pytest

from databroom import workflow as wf
from databroom.workflow.graph import planned
from tests.workflow.branching import branch, if_, select
from tests.workflow.graphs import diamond, edge, flow, operation, output, source


def order_of(workflow, **options):
    return list(wf.export_order(workflow, **options).nodes)


def with_preference(workflow, **preference):
    document = workflow.document
    document["export_preferences"] = preference
    return wf.parse_workflow(document)


def is_valid(workflow, order):
    wanted, pairs = planned(workflow)
    place = {node_id: number for number, node_id in enumerate(order)}
    return set(place) == wanted and len(place) == len(order) and all(
        place[one] < place[other] for one, other in pairs if one in wanted and other in wanted)


def branches():
    """Two branches with two nodes each, whose ids would alternate in alphabetical order."""
    return flow([source("s"), if_("d"), operation("a1"), operation("b1"), operation("a2"), operation("b2"),
                 select("z"), output("out")],
                [edge("s", "d"), branch("d", "true", "a1"), branch("d", "false", "b1"), edge("a1", "a2"),
                 edge("b1", "b2"), edge("a2", "z", "inputs", order=0), edge("b2", "z", "inputs", order=1),
                 edge("z", "out")])


# -- automatic ----------------------------------------------------------------------------------------------------

def test_the_automatic_order_is_the_same_however_the_file_is_written():
    workflow = diamond()
    first = wf.export_order(workflow)
    assert first.mode == "automatic" and is_valid(workflow, first.nodes) and not first.changed
    for seed in range(5):
        document = workflow.document
        random.Random(seed).shuffle(document["definition"]["nodes"])
        random.Random(seed).shuffle(document["definition"]["edges"])
        assert wf.export_order(wf.parse_workflow(document)).nodes == first.nodes


def test_what_uses_a_table_goes_after_it_and_not_after_the_others():
    order = order_of(diamond())
    assert order.index("C") == order.index("sA") + 1 or order.index("P") == order.index("sA") + 1
    assert order.index("D") == order.index("sB") + 1


def test_the_nodes_of_a_branch_go_together():
    assert order_of(branches()) == ["s", "d", "a1", "a2", "b1", "b2", "z", "out"]


def test_a_part_of_the_workflow_has_only_what_it_needs():
    assert order_of(diamond(), scope="until", targets=["D"]) == ["sB", "D"]
    assert set(order_of(diamond(), scope="until", targets=["J"])) == {"sA", "sB", "C", "D", "J"}


# -- assisted and manual --------------------------------------------------------------------------------------------

def test_the_assisted_order_says_only_which_goes_first():
    chosen = wf.with_export_order(diamond(), "assisted", ["sB", "P"])
    order = order_of(chosen)
    assert order == ["sB", "D", "sA", "P", "C", "J", "E", "F"] and is_valid(chosen, order)
    assert not wf.export_order(chosen).changed  # the others are not missing from it
    assert chosen.document["export_preferences"] == {"order_mode": "assisted", "preferred_order": ["sB", "P"]}


def test_where_there_was_a_choice_the_others_are_said():
    found = wf.export_order(wf.with_export_order(diamond(), "assisted", ["sB"]))
    assert found.choices["sB"] == ("sA",)
    assert "J" not in found.choices or "J" not in found.choices["J"]
    for node_id, others in found.choices.items():  # any of them could have been the next one
        place = found.nodes.index(node_id)
        assert all(found.nodes.index(other) > place for other in others)


def test_what_has_to_go_before_each_node_is_said():
    found = wf.export_order(diamond())
    assert {node_id: set(others) for node_id, others in found.needs.items()} == {
        "C": {"sA"}, "P": {"sA"}, "D": {"sB"}, "J": {"C", "D"}, "E": {"J"}, "F": {"J"}}
    assert found.to_dict()["needs"]["D"] == ["sB"]
    _, pairs = planned(branches())
    needs = wf.export_order(branches()).needs
    assert all(one in needs[other] for one, other in pairs)  # also the decisions
    part = wf.export_order(diamond(), scope="until", targets=["D"])
    assert part.needs == {"D": ("sB",)}


def test_the_manual_order_is_the_one_given():
    order = ["sB", "sA", "D", "C", "P", "J", "F", "E"]
    chosen = wf.with_export_order(diamond(), "manual", order)
    found = wf.export_order(chosen)
    assert (found.mode, list(found.nodes), found.changed) == ("manual", order, False)
    assert wf.semantic_digest(chosen) == wf.semantic_digest(diamond())  # it does the same


@pytest.mark.parametrize("mode,order,message", [
    ("random", [], "is one of automatic, assisted, manual"),
    ("automatic", ["sA"], "takes no list"),
    ("assisted", ["nope"], "no node 'nope'"),
    ("assisted", ["sA", "sA"], "twice"),
    ("manual", ["sA", "sB"], "needs every node"),
    ("manual", ["C", "sA", "sB", "D", "J", "E", "F", "P"], "'C' cannot go before 'sA'"),
])
def test_an_order_that_cannot_be_is_refused(mode, order, message):
    with pytest.raises(wf.WorkflowError, match=message) as caught:
        wf.with_export_order(diamond(), mode, order)
    assert caught.value.code == "invalid_order"


# -- when the graph changes -------------------------------------------------------------------------------------------

def test_a_preference_is_put_right_when_the_graph_changes():
    order = ["sB", "sA", "D", "C", "P", "J", "F", "E"]
    document = wf.with_export_order(diamond(), "manual", order).document
    definition = document["definition"]
    definition["nodes"] = [node for node in definition["nodes"] if node["id"] != "P"] + [operation("N")]
    definition["edges"] = [item for item in definition["edges"] if item["to"]["node"] != "P"]
    definition["edges"].append(edge("C", "N"))
    changed = wf.parse_workflow(document)
    found = wf.export_order(changed)
    assert found.changed and (found.added, found.removed, found.moved) == (("N",), ("P",), ())
    assert list(found.nodes) == ["sB", "sA", "D", "C", "N", "J", "F", "E"]  # after what it needs
    assert found.to_dict()["added"] == ["N"]


def test_a_node_that_now_depends_on_a_later_one_waits_for_it():
    document = wf.with_export_order(diamond(), "manual", ["sB", "D", "sA", "C", "P", "J", "F", "E"]).document
    for item in document["definition"]["edges"]:
        if item["to"]["node"] == "D":
            item["from"] = {"node": "C", "port": "result"}
    changed = wf.parse_workflow(document)
    found = wf.export_order(changed)
    assert found.moved == ("D",) and found.changed and is_valid(changed, found.nodes)
    assert list(found.nodes).index("D") == list(found.nodes).index("C") + 1


def test_any_preference_gives_a_valid_order():
    workflow, chance = branches(), random.Random(3)
    ids = [node["id"] for node in workflow.nodes]
    for _ in range(60):
        some = chance.sample(ids, chance.randint(0, len(ids)))
        for mode in ("assisted", "manual"):
            order = order_of(with_preference(workflow, order_mode=mode, preferred_order=[*some, "gone"]))
            assert is_valid(workflow, order), some


@pytest.mark.parametrize("preference", [
    {"order_mode": "random"}, {"order_mode": "manual", "preferred_order": "sA"},
    {"order_mode": "manual", "preferred_order": [1]},
])
def test_a_preference_that_cannot_be_read_is_said(preference):
    workflow = diamond()
    try:
        workflow = with_preference(workflow, **preference)
    except wf.WorkflowError:
        return  # the file is not even read
    with pytest.raises(wf.WorkflowError) as caught:
        wf.export_order(workflow)
    assert caught.value.code == "invalid_order"


def test_the_preference_is_kept_in_the_file(tmp_path):
    chosen = wf.with_export_order(diamond(), "assisted", ["sB"])
    wf.save_workflow(chosen, tmp_path / "flow.json")
    assert wf.export_order(wf.load_workflow(tmp_path / "flow.json")) == wf.export_order(chosen)
    back = wf.with_export_order(chosen, "automatic")
    assert wf.export_order(back).nodes == wf.export_order(diamond()).nodes


def test_the_schema_has_the_preference():
    text = str(wf.workflow_schema())
    assert "order_mode" in text and all(mode in text for mode in wf.ORDER_MODES)
