"""What a run says of each node (approximate, progress, time) and which nodes a change makes old."""

import pytest

from databroom import workflow as wf
from tests.workflow.graphs import diamond, operation
from tests.workflow.graphs_own import pipeline, subpipeline
from tests.workflow.runs import chain, files, loans, totals


def approximate(workflow, inputs, sample_rows=2):
    result = wf.run_workflow(workflow, inputs=inputs, mode="preview", sample_rows=sample_rows)
    assert result.status == "success", [node.message for node in result.nodes.values()]
    return {name for name, node in result.nodes.items() if node.approximate}


def test_a_sample_is_approximate_from_the_first_node_that_looks_at_other_rows(tmp_path):
    # the clients are only two rows: all of them are read
    assert approximate(totals(), files(tmp_path)) == {"joined", "by_segment", "out_totals", "out_joined"}
    assert approximate(totals(), files(tmp_path), sample_rows=3) == set()  # every row was read
    full = wf.run_workflow(totals(), inputs=files(tmp_path))
    assert not any(node.approximate or node.sample for node in full.nodes.values())


@pytest.mark.parametrize("node, expected", [
    (operation("big", "filter_rows", where="balance > 0"), False),
    (operation("big", "sort_rows", by=["balance"]), True),
    (operation("big", "drop_duplicates"), True),
])
def test_an_operation_on_each_row_is_exact_on_a_sample(tmp_path, node, expected):
    assert ("big" in approximate(chain(node), loans(tmp_path))) is expected


def test_the_history_of_a_source_counts(tmp_path):
    path = loans(tmp_path)["loans"]
    local = {"loans": {"path": path, "steps": [{"function": "filter_rows", "kwargs": {"where": "balance > 0"}}]}}
    other = {"loans": {"path": path, "steps": [{"function": "drop_duplicates", "kwargs": {}}]}}
    skipped = {"loans": {"path": path, "steps": [{"function": "drop_duplicates", "kwargs": {}, "enabled": False}]}}
    assert approximate(chain(), local) == set() == approximate(chain(), skipped)
    assert approximate(chain(), other) == {"s", "out"}


def test_what_comes_from_the_cache_says_the_same(tmp_path):
    cache = wf.MemoryCache()
    first, second = (wf.run_workflow(chain(operation("one")), inputs=loans(tmp_path), mode="preview", sample_rows=2,
                                     cache=cache).nodes["one"] for _ in range(2))
    assert second.cached and (first.approximate, first.sample) == (second.approximate, second.sample) == (True, True)


def test_progress_follows_the_nodes(tmp_path):
    said = []
    broken = operation("two", "sort_rows", by=["gone"])
    result = wf.run_workflow(chain(operation("one"), broken), inputs=loans(tmp_path),
                             progress=lambda node, status: said.append((node, status)))
    assert said == [("s", "running"), ("s", "success"), ("one", "running"), ("one", "success"), ("two", "running"),
                    ("two", "failed"), ("out", "blocked")]
    assert result.seconds >= sum(node.seconds for node in result.nodes.values()) > 0
    assert result.to_dict()["seconds"] == result.seconds


def old_after(before, change):
    document = before.document
    change(document)
    now = wf.node_digests(wf.parse_workflow(document))
    was = wf.node_digests(before)
    return {node_id for node_id, value in now.items() if was.get(node_id) != value}


def set_config(node_id, **config):
    def change(document):
        next(node for node in document["definition"]["nodes"] if node["id"] == node_id)["config"].update(config)
    return change


def test_a_change_makes_old_its_node_and_what_depends_on_it():
    assert old_after(diamond(), set_config("C", kwargs={"keep": "last"})) == {"C", "J", "E", "F"}
    assert old_after(diamond(), set_config("sB", source="other")) == {"sB", "D", "J", "E", "F"}
    assert old_after(diamond(), set_config("E", engine="polars")) == {"E"}
    assert old_after(diamond(), lambda document: document["definition"]["edges"].pop(0)) == {"C", "J", "E", "F"}
    assert old_after(diamond(), lambda document: document.update(name="other", presentation={"positions": {}})) == set()
    everything = {node["id"] for node in diamond().nodes}
    assert old_after(diamond(), lambda document: document.update(execution={"engine": "polars"})) == everything


def test_a_new_node_is_the_only_new_one_and_the_order_of_the_file_does_not_count():
    assert old_after(diamond(), lambda document: document["definition"]["nodes"].append(operation("Z"))) == {"Z"}
    assert old_after(diamond(), lambda document: (document["definition"]["nodes"].reverse(),
                                                  document["definition"]["edges"].reverse())) == set()


def test_a_cycle_has_digests_too():
    document = diamond().document
    document["definition"]["edges"].append({"id": "back", "from": {"node": "E", "port": "result"},
                                            "to": {"node": "C", "port": "input"}})
    assert set(wf.node_digests(wf.parse_workflow(document))) == {node["id"] for node in diamond().nodes}


def test_the_steps_of_a_subpipeline_count(tmp_path):
    local, other = ("filter_rows", {"where": "balance > 0"}), ("drop_duplicates", {})
    assert "n_sub" not in approximate(chain(subpipeline("n_sub", pipeline(local))), loans(tmp_path))
    assert "n_sub" in approximate(chain(subpipeline("n_sub", pipeline(local, other))), loans(tmp_path))
