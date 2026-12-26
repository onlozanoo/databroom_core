"""Write tests/fixtures/workflows/<version>/: workflows and a bundle saved by an earlier version of Databroom, and what
that version gave with pandas and with polars. tests/workflow/test_old_workflows.py runs them with this version.

It works as tools/pipeline_fixtures.py, with the same options and the same care: use a throwaway environment.

    python tools/workflow_fixtures.py --python <env>/python [--tags databroom-v1.0.2] [--rev HEAD]

Between them, the workflows have every kind of node that the version has. A later version that adds one adds it here, in
a workflow of its own that only the versions that know it write.
"""

from pipeline_fixtures import ROOT, write

FIXTURES = ROOT / "tests" / "fixtures" / "workflows"
TAGS = ["databroom-v1.0.2"]

# Runs inside the environment with the old version installed, in the folder of the version.
WRITER = r'''
import json, os, sys
from importlib.metadata import version

import pandas as pd

out_dir = os.path.abspath(sys.argv[1])
os.makedirs(os.path.join(out_dir, "expected"), exist_ok=True)
os.chdir(out_dir)

from databroom import workflow as wf
from databroom.core import custom
from databroom.core.snapshots import write_snapshot

ROWS = {"measure": "size", "type": "integer"}


def total(measure="sum"):
    return {"measure": measure, "column": "balance", "type": "float"}


def node(node_id, kind, config, **more):
    return {"id": node_id, "kind": kind, "config": config, **more}


def runs(node_id, operation, kind="operation", bindings=None, on_error=None, **kwargs):
    more = {name: value for name, value in (("bindings", bindings), ("on_error", on_error)) if value}
    return node(node_id, kind, {"operation": operation, "kwargs": kwargs}, **more)


def loans(node_id="loans", *steps, **datasets):
    """The loans as they are used: with their types and without the row that is there twice."""
    steps = [{"id": "types", "function": "cast_types", "kwargs": {"types": {"opened": "datetime"}}},
             {"id": "unique", "function": "drop_duplicates", "kwargs": {}}, *steps]
    return node(node_id, "source", {"source": "loans", "definition": {
        "path": "../data/loans.csv", "read_options": {"sep": ";"}, "steps": steps, "datasets": datasets}})


def table(name):
    return node(name, "source", {"source": name, "definition": {"path": f"../data/{name}.csv", "steps": []}})


def output(node_id, name=None, **config):
    return node(node_id, "output", {"name": name or node_id, **config})


GIVES = {"source": "dataset", "loop_input": "dataset", "value": "value", "assert": "data"}


def edges(nodes, *pairs):
    """From ("a", "b") or ("a.port", "b.port"): the connections, with the usual port when it is not said. The ones that
    go to the same "inputs" are in the order they are written."""
    kinds, found, places = {item["id"]: item["kind"] for item in nodes}, [], {}
    for one, other in pairs:
        (source, _, gives), (target, _, takes) = one.partition("."), other.partition(".")
        item = {"id": f"e{len(found) + 1}",
                "from": {"node": source, "port": gives or GIVES.get(kinds[source], "result")},
                "to": {"node": target, "port": takes or "input"}}
        if item["to"]["port"] == "inputs":
            item["order"] = places[target] = places.get(target, -1) + 1
        found.append(item)
    return found


def workflow(name, nodes, connections, parameters=(), **more):
    return wf.parse_workflow({"format": "databroom-workflow", "version": 1, "id": f"wf_{name}", "name": f"The {name}",
                              "definition": {"parameters": list(parameters), "nodes": nodes, "edges": connections},
                              "metadata": {"description": "Préstamos del mes"}, "of_someone_else": {"kept": True},
                              **more})


def monthly():
    """Two files, each cleaned on its own, joined, with values that come from parameters and from another node."""
    nodes = [
        loans(), table("clients"),
        runs("large", "filter_rows", where="balance > low", bindings={"low": {"parameter": "min_balance"}}),
        runs("joined", "join", "combine", on=["client_id"], how="left"),
        node("top", "value", {"measure": "max", "column": "balance", "type": "float"}),
        runs("part", "derive", expressions={"part": "balance / top", "interest": "round(balance * rate, 2)",
                                            "month": "format_date(opened, '%Y-%m')"},
             bindings={"top": {"node": "top", "port": "value"}, "rate": {"expression": "yearly / 12"}}),
        runs("checked", "validate", "validation", mode="flag", checks=[
            {"type": "not_null", "column": "city"}, {"type": "range", "column": "balance", "max": 1000}]),
        runs("by_month", "aggregate", group_by=["month"], sort_by=["month"],
             aggs=[{"column": "balance", "func": "sum", "alias": "total"}, {"func": "size", "alias": "loans"}]),
        output("detail", "Detail"), output("totals", "Totals"),
    ]
    flow = workflow("monthly", nodes, edges(
        nodes, ("loans", "large"), ("large", "joined.left"), ("clients", "joined.right"), ("joined", "top"),
        ("joined", "part"), ("part", "checked"), ("checked", "detail"), ("part", "by_month"), ("by_month", "totals")),
        parameters=[{"id": "min_balance", "type": "float", "default": 100, "min": 0, "description": "Smaller, out"},
                    {"id": "yearly", "type": "float", "default": 0.18, "locked": True}],
        execution={"mode": "hybrid", "error_policy": "fail_branch", "engine": "inherit", "cache_policy": "auto",
                   "limits": {"memory_mb": 256, "parallel": 2}},
        presentation={"positions": {item["id"]: {"x": 0, "y": 160 * at} for at, item in enumerate(nodes)},
                      "groups": [{"id": "g1", "label": "Load", "color": "blue", "nodes": ["loans", "clients"]}],
                      "annotations": [{"id": "a1", "type": "markdown", "text": "**May**"},
                                      {"id": "a2", "type": "comment", "node": "large", "text": "Asked by *risk*"}],
                      "viewport": {"x": 0, "y": 0, "zoom": 1}})
    return wf.with_export_order(flow, "assisted", ["clients"])


def decisions():
    """Branches that are chosen, brought together and checked."""
    nodes = [
        loans(),
        node("enough", "if", {"condition": "n_rows > 2 and total > low"},
             bindings={"n_rows": ROWS, "total": total(), "low": {"value": 10.5}}),
        node("which", "switch", {"mode": "value", "cases": [
            {"id": "c1", "label": "Companies", "values": ["Pymes", "Corporate"]}, {"id": "c2", "values": ["Retail"]}]},
             bindings={"value": {"parameter": "segment"}}),
        runs("companies", "filter_rows", where="segment == 'Pymes'"),
        runs("people", "derive", expressions={"fee": "1.5"}), runs("others", "drop_duplicates"),
        node("either", "select", {"optional": False, "expected_columns": [{"name": "loan_id", "type": "integer"},
                                                                          {"name": "fee", "type": "float"}]}),
        node("size", "switch", {"mode": "conditions", "cases": [
            {"id": "big", "condition": "n_rows > 1000"}, {"id": "some", "condition": "n_rows > 1"},
            {"id": "one", "condition": "n_rows > 0"}]}, bindings={"n_rows": ROWS}),
        runs("first", "filter_rows", where="loan_id == 1"), runs("tagged", "derive", expressions={"some": "True"}),
        runs("again", "concat", "combine", align="union"),
        node("ready", "assert", {"checks": [
            {"type": "table", "name": "It has rows", "expr": "n_rows > 0", "severity": "critical"},
            {"type": "unique", "columns": ["loan_id"]},
            {"type": "not_null", "column": "balance", "limits": {"warning": 50, "critical": 90}}]},
             bindings={"n_rows": ROWS}),
        output("chosen", "Chosen"), output("rules", "Rules"), output("few", "Few"), output("side", "Side"),
    ]
    nodes[10]["config"]["allow_skipped"] = True
    return workflow("decisions", nodes, edges(
        nodes, ("loans", "enough"), ("enough.true", "which"), ("enough.false", "few"), ("which.case:c1", "companies"),
        ("which.case:c2", "people"), ("which.other", "others"), ("companies", "either.inputs"),
        ("people", "either.inputs"), ("others", "either.inputs"), ("either", "ready"), ("ready", "chosen"),
        ("ready.report", "rules"), ("loans", "size"), ("size.case:big", "first"), ("size.case:some", "tagged"),
        ("first", "again.inputs"), ("tagged", "again.inputs"), ("again", "side")),
        parameters=[{"id": "segment", "type": "string", "default": "Pymes", "choices": ["Pymes", "Retail", "Other"]}])


def loops():
    """Parts that are repeated for each group, value and table, and the ways to put together what they give."""
    one = {"nodes": [
        node("rows", "loop_input", {}), node("own_rate", "loop_input", {"input": "table:rates"}),
        runs("due", "join", "combine", on=["segment"], how="left"),
        runs("sums", "aggregate", aggs=[{"column": "balance", "func": "sum", "alias": "total"}]),
        node("largest", "value", {"measure": "max", "column": "balance", "type": "float"}),
        output("all", "Due", round_column="group"), output("wide", "Wide", shape="columns", value="total"),
        node("tops", "collection", {"name": "Tops", "as": "dict", "type": "float"},
             bindings={"value": {"node": "largest", "port": "value"}}),
        node("said", "show", {"text": "{who}: {n:,} loans, {total:,.2f}", "rows": 1},
             bindings={"who": {"parameter": "segment"}, "n": ROWS, "total": total()})]}
    one["edges"] = edges(one["nodes"], ("rows", "due.left"), ("own_rate", "due.right"), ("due", "sums"), ("due", "all"),
                         ("sums", "wide"), ("due", "largest"), ("due", "said"))
    two = {"nodes": [node("data", "loop_input", {}),
                     runs("over", "filter_rows", where="balance > least", bindings={"least": {"parameter": "least"}}),
                     node("how_many", "value", {"measure": "size", "type": "integer"}),
                     output("kept", "Kept", round_column="least"),
                     node("counts", "collection", {"name": "Counts", "as": "list", "type": "integer"},
                          bindings={"value": {"node": "how_many", "port": "value"}})]}
    two["edges"] = edges(two["nodes"], ("data", "over"), ("over", "how_many"), ("over", "kept"))
    three = {"nodes": [node("each", "loop_input", {}), runs("head", "remove_n_rows", n=1),
                       output("heads", "Heads", align="union", round_column="file")]}
    three["edges"] = edges(three["nodes"], ("each", "head"), ("head", "heads"))
    nodes = [
        loans(), table("rates"), table("clients"), runs("known", "filter_rows", where="segment is not None"),
        node("by_segment", "for_each", {
            "over": {"kind": "groups", "column": "segment", "type": "string"}, "variable": "segment",
            "tables": ["rates"], "max_rounds": 10, "on_round_error": "stop", "body": one}),
        node("by_amount", "for_each", {"over": {"kind": "values", "type": "float", "values": [0, 500.5, 9999]},
                                       "variable": "least", "body": two}),
        node("by_file", "for_each", {"over": {"kind": "tables"}, "variable": "file", "body": three}),
        runs("codes", "replace_values", columns=["segment"], unmapped="null",
             bindings={"mapping": {"node": "by_segment", "port": "out:tops"}}),
        output("out_due", "Due"), output("out_wide", "Wide"), output("out_rounds", "Rounds"),
        output("out_kept", "Kept"), output("out_heads", "Heads"), output("out_codes", "Codes"),
    ]
    return workflow("loops", nodes, edges(
        nodes, ("loans", "known"), ("known", "by_segment"), ("rates", "by_segment.table:rates"), ("known", "by_amount"),
        ("rates", "by_file.inputs"), ("clients", "by_file.inputs"), ("rates", "codes"),
        ("by_segment.out:all", "out_due"), ("by_segment.out:wide", "out_wide"), ("by_segment.summary", "out_rounds"),
        ("by_amount.out:kept", "out_kept"), ("by_file.out:heads", "out_heads"), ("codes", "out_codes")))


DOUBLE = """import pandas as pd


def times(df: pd.DataFrame, factor: int = 2) -> pd.DataFrame:
    df["balance"] = df["balance"] * factor
    return df
"""
TIDY = {"format": "databroom-macro", "version": 1, "name": "tidy", "title": "Tidy",
        "steps": [{"function": "filter_rows", "kwargs": {"where": "balance > 0"}}],
        "fields": [{"name": "condition", "default": "balance > 0", "targets": [{"step": 0, "param": "where"}]}]}


def carried(name, frame):
    info = write_snapshot(frame, f"snapshots/{name}.parquet")
    return {"path": f"snapshots/{name}.parquet", "file_type": "parquet", "read_options": {}, "sha256": info.sha256}


def reuse():
    """What is used again or kept: pipelines, a macro and a function, in their three ways, and snapshots."""
    os.makedirs("snapshots", exist_ok=True)
    cities = carried("cities", pd.DataFrame({"client_id": [10, 20, 30], "city": ["Bogotá", "Medellín", "Cali"]}))
    regions = carried("regions", pd.DataFrame({"city": ["Bogotá", "Cali"], "region": ["N", "S"]}))
    pipeline = {"format": "databroom-pipeline", "version": 2, "datasets": {"regions": regions}, "steps": [
        {"function": "join", "kwargs": {"other": "regions", "on": ["city"], "how": "left"}, "comment": "By **city**"},
        {"function": "sort_rows", "kwargs": {"by": ["loan_id"]}, "enabled": False}]}
    with open("tidy.json", "w", encoding="utf-8") as file:
        json.dump(TIDY, file, indent=1)
    nodes = [
        loans("loans", {"id": "city", "function": "join", "kwargs": {"other": "cities", "on": ["client_id"]}},
              {"id": "late", "function": "filter_rows", "kwargs": {"where": "status == 'late'"}}, cities=cities),
        node("regions", "subpipeline", {"pipeline": {**pipeline, "datasets": {}, "steps": []}},
             label="With its region"),
        node("tidy", "custom", {"operation": "macro", "kwargs": {"params": {}}},
             component={"id": "mc_tidy", "mode": "live", "name": "Tidy"}),
        node("twice", "custom", {"operation": "custom_function", "kwargs": {
            "name": "times", "source": DOUBLE, "params": {"factor": 3}}}),
        runs("may_fail", "drop_columns", columns=["not_there"], on_error={"retries": 1, "wait_seconds": 0,
                                                                          "fallback": "input"}),
        runs("kept", "aggregate", group_by=["status"], aggs=[{"column": "balance", "func": "sum", "alias": "total"}]),
        output("result", "Result"), output("frozen", "Frozen"),
    ]
    nodes[0]["config"]["state"] = {"step": "city"}
    flow = workflow("reuse", nodes, edges(
        nodes, ("loans", "regions"), ("regions", "tidy"), ("tidy", "twice"), ("twice", "may_fail"),
        ("may_fail", "result"), ("loans", "kept"), ("kept", "frozen")), execution={"error_policy": "fail_branch"})
    with open("regions.json", "w", encoding="utf-8") as file:
        json.dump(pipeline, file, indent=1)
    flow = wf.use_component(flow, "regions", wf.read_component("regions.json"), component_id="pl_regions",
                            name="Regions")
    document = flow.document
    for place in wf.named_files(document):  # a component says where its files are from the root of the disk
        place.entry["path"] = os.path.relpath(place.entry["path"]).replace(os.sep, "/")
    flow = wf.parse_workflow(document)
    components = {"mc_tidy": wf.read_component("tidy.json")}
    with custom.trusted():
        result = wf.run_workflow(flow, base_dir=".", components=components)
    return wf.set_snapshot(flow, "kept", wf.take_snapshot(result, "kept", "snapshots", base_dir="."))


# name -> (the workflow, its live components, the parameters of another run)
WORKFLOWS = {"monthly": (monthly, {}, {"min_balance": 500}), "decisions": (decisions, {}, {"segment": "Retail"}),
             "loops": (loops, {}, None), "reuse": (reuse, {"mc_tidy": "tidy.json"}, None)}


def said(result):
    """What a run says besides its tables."""
    nodes = result.nodes.values()
    collections = {}
    for item in nodes:
        for port, given in (item.outputs or {}).items():
            if given["type"] != "dataset":
                found = result.collection(item.node_id, port)
                collections[f"{item.node_id}.{port}"] = {"as": type(found).__name__, "items": [
                    list(pair) for pair in found.items()] if isinstance(found, dict) else list(found)}
    return {"status": result.status, "nodes": {item.node_id: item.status for item in nodes},
            "decisions": {item.node_id: item.decision for item in nodes if item.decision},
            "values": {item.node_id: item.value for item in nodes if item.value is not None},
            "shown": {item.node_id: [turn["shown"][0]["text"] for turn in item.rounds["ran"] if turn.get("shown")]
                      for item in nodes if item.rounds},
            "collections": collections}


report = {"databroom": version("databroom"), "python": sys.version.split()[0], "pandas": pd.__version__,
          "workflows": {}, "bundles": {"reuse.broomflow": "reuse"}}
import polars
report["polars"] = polars.__version__
for name, (made, components, others) in WORKFLOWS.items():
    wf.save_workflow(made(), f"{name}.json")
    runs_of = {name: {}, **({f"{name}_other": others} if others else {})}
    report["workflows"][name] = {"components": components, "runs": runs_of}
    flow = wf.load_workflow(f"{name}.json")
    versions = {key: wf.read_component(path) for key, path in components.items()}
    for run, parameters in runs_of.items():
        for engine in ("pandas", "polars"):
            with custom.trusted():
                result = wf.run_workflow(flow, base_dir=".", engine=engine, components=versions,
                                         parameters=parameters)
            if result.status != "success":
                sys.exit(f"{run} with {engine}: {[(item.node_id, item.message) for item in result.nodes.values()]}")
            for node_id in result.outputs:
                found = result.data(node_id)
                frame = found if isinstance(found, pd.DataFrame) else found.to_pandas()
                frame.reset_index(drop=True).to_parquet(f"expected/{run}.{engine}.{node_id}.parquet", index=False)
            with open(f"expected/{run}.{engine}.json", "w", encoding="utf-8") as file:
                json.dump(said(result), file, indent=1, ensure_ascii=False)
                file.write("\n")
    if components:
        wf.bundle_workflow(flow, f"{name}.broomflow", base_dir=".", components=versions, data=True, snapshots=True)
with open("info.json", "w", encoding="utf-8") as file:
    json.dump(report, file, indent=1, ensure_ascii=False)
    file.write("\n")
print(json.dumps(report))
'''

if __name__ == "__main__":
    write(FIXTURES, TAGS, {"writer.py": WRITER}, __doc__)
