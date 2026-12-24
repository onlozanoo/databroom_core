"""Benchmarks of workflows (docs/benchmarks.md): a chain and a graph with two branches, in full and as a preview, and
what a second run takes from the cache; then, with the largest size, branches at the same time, a cache without room
for everything, results read from the disk and the memory a run takes.

    python benchmarks/workflows.py                       # 100,000 and 1,000,000 loans, some minutes
    python benchmarks/workflows.py --rows 10000 --repeat 1
    python benchmarks/workflows.py --only limits         # or "cases": one of the two parts
    python benchmarks/workflows.py --json results.json   # the figures too, besides the table

The data is made up and the same every time: loans (one in twenty repeated) and their clients, in Parquet, in a
temporary folder. Each time is the best of ``--repeat`` (the median, for a cache without room), each with a cache of its
own. ``computed`` counts the nodes
that were not taken from the cache.
"""

import argparse
import json
import platform
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from statistics import median
from typing import Any, Dict, List

import polars as pl

from databroom import workflow as wf

SIZES = [100_000, 1_000_000]
SEGMENTS = ["Retail", "Commercial", "Corporate", "Public"]


def data_files(rows: int, folder: Path) -> Dict[str, str]:
    """``rows`` loans, one in twenty the same as the one before, of a client for every ten."""
    index = pl.DataFrame({"i": pl.arange(0, rows, eager=True)}).with_columns(
        n=pl.when(pl.col("i") % 20 == 19).then(pl.col("i") - 1).otherwise(pl.col("i")))
    clients = max(rows // 10, 1)
    balance = (pl.col("n") * 7919 % 100_000) / 100
    loans = index.select(loan_id="n", client_id=pl.col("n") % clients, balance=balance)
    people = pl.DataFrame({"client_id": pl.arange(0, clients, eager=True)}).with_columns(
        segment=pl.col("client_id").map_elements(lambda n: SEGMENTS[n % 4], return_dtype=pl.String))
    paths = {name: str(folder / f"{name}-{rows}.parquet") for name in ("loans", "clients")}
    loans.write_parquet(paths["loans"])
    people.write_parquet(paths["clients"])
    return paths


def graph(nodes: List[Dict[str, Any]], *edges: str) -> wf.WorkflowDefinition:
    """``edges``: "from > to" or "from > to.port"."""
    document = wf.new_workflow("Benchmark").document
    document["definition"]["nodes"] = nodes
    for number, edge in enumerate(edges):
        origin, target = edge.split(" > ")
        node, _, port = target.partition(".")
        out = "dataset" if origin in ("loans", "clients") or origin.startswith("file") else "result"
        document["definition"]["edges"].append({
            "id": f"e{number}", "from": {"node": origin, "port": out},
            "to": {"node": node, "port": port or "input"}})
    return wf.parse_workflow(document)


def source(name: str) -> Dict[str, Any]:
    return {"id": name, "kind": "source", "config": {"source": name}}


def step(node_id: str, operation: str, kind: str = "operation", **kwargs: Any) -> Dict[str, Any]:
    return {"id": node_id, "kind": kind, "config": {"operation": operation, "kwargs": kwargs}}


def output(name: str) -> Dict[str, Any]:
    return {"id": f"out_{name}", "kind": "output", "config": {"name": name}}


def linear() -> wf.WorkflowDefinition:
    return graph([source("loans"), step("unique", "drop_duplicates"),
                  step("large", "filter_rows", where="balance > 100"),
                  step("by_client", "aggregate", group_by=["client_id"],
                       aggs=[{"column": "balance", "func": "sum", "alias": "total"}]), output("clients")],
                 "loans > unique", "unique > large", "large > by_client", "by_client > out_clients")


def branched(minimum: int = 0, func: str = "sum") -> wf.WorkflowDefinition:
    """The loans and the clients cleaned apart, joined, and then two results."""
    return graph([source("loans"), source("clients"), step("unique", "drop_duplicates"),
                  step("known", "filter_rows", where="segment != 'Public'"),
                  step("large", "filter_rows", where=f"balance > {minimum}"),
                  step("joined", "join", "combine", on=["client_id"], how="left"),
                  step("by_segment", "aggregate", group_by=["segment"],
                       aggs=[{"column": "balance", "func": func, "alias": "total"}]),
                  step("checked", "validate", "validation", checks=[{"type": "not_null", "column": "segment"}]),
                  output("totals"), output("checked")],
                 "loans > unique", "unique > large", "clients > known", "large > joined.left", "known > joined.right",
                 "joined > by_segment", "joined > checked", "by_segment > out_totals", "checked > out_checked")


def wide(branches: int = 4) -> wf.WorkflowDefinition:
    """As many results of the loans that do not depend on each other: repeated rows out, sorted and added up."""
    nodes, edges = [source("loans")], []
    for number in range(branches):
        names = [f"unique{number}", f"sorted{number}", f"total{number}"]
        nodes += [step(names[0], "drop_duplicates"),
                  step(names[1], "sort_rows", by=["balance", "loan_id"], descending=number % 2 == 1),
                  step(names[2], "aggregate", group_by=["client_id"],
                       aggs=[{"column": "balance", "func": "sum", "alias": f"total{number}"}]), output(f"r{number}")]
        edges += [f"loans > {names[0]}", f"{names[0]} > {names[1]}", f"{names[1]} > {names[2]}",
                  f"{names[2]} > out_r{number}"]
    return graph(nodes, *edges)


def separate(files: int = 4) -> wf.WorkflowDefinition:
    """As many files, each with its own steps: where several nodes at once help the most."""
    nodes, edges = [], []
    for number in range(files):
        name = f"file{number}"
        nodes += [source(name), step(f"unique{number}", "drop_duplicates"),
                  step(f"total{number}", "aggregate", group_by=["client_id"],
                       aggs=[{"column": "balance", "func": "sum", "alias": "total"}]), output(f"r{number}")]
        edges += [f"{name} > unique{number}", f"unique{number} > total{number}", f"total{number} > out_r{number}"]
    return graph(nodes, *edges)


def csv_files(rows: int, folder: Path, files: int = 4) -> Dict[str, str]:
    """The loans as CSV files, each with other balances."""
    loans = pl.read_parquet(folder / f"loans-{rows}.parquet")
    paths = {f"file{number}": str(folder / f"file{number}-{rows}.csv") for number in range(files)}
    for number, path in enumerate(paths.values()):
        loans.with_columns(pl.col("balance") + number).write_csv(path)
    return paths


def run(flow: wf.WorkflowDefinition, inputs: Dict[str, str], engine: str, cache: wf.MemoryCache,
        **options: Any) -> Dict[str, Any]:
    used = {node["id"]: inputs[node["id"]] for node in flow.nodes if node["kind"] == "source"}
    start = time.perf_counter()
    result = wf.run_workflow(flow, inputs=used, engine=engine, cache=cache, **options)
    seconds = time.perf_counter() - start
    if result.status != "success":
        raise RuntimeError([node.message for node in result.nodes.values() if node.message])
    computed = [node_id for node_id, node in result.nodes.items() if not node.cached]
    return {"seconds": seconds, "computed": computed, "nodes": len(result.nodes), "cache_mb": cache.size_bytes / 2**20}


def measure(inputs: Dict[str, str], engine: str) -> Dict[str, Dict[str, Any]]:
    """Every case once, in the order an editing session would have them."""
    found, cache = {}, wf.MemoryCache()
    found["linear, preview"] = run(linear(), inputs, engine, cache, mode="preview")
    found["linear, full"] = run(linear(), inputs, engine, cache)
    cache = wf.MemoryCache()
    found["branches, preview"] = run(branched(), inputs, engine, cache, mode="preview")
    found["branches, full"] = run(branched(), inputs, engine, cache)
    found["branches, nothing changed"] = run(branched(), inputs, engine, cache)
    found["branches, the last step changed"] = run(branched(func="mean"), inputs, engine, cache)
    found["branches, a step of the loans changed"] = run(branched(minimum=10), inputs, engine, cache)
    return found


class LeastRecentlyUsed(wf.MemoryCache):
    """The usual rule, to compare with the one of :class:`MemoryCache`: the result used longest ago goes first."""

    def _value(self, key, entry):
        entry.priority = 0.0


def session(inputs: Dict[str, str], engine: str, cache: wf.MemoryCache) -> Dict[str, Any]:
    """Seconds, and nodes computed, of a series of edits: the last step and a step of the loans change by turns."""
    edits = [dict(minimum=minimum, func=func) for minimum in (0, 10, 0, 20, 10) for func in ("sum", "mean", "sum")]
    runs = [run(branched(**edit), inputs, engine, cache, keep="results") for edit in edits]
    return {"seconds": sum(item["seconds"] for item in runs),
            "computed": sum(len(item["computed"]) - 2 for item in runs)}  # the outputs always count


def on_disk(flow: wf.WorkflowDefinition) -> wf.WorkflowDefinition:
    document = flow.document
    document["execution"] = {"cache_policy": "disk"}
    return wf.parse_workflow(document)


def reopened(inputs: Dict[str, str], engine: str, folder: Path) -> Dict[str, float]:
    """A run without anything, the same writing its results and, as in another session, taking them from the disk
    after the last step changed."""
    folder = folder / f"kept-{engine}"
    nothing = run(branched(), inputs, engine, wf.MemoryCache(), keep="results")
    writing = run(on_disk(branched()), inputs, engine, wf.MemoryCache(disk=wf.DiskCache(folder)), keep="results")
    size = wf.DiskCache(folder).usage()["bytes"] / 2**20
    again = run(on_disk(branched(func="mean")), inputs, engine, wf.MemoryCache(disk=wf.DiskCache(folder)),
                keep="results")
    wf.DiskCache(folder).clear()
    return {"nothing": nothing["seconds"], "writing": writing["seconds"], "again": again["seconds"], "mb": size}


def peak_mb(inputs: Dict[str, str], engine: str, keep: str) -> float:
    """The memory a new process takes at most to run the branches, over what it had before."""
    done = subprocess.run([sys.executable, __file__, "--peak", keep, engine, inputs["loans"], inputs["clients"]],
                          check=True, capture_output=True, text=True)
    return float(done.stdout)


def _peak(keep: str, engine: str, loans: str, clients: str) -> float:
    sys.path.insert(0, str(Path(__file__).parent))
    from run import memory_mb

    wf.run_workflow(linear(), inputs={"loans": pl.read_parquet(loans).head(10)}, engine=engine)  # what is loaded once
    before = memory_mb()[0]
    wf.run_workflow(wide(), inputs={"loans": loans}, engine=engine, keep=keep, limits={"parallel": 1})
    return memory_mb()[1] - before


def limits(rows: int, repeat: int, folder: Path) -> str:
    """The second part: what the limits and what is behind them give, as text."""
    inputs, lines = data_files(rows, folder), []
    inputs.update(csv_files(rows, folder))
    flows = {"joined branches": branched(), "four branches of a table": wide(), "four CSV files": separate()}
    lines += [f"{rows:,} loans\n", "| At once | " + " | ".join(f"{name}, {engine}" for name in flows
                                                                for engine in ("pandas", "polars")) + " |",
              "|---:|" + "---:|" * 2 * len(flows)]
    cases = [(flow, engine) for flow in flows.values() for engine in ("pandas", "polars")]
    times: Dict[Any, float] = {}
    for _ in range(repeat + 1):  # by turns, so that what else the computer does is shared among them
        for number, (flow, engine) in enumerate(cases):
            for parallel in (1, 2, 4):
                seconds = run(flow, inputs, engine, wf.MemoryCache(), limits={"parallel": parallel})["seconds"]
                times[parallel, number] = min(seconds, times.get((parallel, number), seconds))
    lines += [f"| {parallel} | " + " | ".join(f"{times[parallel, number] * 1000:,.0f} ms"
                                              for number in range(len(cases))) + " |" for parallel in (1, 2, 4)]
    lines += ["", "| Room for | Engine | Least recently used | By what it saves |", "|---:|---|---:|---:|"]
    for engine in ("pandas", "polars"):
        whole = wf.MemoryCache(max_bytes=2**40)
        session(inputs, engine, whole)
        for part in (0.5, 0.25):
            room = int(whole.size_bytes * part)
            kinds = (LeastRecentlyUsed, wf.MemoryCache)
            # what goes depends on what each step took, so one session says little
            found = [[session(inputs, engine, kind(max_bytes=room)) for kind in kinds] for _ in range(repeat)]
            lines.append(f"| {part:.0%} ({room / 2**20:,.0f} MB) | {engine} | " + " | ".join(
                f"{median(item['seconds'] for item in runs):.2f} s, {median(item['computed'] for item in runs):.0f} "
                "computed" for runs in zip(*found)) + " |")
    lines += ["", "| Engine | Computed | Computed and written | After closing, from the disk | On disk |",
              "|---|---:|---:|---:|---:|"]
    for engine in ("pandas", "polars"):
        runs = [reopened(inputs, engine, folder) for _ in range(repeat)]
        best = {name: min(item[name] for item in runs) for name in runs[0]}
        lines.append(f"| {engine} | {best['nothing'] * 1000:,.0f} ms | {best['writing'] * 1000:,.0f} ms | "
                     f"{best['again'] * 1000:,.0f} ms | {best['mb']:,.0f} MB |")
    lines += ["", "| Engine | Peak keeping every table | Peak keeping the results |", "|---|---:|---:|"]
    for engine in ("pandas", "polars"):
        peaks = [min(peak_mb(inputs, engine, keep) for _ in range(repeat)) for keep in ("all", "results")]
        lines.append(f"| {engine} | {peaks[0]:,.0f} MB | {peaks[1]:,.0f} MB |")
    return "\n".join(lines)


def benchmark(rows: int, engine: str, repeat: int, folder: Path) -> List[Dict[str, Any]]:
    inputs = data_files(rows, folder)
    runs = [measure(inputs, engine) for _ in range(repeat)]
    best = {case: min((once[case] for once in runs), key=lambda item: item["seconds"]) for case in runs[0]}
    return [dict(item, case=case, rows=rows, engine=engine) for case, item in best.items()]


def table(results: List[Dict[str, Any]]) -> str:
    lines = ["| Loans | Case | pandas | polars | Computed | Cache (pandas / polars) |",
             "|---:|---|---:|---:|---:|---:|"]
    by_key = {(item["rows"], item["case"], item["engine"]): item for item in results}
    for rows, case in dict.fromkeys((item["rows"], item["case"]) for item in results):
        one, other = (by_key[rows, case, engine] for engine in ("pandas", "polars"))
        lines.append(f"| {rows:,} | {case} | {one['seconds'] * 1000:,.0f} ms | "
                     f"{other['seconds'] * 1000:,.0f} ms | "
                     f"{len(one['computed'])} of {one['nodes']} | "
                     f"{one['cache_mb']:,.0f} / {other['cache_mb']:,.0f} MB |")
    return "\n".join(lines)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--rows", type=int, nargs="+", default=SIZES)
    parser.add_argument("--repeat", type=int, default=3)
    parser.add_argument("--json", type=Path)
    parser.add_argument("--only", choices=["cases", "limits"])
    parser.add_argument("--peak", nargs=4, help=argparse.SUPPRESS)  # used by peak_mb
    options = parser.parse_args()
    if options.peak:
        print(_peak(*options.peak))
        return
    results: List[Dict[str, Any]] = []
    with tempfile.TemporaryDirectory() as folder:
        for rows in options.rows if options.only != "limits" else ():
            for engine in ("pandas", "polars"):
                results += benchmark(rows, engine, options.repeat, Path(folder))
                print(f"{rows:,} {engine} done", file=sys.stderr)
        second = limits(max(options.rows), options.repeat, Path(folder)) if options.only != "cases" else ""
    print(f"Python {platform.python_version()}, {platform.system()} {platform.release()}\n")
    print("\n\n".join(part for part in (table(results) if results else "", second) if part))
    if options.json:
        options.json.write_text(json.dumps(results, indent=1), encoding="utf-8")


if __name__ == "__main__":
    main()
