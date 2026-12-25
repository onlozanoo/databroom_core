"""``databroom workflow``: run a workflow file without an interface."""

import json
import sys
from contextlib import contextmanager, nullcontext
from pathlib import Path
from typing import Any, Dict, List, Mapping, Optional

import typer
from rich.markup import escape
from rich.table import Table

from .console import make_console

console = make_console()
MAX_GATHERED = 500  # characters shown of a collection

workflow_app = typer.Typer(help="[bold green]Run workflows[/bold green] (graphs of operations on several datasets)",
                           rich_markup_mode="rich", context_settings={"help_option_names": ["-h", "--help"]})


@workflow_app.callback()
def _group():
    pass


def _wrong_option(message: str) -> typer.Exit:
    """Not ``typer.BadParameter``: the oldest Typer allowed cannot show it with a recent Click."""
    typer.echo(f"Error: {message}", err=True)
    return typer.Exit(2)


def _pairs(values: Optional[List[str]], option: str, form: str = "NAME=PATH") -> Dict[str, str]:
    found = {}
    for value in values or []:
        name, separator, path = value.partition("=")
        if not separator or not name or not path or name in found:
            raise _wrong_option(f"{option} '{value}': give each one once, as {form}")
        found[name] = path
    return found


def _as_declared(parameter: Mapping[str, Any], text: str) -> Any:
    """A value written in the command line, read as the type of its parameter. One that is not of it stays as it is, to
    be refused as any other."""
    kind = parameter["type"]
    if text == "null" and (kind != "string" or parameter.get("nullable")):
        return None
    if kind == "bool":
        return {"true": True, "false": False}.get(text, text)
    try:
        return {"float": float, "integer": int}.get(kind, str)(text)
    except ValueError:
        return text


def _values(flow, file: Optional[Path], given: Dict[str, str]) -> Dict[str, Any]:
    """The values of parameters for this run: those of a file, and in their place the ones of the command line."""
    found: Dict[str, Any] = {}
    if file is not None:
        try:
            found = json.loads(file.read_text(encoding="utf-8-sig"))
        except ValueError as exc:
            raise _wrong_option(f"--params-file '{file}': it is not a JSON file ({exc})") from exc
        if not isinstance(found, dict):
            raise _wrong_option(f"--params-file '{file}': it must be a JSON object, {{\"parameter\": value}}")
    declared = {parameter["id"]: parameter for parameter in flow.parameters}
    return {**found, **{name: _as_declared(declared[name], text) if name in declared else text
                        for name, text in given.items()}}


@workflow_app.command("run")
def run_command(
    workflow_file: Path = typer.Argument(..., help="Workflow file (databroom-workflow JSON)"),
    input_: Optional[List[str]] = typer.Option(None, "--input", "-i", help="Data of a source: NAME=PATH (repeatable)"),
    output: Optional[List[str]] = typer.Option(None, "--output", "-o",
                                               help="File of an output: NODE=PATH (repeatable)"),
    component: Optional[List[str]] = typer.Option(None, "--component",
                                                  help="Latest version of a pipeline, function or macro the workflow "
                                                       "follows: ID=PATH (repeatable)"),
    param: Optional[List[str]] = typer.Option(None, "--param", "-p",
                                              help="Value of a parameter for this run: ID=VALUE (repeatable)"),
    params_file: Optional[Path] = typer.Option(None, "--params-file", exists=True, dir_okay=False,
                                               help="JSON file with values of parameters for this run: "
                                                    '{"id": value}'),
    engine: Optional[str] = typer.Option(None, "--engine", help="pandas, polars or auto, in place of the workflow's"),
    scope: str = typer.Option("all", "--scope", help="all, until, selection or branch"),
    target: Optional[List[str]] = typer.Option(None, "--target", help="Node of the scope (repeatable)"),
    overwrite: bool = typer.Option(False, "--overwrite", help="Replace output files that exist"),
    error_policy: Optional[str] = typer.Option(None, "--error-policy",
                                               help="fail_fast (stop at the first failure) or fail_branch (go on with "
                                                    "what does not depend on it), in place of the workflow's"),
    allow_partial: bool = typer.Option(False, "--allow-partial",
                                       help="Write the outputs that finished when other branches failed"),
    report: Optional[Path] = typer.Option(None, "--report",
                                          help="JSON file for what was run and how it went, also when it fails"),
    parallel: Optional[int] = typer.Option(None, "--parallel", min=1, max=16,
                                           help="Nodes that can run at once, in place of the workflow's (2 if it says "
                                                "nothing)"),
    cache_dir: Optional[Path] = typer.Option(None, "--cache-dir",
                                             help="Folder for results that take long, so that the next run with it "
                                                  "does not compute them again. It holds data: use one of yours"),
    memory_mb: Optional[float] = typer.Option(None, "--memory-mb", min=0,
                                              help="With --cache-dir: memory for results that may be needed again"),
    disk_mb: Optional[float] = typer.Option(None, "--disk-mb", min=0, help="With --cache-dir: the most it may take"),
    trust_code: bool = typer.Option(False, "--trust-code",
                                    help="Run the Python functions the workflow carries, in nodes or in histories"),
):
    """Run a workflow and write its outputs. It ends with an error code when something fails, and then writes
    nothing, unless --allow-partial says otherwise."""
    from databroom import workflow as wf
    from databroom.core import custom
    from databroom.workflow.output import check_targets

    inputs, targets = _pairs(input_, "--input"), _pairs(output, "--output")
    versions = _pairs(component, "--component")
    values = _pairs(param, "--param", "ID=VALUE")
    read = [*inputs.values(), *versions.values(), workflow_file, *([] if params_file is None else [params_file])]
    if cache_dir is None and (memory_mb is not None or disk_mb is not None):
        raise _wrong_option("--memory-mb and --disk-mb are the limits of what --cache-dir keeps: give it too")
    cache = None if cache_dir is None else wf.MemoryCache(disk=wf.DiskCache(cache_dir))
    limits = {"parallel": parallel, "memory_mb": memory_mb, "disk_mb": disk_mb}
    try:
        flow = wf.load_workflow(workflow_file)
        parameters = _values(flow, params_file, values)
        if targets:  # a wrong one should not cost a whole run
            plan = wf.plan_nodes(flow, scope=scope, targets=target or ())
            outputs = {node["id"]: node["config"].get("name") for node in flow.nodes
                       if node["kind"] == "output" and node["id"] in plan}
            check_targets(outputs, targets, overwrite=overwrite, protected_paths=read)
        if report is not None:
            _check_file(report, "report", [*read, *targets.values()], overwrite)
        components = {key: wf.read_component(path) for key, path in versions.items()}
        _note_histories(flow, inputs)
        with custom.trusted() if trust_code else nullcontext():
            result = wf.run_workflow(flow, inputs=inputs, engine=engine, scope=scope, targets=target or (),
                                     base_dir=workflow_file.parent, error_policy=error_policy, cache=cache,
                                     limits=limits, keep="results", components=components, parameters=parameters)
        _report(result, flow)
        try:
            _publish(result, targets, overwrite, allow_partial, read)
        finally:
            if report is not None:
                report.write_text(json.dumps(result.to_dict(), indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
                console.print(f"Report: {escape(str(report))}", style="dim", soft_wrap=True)
        if result.status != "success":
            raise typer.Exit(1)
    except wf.WorkflowError as exc:
        console.print(f"Error ({exc.code}): {escape(exc.message)}", style="red", soft_wrap=True)
        raise typer.Exit(1) from exc
    except OSError as exc:
        console.print(f"Error: {escape(str(exc))}", style="red", soft_wrap=True)
        raise typer.Exit(1) from exc


@workflow_app.command("code")
def code_command(
    workflow_file: Path = typer.Argument(..., help="Workflow file (databroom-workflow JSON)"),
    lang: str = typer.Option("python", "--lang", "-l", help="python (with Databroom), pandas, polars, r or sql"),
    output: Optional[Path] = typer.Option(None, "--output", "-o",
                                          help="File for the code, or for a notebook if it ends in .ipynb. Without it, "
                                               "the code is shown"),
    input_: Optional[List[str]] = typer.Option(None, "--input", "-i", help="Data of a source: NAME=PATH (repeatable)"),
    component: Optional[List[str]] = typer.Option(None, "--component",
                                                  help="Latest version of a pipeline, function or macro the workflow "
                                                       "follows: ID=PATH (repeatable)"),
    param: Optional[List[str]] = typer.Option(None, "--param", "-p",
                                              help="Value of a parameter in the script: ID=VALUE (repeatable)"),
    params_file: Optional[Path] = typer.Option(None, "--params-file", exists=True, dir_okay=False,
                                               help='JSON file with values of parameters: {"id": value}'),
    engine: Optional[str] = typer.Option(None, "--engine",
                                         help="With --lang python: pandas or polars, in place of the workflow's"),
    scope: str = typer.Option("all", "--scope", help="all, until, selection or branch"),
    target: Optional[List[str]] = typer.Option(None, "--target", help="Node of the scope (repeatable)"),
    allow_partial_code: bool = typer.Option(False, "--allow-partial-code",
                                            help="Write it also when the language cannot do some of the nodes: the "
                                                 "script stops there and says why"),
    sql_table: Optional[List[str]] = typer.Option(None, "--sql-table",
                                                  help="With --lang sql: table of a source, NAME=TABLE (repeatable)"),
    sql_order_column: Optional[str] = typer.Option(None, "--sql-order-column",
                                                   help="With --lang sql: column of the tables that says the order of "
                                                        "their rows"),
    overwrite: bool = typer.Option(False, "--overwrite", help="Replace the output file if it exists"),
    trust_code: bool = typer.Option(False, "--trust-code",
                                    help="Run the Python functions the workflow carries, which the code for pandas and "
                                         "polars needs"),
):
    """Write the script that does what a workflow does, or a part of it."""
    from databroom import workflow as wf
    from databroom.core import custom

    inputs, versions = _pairs(input_, "--input"), _pairs(component, "--component")
    values, tables = _pairs(param, "--param", "ID=VALUE"), _pairs(sql_table, "--sql-table", "NAME=TABLE")
    read = [*inputs.values(), *versions.values(), workflow_file, *([] if params_file is None else [params_file])]
    try:
        flow = wf.load_workflow(workflow_file)
        if output is not None:
            _check_file(output, "code", read, overwrite)
        components = {key: wf.read_component(path) for key, path in versions.items()}
        with custom.trusted() if trust_code else nullcontext():
            code = wf.workflow_code(flow, lang, inputs=inputs, parameters=_values(flow, params_file, values),
                                    scope=scope, targets=target or (), strict=not allow_partial_code,
                                    engine=engine, base_dir=workflow_file.parent, components=components,
                                    sql_tables=tables, sql_order_column=sql_order_column)
        text = code.notebook() if output is not None and output.suffix.lower() == ".ipynb" else code.code
        if output is None:
            # what goes to a file or another program is UTF-8, as a script is read, and not in the code page of Windows
            typer.echo(text if sys.stdout.isatty() else text.encode("utf-8"), nl=False)
        else:
            output.write_text(text, encoding="utf-8")
    except wf.UntranslatableWorkflowError as exc:
        typer.echo(f"There is no {exc.label} code that does the same (--allow-partial-code writes the rest):", err=True)
        for problem in exc.problems:
            typer.echo(f"  {problem}", err=True)
        raise typer.Exit(1) from exc
    except wf.WorkflowError as exc:
        typer.echo(f"Error ({exc.code}): {exc.message}", err=True)
        raise typer.Exit(1) from exc
    except (OSError, ValueError) as exc:
        typer.echo(f"Error: {exc}", err=True)
        raise typer.Exit(1) from exc
    for problem in code.problems:
        typer.echo(f"The script stops at {problem}", err=True)
    for note in code.notes:
        typer.echo(f"Note: {note}", err=True)
    if output is not None:
        console.print(f"Written: {escape(str(output))}", style="green", soft_wrap=True)


def _size(count: int) -> str:
    size, unit = float(count), "bytes"
    for unit in ("bytes", "KB", "MB", "GB"):
        if size < 1000 or unit == "GB":
            break
        size /= 1000
    return f"{size:.0f} {unit}" if unit == "bytes" else f"{size:.1f} {unit}"


_NEEDED = {"data": "the data '{name}'", "snapshot": "the snapshot of '{name}'",
           "component": "the latest version of '{name}' (--component {id}=PATH)",
           "parameter": "a value for the parameter '{name}' (--param {name}=VALUE)"}


def _describe(bundle, missing: bool) -> None:
    """What a bundle has and what it needs. ``missing``: say which packages are not installed here too."""
    table = Table(title=escape(f"{bundle.name} ({bundle.kind})"))
    for title in ("File", "What it is", "Size"):
        table.add_column(title, justify="right" if title == "Size" else "left", overflow="fold")
    for file in bundle.files:
        table.add_row(escape(file.path), escape(file.role), _size(file.bytes))
    console.print(table)
    lines = []
    for item in bundle.requires:
        name, file = str(item["name"]), item.get("file")
        if item.get("kind") == "data" and not file:
            text = f"the data '{name}' (--input {name}=PATH)"
        else:
            text = _NEEDED.get(str(item.get("kind")), "'{name}'").format(name=name, id=item.get("id"))
        lines.append(text + (f": {file}" if file else ""))
    if lines:
        console.print("It does not have, and needs:", style="yellow")
        for line in lines:
            console.print(f"  - {escape(line)}", soft_wrap=True)
    if bundle.functions:
        names = ", ".join(str(item["name"]) for item in bundle.functions)
        console.print(escape(f"It carries Python functions, which only run with --trust-code: {names}"),
                      style="yellow", soft_wrap=True)
    lost = [str(item["module"] or item["name"]) for item in bundle.missing_packages()] if missing else []
    if lost and bundle.functions:
        console.print(escape(f"Packages they use that are not installed here: {', '.join(lost)}"), style="yellow",
                      soft_wrap=True)


@contextmanager
def _explained():
    from databroom.workflow import WorkflowError

    try:
        yield
    except WorkflowError as exc:
        console.print(f"Error ({exc.code}): {escape(exc.message)}", style="red", soft_wrap=True)
        raise typer.Exit(1) from exc
    except OSError as exc:
        console.print(f"Error: {escape(str(exc))}", style="red", soft_wrap=True)
        raise typer.Exit(1) from exc


@workflow_app.command("bundle")
def bundle_command(
    workflow_file: Path = typer.Argument(..., help="Workflow file (databroom-workflow JSON)"),
    output: Path = typer.Option(..., "--output", "-o", help="The bundle: a .broomflow file"),
    input_: Optional[List[str]] = typer.Option(None, "--input", "-i", help="Data of a source: NAME=PATH (repeatable)"),
    component: Optional[List[str]] = typer.Option(None, "--component",
                                                  help="Latest version of a pipeline, function or macro the workflow "
                                                       "follows, to put it in: ID=PATH (repeatable)"),
    data: bool = typer.Option(False, "--data", help="Put in the files that its sources read"),
    snapshots: bool = typer.Option(False, "--snapshots",
                                   help="Put in the snapshots of its nodes and those that its pipelines carry"),
    overwrite: bool = typer.Option(False, "--overwrite", help="Replace the bundle if it exists"),
):
    """Put a workflow in one file, to send it. Its data only goes in when it is asked."""
    from databroom import workflow as wf

    inputs, versions = _pairs(input_, "--input"), _pairs(component, "--component")
    with _explained():
        bundle = wf.bundle_workflow(
            wf.load_workflow(workflow_file), output, base_dir=workflow_file.parent, inputs=inputs, data=data,
            components={key: wf.read_component(path) for key, path in versions.items()}, snapshots=snapshots,
            overwrite=overwrite)
        _describe(bundle, missing=False)
        console.print(f"Written: {escape(str(output))} ({_size(output.stat().st_size)})", style="green", soft_wrap=True)


@workflow_app.command("inspect")
def inspect_command(bundle_file: Path = typer.Argument(..., help="Bundle (.broomflow)")):
    """Say what a bundle has and what it needs. Nothing in it is run or written."""
    from databroom import workflow as wf

    with _explained():
        _describe(wf.read_bundle(bundle_file), missing=True)


@workflow_app.command("extract")
def extract_command(bundle_file: Path = typer.Argument(..., help="Bundle (.broomflow) of a workflow"),
                    folder: Path = typer.Argument(..., help="Folder for its files: a new one, or empty")):
    """Take the files of a bundle out to a folder, once they are checked. Nothing in it is run."""
    from databroom import workflow as wf

    with _explained():
        bundle = wf.read_bundle(bundle_file)
        wf.bundled_workflow(bundle)  # a project is for Databroom GUI
        bundle = wf.extract_bundle(bundle_file, folder)
        _describe(bundle, missing=True)
        console.print(f"Written: {escape(str(folder / bundle.main))}", style="green", soft_wrap=True)


def _check_file(path: Path, what: str, others: List, overwrite: bool) -> None:
    from databroom.workflow import WorkflowError
    from databroom.workflow.output import _is_one_of

    if not path.parent.is_dir() or path.is_dir():
        raise WorkflowError("invalid_target", f"The folder of '{path}' does not exist")
    if _is_one_of(path, others):
        raise WorkflowError("protected_path", f"The {what} cannot go to '{path}': it is another file of the run")
    if path.exists() and not overwrite:
        raise WorkflowError("file_exists", f"'{path}' already exists")


def _publish(result, targets: Dict[str, str], overwrite: bool, allow_partial: bool, read: List) -> None:
    """Write what can be written: everything the run chose, or with --allow-partial what a partial run did finish."""
    from databroom import workflow as wf

    if result.status == "success" or result.status == "partial" and allow_partial:
        targets = dict(targets)
        for key in list(targets):
            left_out = [node_id for node_id, name in result.skipped_outputs.items() if key in (node_id, name)]
            if left_out and key not in result.outputs and key not in result.outputs.values():
                stays = f"; '{targets[key]}' stays as it was" if Path(targets[key]).exists() else ""
                origin = result.nodes[left_out[0]].omitted_by["node"]
                why = (f"is in a branch that '{origin}' did not choose" if result.nodes[origin].rounds is None else
                       f"has nothing: no round of '{origin}' gave it anything")
                console.print(escape(f"Not written: '{key}' {why}{stays}"), style="yellow", soft_wrap=True)
                del targets[key]
    if result.status == "partial" and allow_partial:
        done = {key: path for key, path in targets.items() if key in result.outputs or key in result.outputs.values()}
        for key in targets.keys() - done.keys():
            console.print(f"Not written: '{escape(key)}' has no result", style="yellow", soft_wrap=True)
        targets = done
    elif result.status != "success":
        return
    if targets:
        written = wf.publish_outputs(result, targets, overwrite=overwrite, protected_paths=read,
                                     allow_partial=allow_partial)
        for path in written.values():
            console.print(f"Written: {escape(path)}", style="green", soft_wrap=True)


def _note_histories(flow, inputs: Dict[str, str]) -> None:
    """Say which of the files given go through a history written in the workflow."""
    for node in flow.nodes:
        config = node["config"]
        definition = config.get("definition")
        given = node["id"] in inputs or config.get("source") in inputs
        steps = definition.get("steps") if isinstance(definition, dict) else None
        state = config.get("state")
        if isinstance(state, dict) and steps:  # up to one of them
            steps = steps[:next((at + 1 for at, step in enumerate(steps) if step.get("id") == state.get("step")), 0)]
        if node["kind"] == "source" and "snapshot" not in node and given and steps and state != "original":
            count = f"{len(steps)} step{'s' if len(steps) != 1 else ''}"
            console.print(f"Node '{escape(node['id'])}': its history ({count}) runs on the file given",
                          style="dim", soft_wrap=True)


def _report_branches(result, flow) -> None:
    """What the decisions chose, and what they left out."""
    outputs = {node["id"]: {f"case:{case['id']}": case.get("label") or case["id"] for case in node["config"]["cases"]}
               for node in flow.nodes if node["kind"] == "switch"}
    left_out: Dict[str, List[str]] = {}
    for node in result.nodes.values():
        if node.status == "skipped":
            left_out.setdefault(node.omitted_by["node"], []).append(node.node_id)
    for node in result.nodes.values():
        if node.decision is None:
            continue
        names = outputs.get(node.node_id, {})
        chosen, *also = [f"'{names.get(port, port)}'" for port in (node.decision["port"], *node.decision["also"])]
        text = f"Node '{node.node_id}': it chose {chosen}" + (f" (also met: {', '.join(also)})" if also else "")
        if node.node_id in left_out:
            text += f". Left out: {', '.join(left_out[node.node_id])}"
        console.print(escape(text), style="cyan", soft_wrap=True)


def _show(where: str, shown: Mapping[str, Any]) -> None:
    """What a node shows: its text, and the first rows of its table."""
    if shown["text"] is not None:
        console.print(escape(f"{where}: {shown['text']}"), soft_wrap=True, highlight=False)
    if shown["table"] is not None:
        rows, total = shown["table"]["rows"], shown["table"]["total"]
        # not the title of the table, which is broken in lines as wide as it
        console.print(escape(f"{where}: {len(rows)} of {total} rows"), soft_wrap=True, highlight=False)
        table = Table()
        for name in shown["table"]["columns"]:
            table.add_column(escape(name))
        for row in rows:
            table.add_row(*("" if cell is None else escape(str(cell)) for cell in row))
        console.print(table)


def _report_loops(result) -> None:
    """How the rounds of each loop went, what they showed and what they gathered; and the nodes that show something."""
    from databroom.workflow.show import said

    for node in result.nodes.values():
        if node.shown is not None:
            _show(f"Node '{node.node_id}'", node.shown)
        if node.rounds is None:
            continue
        ran, failed = node.rounds["ran"], len(node.failed_rounds)
        console.print(escape(f"Node '{node.node_id}': {len(ran)} of {node.rounds['total']} rounds"
                             + (f", {failed} failed" if failed else "")), style="yellow" if failed else "cyan",
                      soft_wrap=True)
        for item in ran:
            where = f"Node '{node.node_id}', round {item['number']} ('{said(item['value'])}')"
            for shown in item["shown"]:
                _show(f"{where}, '{shown['node']}'", shown)
            if item["status"] == "failed" and node.status == "success":  # if not, it is the message of the node
                inside = f" in '{item['node']}'" if item["node"] else ""
                console.print(escape(f"{where}: it failed{inside}: {item['message']}"), style="yellow", soft_wrap=True)
        for given in (node.outputs or {}).values():
            if given["type"] != "dataset":
                text = said(given["value"])
                console.print(escape(f"Node '{node.node_id}': '{given['name']}' is "
                                     f"{text if len(text) <= MAX_GATHERED else text[:MAX_GATHERED] + '…'}"),
                              style="dim", soft_wrap=True, highlight=False)
        after = [other.node_id for other in result.nodes.values()
                 if other.status == "skipped" and other.omitted_by["node"] == node.node_id]
        if after:
            console.print(escape(f"Node '{node.node_id}': no round gave anything to {', '.join(after)}"),
                          style="cyan", soft_wrap=True)


def _report_checks(result) -> None:
    """The rules that are not met. What the critical ones say is the message of the node that failed."""
    from databroom.workflow.checks import said

    for node in result.nodes.values():
        if node.checks is None:
            continue
        met = sum(item["passed"] for item in node.checks)
        console.print(f"Node '{escape(node.node_id)}': {met} of {len(node.checks)} rules met", style="dim",
                      soft_wrap=True)
        for item in node.checks:
            if item["severity"] in ("info", "warning"):
                console.print(f"Node '{escape(node.node_id)}': {item['severity']}, {escape(said(item))}",
                              style="yellow" if item["severity"] == "warning" else "dim", soft_wrap=True)


def _report(result, flow) -> None:
    table = Table(title=f"Run {result.run_id}: {result.status}")
    for name in ("Node", "Status", "Rows", "Engine"):
        table.add_column(name)
    for node in result.nodes.values():
        table.add_row(escape(node.node_id), node.status, "" if node.rows is None else str(node.rows),
                      node.engine or "")
    console.print(table)
    if result.warnings:
        console.print(f"Warnings: {len(result.warnings)}", style="yellow")
    for item in result.parameters:
        if item["level"] is not None:
            console.print(f"Parameter '{escape(item['id'])}': {escape(json.dumps(item['value'], ensure_ascii=False))} "
                          f"({item['level']})", style="dim", soft_wrap=True)
    cached = sum(node.cached for node in result.nodes.values())
    if cached:
        console.print(f"Not computed again: {cached} of {len(result.nodes)} nodes", style="dim", soft_wrap=True)
    for node in result.nodes.values():
        if node.snapshot is not None:
            taken = f" of {node.snapshot['taken_at']}" if node.snapshot["taken_at"] else ""
            console.print(f"Node '{escape(node.node_id)}': its snapshot{escape(str(taken))} is used, nothing is "
                          "computed", style="cyan", soft_wrap=True)
    _report_branches(result, flow)
    _report_loops(result)
    _report_checks(result)
    for node in result.nodes.values():
        if node.component is not None:
            console.print(f"Node '{escape(node.node_id)}': version {node.component['digest'][:12]} of "
                          f"'{escape(node.component['name'] or node.component['id'])}' ({node.component['mode']})",
                          style="dim", soft_wrap=True)
    for node in result.nodes.values():
        if node.value is not None:
            console.print(f"Node '{escape(node.node_id)}': its value is "
                          f"{escape(json.dumps(node.value, ensure_ascii=False))}", style="dim", soft_wrap=True)
    for node in result.nodes.values():
        for item in node.conversions:
            console.print(f"Node '{escape(node.node_id)}': {item['rows']} rows of "
                          f"'{escape(item['node'] or item['port'])}' converted from {item['from']} to {item['to']}",
                          style="yellow", soft_wrap=True)
    for node in result.nodes.values():
        if node.status == "success" and node.failures:
            times = f"failed {len(node.failures)} time{'s' if len(node.failures) != 1 else ''}"
            then = "then it worked" if node.fallback is None else f"'{node.fallback['node']}' is used in its place"
            console.print(f"Node '{escape(node.node_id)}': {times}, {escape(then)}: "
                          f"{escape(node.failures[-1]['message'])}", style="yellow", soft_wrap=True)
    for node in result.nodes.values():
        if node.message:
            console.print(f"Node '{escape(node.node_id)}': {escape(node.message)}", style="red", soft_wrap=True)
