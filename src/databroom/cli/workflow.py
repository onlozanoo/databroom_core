"""``databroom workflow``: run a workflow file without an interface."""

from contextlib import nullcontext
from pathlib import Path
from typing import Dict, List, Optional

import typer
from rich.markup import escape
from rich.table import Table

from .console import make_console

console = make_console()

workflow_app = typer.Typer(help="[bold green]Run workflows[/bold green] (graphs of operations on several datasets)",
                           rich_markup_mode="rich", context_settings={"help_option_names": ["-h", "--help"]})


@workflow_app.callback()
def _group():
    pass


def _pairs(values: Optional[List[str]], option: str) -> Dict[str, str]:
    found = {}
    for value in values or []:
        name, separator, path = value.partition("=")
        if not separator or not name or not path or name in found:
            raise typer.BadParameter(f"'{value}': give each one once, as NAME=PATH", param_hint=option)
        found[name] = path
    return found


@workflow_app.command("run")
def run_command(
    workflow_file: Path = typer.Argument(..., help="Workflow file (databroom-workflow JSON)"),
    input_: Optional[List[str]] = typer.Option(None, "--input", "-i", help="Data of a source: NAME=PATH (repeatable)"),
    output: Optional[List[str]] = typer.Option(None, "--output", "-o",
                                               help="File of an output: NODE=PATH (repeatable)"),
    engine: Optional[str] = typer.Option(None, "--engine", help="pandas, polars or auto, in place of the workflow's"),
    scope: str = typer.Option("all", "--scope", help="all, until, selection or branch"),
    target: Optional[List[str]] = typer.Option(None, "--target", help="Node of the scope (repeatable)"),
    overwrite: bool = typer.Option(False, "--overwrite", help="Replace output files that exist"),
    trust_code: bool = typer.Option(False, "--trust-code",
                                    help="Run the Python functions the workflow carries, in nodes or in histories"),
):
    """Run a workflow and write its outputs. It ends with an error code when something fails, and then writes
    nothing."""
    from databroom import workflow as wf
    from databroom.core import custom
    from databroom.workflow.output import check_targets

    inputs, targets = _pairs(input_, "--input"), _pairs(output, "--output")
    try:
        flow = wf.load_workflow(workflow_file)
        if targets:  # a wrong one should not cost a whole run
            plan = wf.plan_nodes(flow, scope=scope, targets=target or ())
            outputs = {node["id"]: node["config"].get("name") for node in flow.nodes
                       if node["kind"] == "output" and node["id"] in plan}
            check_targets(outputs, targets, overwrite=overwrite, protected_paths=[*inputs.values(), workflow_file])
        _note_histories(flow, inputs)
        with custom.trusted() if trust_code else nullcontext():
            result = wf.run_workflow(flow, inputs=inputs, engine=engine, scope=scope, targets=target or (),
                                     base_dir=workflow_file.parent)
        _report(result)
        if result.status != "success":
            raise typer.Exit(1)
        if targets:
            written = wf.publish_outputs(result, targets, overwrite=overwrite, protected_paths=[workflow_file])
            for path in written.values():
                console.print(f"Written: {escape(path)}", style="green", soft_wrap=True)
    except wf.WorkflowError as exc:
        console.print(f"Error ({exc.code}): {escape(exc.message)}", style="red", soft_wrap=True)
        raise typer.Exit(1) from exc
    except OSError as exc:
        console.print(f"Error: {escape(str(exc))}", style="red", soft_wrap=True)
        raise typer.Exit(1) from exc


def _note_histories(flow, inputs: Dict[str, str]) -> None:
    """Say which of the files given go through a history written in the workflow."""
    for node in flow.nodes:
        config = node["config"]
        definition = config.get("definition")
        given = node["id"] in inputs or config.get("source") in inputs
        steps = definition.get("steps") if isinstance(definition, dict) else None
        if node["kind"] == "source" and given and steps and config.get("state") != "original":
            count = f"{len(steps)} step{'s' if len(steps) != 1 else ''}"
            console.print(f"Node '{escape(node['id'])}': its history ({count}) runs on the file given",
                          style="dim", soft_wrap=True)


def _report(result) -> None:
    table = Table(title=f"Run {result.run_id}: {result.status}")
    for name in ("Node", "Status", "Rows", "Engine"):
        table.add_column(name)
    for node in result.nodes.values():
        table.add_row(escape(node.node_id), node.status, "" if node.rows is None else str(node.rows),
                      node.engine or "")
    console.print(table)
    for node in result.nodes.values():
        for item in node.conversions:
            console.print(f"Node '{escape(node.node_id)}': {item['rows']} rows of "
                          f"'{escape(item['node'] or item['port'])}' converted from {item['from']} to {item['to']}",
                          style="yellow", soft_wrap=True)
    for node in result.nodes.values():
        if node.message:
            console.print(f"Node '{escape(node.node_id)}': {escape(node.message)}", style="red", soft_wrap=True)
