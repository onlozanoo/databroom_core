"""The code that does what a workflow does, in Python (with Databroom, pandas or polars), R or SQL Server.

:func:`workflow_code` writes a script with the nodes in the export order of the workflow
(:mod:`databroom.workflow.order`): each output of a node is a variable, what a decision may leave out goes in its
branch and a loop is a loop. The operations are those of the scripts of a pipeline (:mod:`databroom.generators`).

A script never does something else than the workflow without saying so. What a language cannot say stops the script, or
stops who asked for it (``strict``), and what is different but known is in the ``notes``.
"""

import datetime
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable, Dict, List, Mapping, Optional, Sequence, Tuple

from jinja2 import Environment, FileSystemLoader

from databroom.core import engine as eng
from databroom.generators.base import (LANGUAGE_LABELS, NO_NOTEBOOK, TEMPLATES_DIR, _code_cell, _markdown_cell,
                                       _notebook, _without_banner, resolve_language)
from databroom.workflow import loops
from databroom.workflow.components import changed_components, given_components
from databroom.workflow.engines import resolve_engines
from databroom.workflow.executor import RUNNABLE_KINDS
from databroom.workflow.graph import plan_nodes, validate_graph
from databroom.workflow.model import FOR_EACH, WorkflowDefinition, WorkflowError, parse_workflow
from databroom.workflow.order import ExportOrder, export_order
from databroom.workflow.parameters import parameter_values, put_values
from databroom.workflow.sources import Source, pinned_datasets, resolve_source, resolve_sources
from databroom.workflow.target_python import PythonTarget
from databroom.workflow.trace import facts_of
from databroom.workflow.target_r import RTarget
from databroom.workflow.target_tsql import TsqlTarget
from databroom.workflow.tree import Lines, Names, Note, with_real_names
from databroom.workflow.writer import Given, Problem, Titles, Writer, titles_of

UNTRANSLATABLE = "untranslatable"


class UntranslatableWorkflowError(WorkflowError):
    """A language (``label``: how it is called) cannot do what some nodes do. ``problems``: which ones, and why."""

    def __init__(self, label: str, problems: Sequence[Problem]):
        super().__init__(UNTRANSLATABLE, f"There is no {label} code that does the same: "
                         + "; ".join(str(problem) for problem in problems), problems[0].node)
        self.label, self.problems = label, list(problems)


@dataclass(frozen=True)
class CodeSpan:
    """The lines of a script that a node wrote: from ``first`` to ``last``, counted from 1. ``inside``: the loop it is
    in, whose own span has these lines too."""

    node: str
    first: int
    last: int
    inside: Optional[str] = None

    def to_dict(self) -> Dict[str, Any]:
        """The span as JSON data."""
        return {"node": self.node, "inside": self.inside, "first": self.first, "last": self.last}


@dataclass(frozen=True)
class WorkflowCode:
    """The code of a workflow.

    ``language``: ``broom``, ``pandas``, ``polars``, ``r`` or ``tsql``, and ``label``, how it is called. ``code``: the
    whole script. ``spans``: the lines of each node. ``problems``: the nodes that the language cannot do, where the
    script stops (none when it was asked to be ``strict``). ``notes``: what the script does in another way, which it
    says too; each is a text with a ``code`` and its ``values``. ``order``: the order of the nodes. ``variables``: how
    the script calls each output of a node (the node -> the output -> its variable), without those inside a loop.
    ``parts``: where each part of the script that can be run by itself is, after those before it: ``(its nodes, its
    first line, its last one)``. ``names``: what the script calls each node, without those inside a loop."""

    language: str
    label: str
    code: str
    spans: Tuple[CodeSpan, ...] = ()
    problems: Tuple[Problem, ...] = ()
    notes: Tuple[Note, ...] = ()
    order: ExportOrder = field(default_factory=lambda: ExportOrder("automatic", ()))
    title: str = ""
    variables: Dict[str, Dict[str, str]] = field(default_factory=dict)
    parts: Tuple[Tuple[Tuple[str, ...], int, int], ...] = ()
    names: Dict[str, str] = field(default_factory=dict)

    def notebook(self, title: Optional[str] = None) -> str:
        """The script as a Jupyter notebook (the text of an ``.ipynb`` file): a cell that prepares it all, one for each
        node, or for the nodes of a branch or a loop together, and one with the results. Its kernel is ``python3``, or
        ``ir`` for R.

        Raises:
            ValueError: it is for SQL Server, which has no notebooks."""
        if self.language == "tsql":
            raise ValueError(NO_NOTEBOOK)
        lines = self.code.rstrip("\n").split("\n")
        begin, end = (self.parts[0][1] - 1, self.parts[-1][2]) if self.parts else (len(lines), len(lines))
        cells = [_markdown_cell(f"# {title or self.title}\n\nGenerated by Databroom on "
                                f"{datetime.datetime.now():%Y-%m-%d %H:%M} - {self.label}. Run the cells in order."),
                 _code_cell(_without_banner("\n".join(lines[:begin])))]
        for nodes, first, last in self.parts:
            names = [self.names.get(node_id, node_id) for node_id in nodes]
            own, heading = lines[first - 1:last], ", ".join(f"`{name}`" for name in names)
            if len(names) == 1 and f"{own[0]}: ".startswith(f"# {names[0]}: "):
                heading, own = heading + own[0][len(f"# {names[0]}"):], own[1:]
            cells += [_markdown_cell(f"## {heading}"), _code_cell("\n".join(own).strip("\n"))]
        rest = "\n".join(lines[end:]).strip("\n")
        if rest:
            cells += [_markdown_cell("## Results"), _code_cell(rest.removeprefix(_results("#")).strip("\n"))]
        return _notebook(cells, self.language)

    def to_dict(self) -> Dict[str, Any]:
        """The code and what is known of it as JSON data."""
        return {"language": self.language, "label": self.label, "code": self.code,
                "spans": [span.to_dict() for span in self.spans],
                "problems": [{"node": item.node, "inside": item.inside, "reason": item.reason, "code": item.code}
                             for item in self.problems],
                "notes": [note.to_dict() for note in self.notes], "order": self.order.to_dict(),
                "variables": {node_id: dict(names) for node_id, names in self.variables.items()},
                "names": dict(self.names),
                "parts": [{"nodes": list(nodes), "first": first, "last": last} for nodes, first, last in self.parts]}


# ---------------------------------------------------------------------------
# What a run would have
# ---------------------------------------------------------------------------

def _sources(workflow: WorkflowDefinition, plan: Sequence[str], inputs: Optional[Mapping[str, Any]], base_dir: Any,
             needed: bool) -> Dict[str, Source]:
    """Where the data of each source is. ``needed``: it has to be there."""
    if needed:
        return resolve_sources(workflow, plan, inputs, base_dir, plan)  # what is not there is said with its node
    given = dict(inputs or {})
    waiting = []
    for node in workflow.nodes:
        if node["kind"] == "source" and node["id"] in plan and "snapshot" not in node:
            try:
                resolve_source(node, given, None if base_dir is None else Path(base_dir), False)
            except WorkflowError as exc:
                if exc.code != "unresolved_source" or node["config"].get("definition") is not None:
                    raise
                waiting.append(node["id"])
    rest = [node_id for node_id in plan if node_id not in waiting]
    found = resolve_sources(workflow, rest, inputs, base_dir, rest)
    return {**found, **{node_id: Source(node_id) for node_id in waiting}}


def _alone(workflow: WorkflowDefinition) -> WorkflowDefinition:
    """The workflow with its frozen nodes made from a component as nodes of no component, whose latest version may not
    be here."""
    document = workflow.document
    definition = document["definition"]
    frozen = {node["id"] for node in definition["nodes"] if "snapshot" in node and "component" in node}
    if not frozen:
        return workflow
    definition["nodes"] = [
        {"id": node["id"], "kind": "operation", "config": {"operation": "drop_duplicates"},
         "snapshot": node["snapshot"]}
        if node["id"] in frozen else node for node in definition["nodes"]]
    definition["edges"] = [edge for edge in definition["edges"] if edge["to"]["node"] not in frozen]
    return parse_workflow(document)


def workflow_code(workflow: WorkflowDefinition, language: str = "python", *,
                  inputs: Optional[Mapping[str, Any]] = None, parameters: Optional[Mapping[str, Any]] = None,
                  scope: str = "all", targets: Sequence[str] = (), strict: bool = True, engine: Optional[str] = None,
                  base_dir: Any = None, components: Optional[Mapping[str, Mapping[str, Any]]] = None,
                  project_parameters: Optional[Sequence[Mapping[str, Any]]] = None,
                  global_parameters: Optional[Sequence[Mapping[str, Any]]] = None,
                  sql_tables: Optional[Mapping[str, str]] = None, sql_order_column: Optional[str] = None,
                  names: Optional[Mapping[str, str]] = None, default_engine: Optional[str] = None,
                  cancel: Optional[Callable[[], bool]] = None) -> WorkflowCode:
    """
    The script that does what a workflow does, or the part of it that ``scope`` and ``targets`` need (see
    :func:`plan_nodes`): the code of a node has that of all it depends on.

    Except for Databroom's own, the code depends on the columns and the types of the data, so every node is computed
    once with the whole data. A script is good for other data with the same columns; what comes from the data (the value
    of a ``value`` node, the branch of an ``if``) is computed in the script.

    Args:
        language: ``"python"`` (with Databroom), ``"pandas"``, ``"polars"``, ``"r"`` or ``"sql"``.
        inputs, parameters, base_dir, components, project_parameters, global_parameters: as in :func:`run_workflow`.
        strict: ``True``: an error when the language cannot do what a node does. ``False``: the script stops there and
            says why, and the other nodes are written.
        engine: for Databroom, the engine its script reads the files with, in place of the workflow's.
        sql_tables: for SQL Server, the table of each source, by its name (``{"loans": "[dbo].[Loans]"}``). Without
            it, one called as the source.
        sql_order_column: for SQL Server, the column that says the order of the rows of its tables.
        names: what the script calls some nodes, by their id: its variables, comments and messages. The others are
            called as their label or, without one, their id. For a source it is also the table of SQL Server.
        default_engine: for Databroom, the engine when the workflow sets none.
        cancel: called before each node is computed: ``True`` gives it up (``cancelled``).

    Raises:
        UntranslatableWorkflowError: ``strict``, and the language cannot do some of it.
        WorkflowError: the workflow could not run: as in :func:`run_workflow`.
        ValueError: there is no such language.
    """
    language = resolve_language(language)
    label = LANGUAGE_LABELS[language]
    workflow, _ = given_components(workflow, components)
    known = parameter_values(workflow, parameters=parameters, project_parameters=project_parameters,
                             global_parameters=global_parameters)
    plan = plan_nodes(workflow, scope=scope, targets=targets)
    changed = next((problem for problem in changed_components(workflow) if problem.node_id in plan), None)
    if changed is not None:
        raise changed
    nodes = {node["id"]: node for node in workflow.nodes}
    filled, _, wrong = put_values(workflow, known)
    for problem in wrong:
        if problem.node_id in plan and "snapshot" not in nodes[problem.node_id]:
            raise problem
    validate_graph(filled, node_ids=plan)
    for node_id in plan:
        if nodes[node_id]["kind"] not in RUNNABLE_KINDS:
            raise WorkflowError("unsupported_capability", f"Node '{node_id}': '{nodes[node_id]['kind']}' nodes cannot "
                                                          "run yet", node_id)
    order, titles = export_order(workflow, scope=scope, targets=targets), titles_of(workflow, names)
    workflow = _alone(workflow)
    sources = _sources(workflow, plan, inputs, base_dir, language != "broom")
    pinned = pinned_datasets(workflow, plan, base_dir)
    for node_id in plan:
        if nodes[node_id]["kind"] == FOR_EACH and "snapshot" not in nodes[node_id]:
            inside = loops.body_of(workflow, nodes[node_id])
            pinned.update(pinned_datasets(inside, [node["id"] for node in inside.nodes], base_dir))
    variables, notes = Names(), []
    target: Any = RTarget(variables) if language == "r" else TsqlTarget(
        variables, _tables(sql_tables or {}, nodes, titles), sql_order_column, notes) if language == "tsql" else \
        PythonTarget(language, variables, _reads_in(workflow, plan, engine, default_engine, sources, notes))
    facts = None if target.engine is None else facts_of(workflow, plan, target.engine, known, sources, pinned,
                                                        cancel=cancel, titles=titles)
    if facts is not None:
        target.columns = facts.columns()
    writer = Writer(target, variables, facts, sources, pinned, known, titles)
    writer.notes = notes
    writer.write(workflow, order.nodes, targets)
    if workflow.document.get("execution", {}).get("error_policy") == "fail_branch":
        writer.note("The workflow goes on with the other branches when one fails, and the script stops",
                    "error_policy")
    if writer.problems and strict:
        raise UntranslatableWorkflowError(label, writer.problems)
    return _script(workflow, target, writer, order, label)


def _tables(given: Mapping[str, str], nodes: Mapping[str, Mapping[str, Any]], titles: Titles) -> Dict[str, str]:
    """The tables of the server, also by the name that the script gives to the sources that read them."""
    return {**given, **{titles[None, node_id]: given[node["config"]["source"]] for node_id, node in nodes.items()
                        if node["kind"] == "source" and "snapshot" not in node and titles[None, node_id] != node_id
                        and node["config"].get("source") in given}}


def _reads_in(workflow: WorkflowDefinition, plan: Sequence[str], engine: Optional[str],
              default_engine: Optional[str], sources: Mapping[str, Source], notes: List[Note]) -> Optional[str]:
    """The engine that the Databroom script reads its files with: one for all of them."""
    set_for = resolve_engines(workflow, engine=engine, default_engine=default_engine,
                              dataset_engines={node_id: source.engine for node_id, source in sources.items()})
    found = [set_for[node_id].engine for node_id in plan if node_id in set_for]
    chosen = {name for name in found if name != eng.AUTO}
    if len(chosen) > 1 or chosen and any(name == eng.AUTO for name in found) and len(sources) > 1:
        notes.append(Note("Some nodes of the workflow set an engine of their own; the script works in one",
                          "one_engine"))
    if chosen:
        return found[0] if found[0] != eng.AUTO else sorted(chosen)[0]
    return eng.PANDAS if len(sources) > 1 else None


# ---------------------------------------------------------------------------
# The whole script
# ---------------------------------------------------------------------------

_RULE = "-" * 75


def _begins(target: Any, writer: Writer) -> str:
    """The parameters of the workflow, at the top of the script."""
    if not writer.parameters:
        return ""
    lines = [f"{target.comment} Parameters of the workflow"]
    for name, variable in writer.parameters.items():
        item = writer.known[name]
        lines.append(target.assign(variable.name, target.literal(item.value, item.type), item.type))
    return "\n".join(lines)


def _results(comment: str) -> str:
    return f"{comment} {_RULE}\n{comment} Results\n{comment} {_RULE}"


def _ends(target: Any, results: Sequence[Given]) -> str:
    """What the script says at its end."""
    if not results:
        return ""
    lines = [_results(target.comment)]
    for given in results:
        said = target.result(given.name, given.code)
        if given.conditions:
            said = target.guarded(target.there(given.code), said)
        saving = target.saving(given.code, given.name)
        lines += ["", *said, *([saving] if saving else [])]
    return "\n".join(lines)


def _script(workflow: WorkflowDefinition, target: Any, writer: Writer, order: ExportOrder,
            label: str) -> WorkflowCode:
    lines = Lines(target.code, target.nothing)
    parts_of = lines.write_apart(writer.tree.items)
    begins, ends = _begins(target, writer), _ends(target, writer.results)
    parts = [begins, lines.text(), ends]
    context = target.finish("\n\x00\n".join(parts))
    chosen = writer.names.chosen(context["body"], context["taken"], target.fold)
    parts = [with_real_names(part.strip("\n"), chosen) for part in context["body"].split("\n\x00\n")]
    env = Environment(loader=FileSystemLoader(str(TEMPLATES_DIR)), trim_blocks=True, lstrip_blocks=True)
    title = workflow.name or workflow.id
    notes = tuple(note.renamed(chosen) for note in writer.notes)
    context["made"] = [with_real_names(name, chosen) for name in context.get("made", ())]
    header = env.get_template(target.template).render(
        **{key: value for key, value in context.items() if key != "body"}, language=target.language, label=label,
        title=" ".join(title.split()), date=f"{datetime.datetime.now():%Y-%m-%d %H:%M}",
        notes=[" ".join(f"Note: {note}".split()) for note in notes]).rstrip("\n")
    text = header + "\n\n"
    if parts[0]:
        text += "\n" + parts[0] + "\n\n"
    text += "\n"
    offset = text.count("\n")
    spans = tuple(CodeSpan(path[1], first + offset, last + offset, path[0]) for path, first, last in lines.spans())
    code = text + parts[1] + ("\n\n\n" + parts[2] if parts[2] else "") + "\n"
    variables = {node_id: {port: with_real_names(target.called_as(name), chosen) for port, name in names.items()
                           if name in chosen}
                 for node_id, names in writer.variables.items()}
    return WorkflowCode(target.language, label, code, spans, tuple(writer.problems), notes, order, title, variables,
                        tuple((nodes, first + offset, last + offset) for nodes, first, last in parts_of),
                        {node_id: writer.titles[None, node_id] for node_id in order.nodes})


__all__ = ["CodeSpan", "UntranslatableWorkflowError", "WorkflowCode", "workflow_code"]
