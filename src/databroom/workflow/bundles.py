"""A workflow in one file that can be sent: a bundle (``.broomflow``, see :mod:`databroom.workflow.archive`).

It has the workflow, with the pipelines, functions and macros of its nodes, and only when it is asked the files with
data that it reads: ``data`` (the files of its sources) and ``snapshots`` (those of its frozen nodes and the ones its
pipelines carry). What is left out is noted in ``requires``, with the place inside where it would go and without the
folder it was in: put there, once the bundle is taken out, the workflow finds it. Permissions to run code, caches and
environments are never part of it, and neither are pickle files, which run code when they are read.
"""

import ast
import json
import os
import platform
import sys
from dataclasses import replace
from importlib import metadata
from pathlib import Path, PurePosixPath, PureWindowsPath
from typing import (Any, Callable, Collection, Dict, Iterable, Iterator, List, Mapping, NamedTuple, Optional, Sequence,
                    Set, Tuple)

from databroom.core import custom
from databroom.core.file_io import EXTENSION_TO_TYPE
from databroom.workflow import archive
from databroom.workflow.archive import Bundle, BundleItem, bundle_path, installed_version, name_problem
from databroom.workflow.components import LIVE, every_node, resolve_components
from databroom.workflow.model import WorkflowDefinition, WorkflowError, parse_workflow
from databroom.workflow.parameters import parameter_values
from databroom.workflow.paths import real_path
from databroom.workflow.sources import resolve_source

WORKFLOW = "workflow"
MAIN = "workflow.json"
DATA, SNAPSHOT, COMPONENT, PARAMETER = "data", "snapshot", "component", "parameter"
_FOLDERS = {DATA: "data", SNAPSHOT: "snapshots"}


class NamedFile(NamedTuple):
    """Where a workflow names a file with data. ``role``: ``"data"`` or ``"snapshot"``. ``name``: what the workflow
    calls it. ``node``: the one it is for; of what is inside a loop, the loop. ``entry``: the object of the document
    whose ``path`` says which file it is. ``needed``: whether the workflow does not run without it."""

    role: str
    name: str
    node: str
    entry: Dict[str, Any]
    needed: bool


def _entry(holder: Any, key: str) -> Optional[Dict[str, Any]]:
    """The object that names a file in ``holder``, where a text alone is its path."""
    if isinstance(holder.get(key), str):
        holder[key] = {"path": holder[key]}
    entry = holder.get(key)
    return entry if isinstance(entry, dict) and isinstance(entry.get("path"), str) else None


def named_files(document: Dict[str, Any]) -> List[NamedFile]:
    """
    Every place where a workflow (its ``document``) names a file with data, to check them or to change their paths. A
    frozen node needs only that of its snapshot; the others are to go back to what it does. A path that is written alone
    becomes ``{"path": …}`` in the document.
    """
    return list(_places(document))


def _places(document: Dict[str, Any]) -> Iterator[NamedFile]:
    for loop, node in every_node(document["definition"]["nodes"]):
        config, live, shown = node["config"], "snapshot" not in node, loop or node["id"]
        if not live:
            yield NamedFile(SNAPSHOT, node.get("label") or node["id"], shown, node["snapshot"], True)
        holder: Any = None
        if node["kind"] == "source":
            entry = _entry(config, "definition")
            if entry is not None:
                yield NamedFile(DATA, str(config.get("source")), shown, entry, live)
            holder = config.get("definition")
        elif node["kind"] == "subpipeline":
            holder = config.get("pipeline")
        datasets = holder.get("datasets") if isinstance(holder, dict) else None
        for alias in datasets if isinstance(datasets, dict) else ():
            entry = _entry(datasets, alias)
            if entry is not None:
                kept = bool(entry.get("sha256"))
                # without a hash, a pipeline gets that dataset from its connections
                yield NamedFile(SNAPSHOT if kept else DATA, alias, shown, entry,
                                live and (kept or node["kind"] == "source"))


def _file_name(path: str) -> str:
    """The name of a file, without its folder, whatever the system its path is of."""
    return PureWindowsPath(PurePosixPath(path).name).name


def _is_pickle(entry: Mapping[str, Any]) -> bool:
    suffix = PurePosixPath(_file_name(entry["path"])).suffix.lower()
    return "pickle" in (entry.get("file_type"), EXTENSION_TO_TYPE.get(suffix))


def _steps(document: Mapping[str, Any]) -> Iterator[Mapping[str, Any]]:
    """Every step a workflow could run, wherever it is."""
    for _, node in every_node(document["definition"]["nodes"]):
        config = node["config"]
        if "operation" in config:
            yield {"function": config["operation"], "kwargs": config.get("kwargs") or {}}
        for holder in (config.get("definition"), config.get("pipeline")):
            steps = holder.get("steps") if isinstance(holder, dict) else holder if isinstance(holder, list) else None
            yield from (step for step in (steps if isinstance(steps, list) else []) if isinstance(step, Mapping))


def _requires(document: Dict[str, Any], inside: Collection[str]) -> List[Dict[str, Any]]:
    """What a workflow needs that is not one of the files ``inside`` the bundle."""
    found: Dict[Tuple[Any, ...], Dict[str, Any]] = {}

    def need(kind: str, name: str, node: Optional[str], **about: Any) -> None:
        item = found.setdefault((kind, name, *about.values()), {"kind": kind, "name": name, **about, "nodes": []})
        if node is not None and node not in item["nodes"]:
            item["nodes"].append(node)

    for place in _places(document):
        if place.needed and place.entry["path"] not in inside:
            need(place.role, place.name, place.node, file=place.entry["path"])
    for loop, node in every_node(document["definition"]["nodes"]):
        component = node.get("component") or {}
        if "snapshot" in node:
            continue
        if component.get("mode") == LIVE:
            need(COMPONENT, component.get("name") or component["id"], loop or node["id"], id=component["id"])
        if node["kind"] == "source" and node["config"].get("definition") is None:
            need(DATA, str(node["config"].get("source")), node["id"], file=None)
    for value in parameter_values(parse_workflow(document)):
        if value.code == "missing_parameter":
            need(PARAMETER, value.id, None, type=value.type)
    return list(found.values())


def functions_in(document: Mapping[str, Any]) -> List[Dict[str, Any]]:
    """The functions of users that a workflow carries, each text once: ``name``, ``source`` and ``sha256``."""
    return [{key: item[key] for key in ("name", "source", "sha256")}
            for item in custom.code_in_steps(_steps(document))]


def used_packages(sources: Iterable[str]) -> List[Dict[str, Any]]:
    """The packages that Python code (each of ``sources``) imports, and databroom, pandas and polars, with the version
    of each one that is installed here (``None``: it is not): ``{"name", "module", "version"}``. The code is read, never
    run."""
    modules: Set[str] = set()
    for source in sources:
        try:
            tree = ast.parse(source)
        except (SyntaxError, ValueError, RecursionError, MemoryError):
            continue
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                modules.update(item.name.split(".")[0] for item in node.names)
            elif isinstance(node, ast.ImportFrom) and node.module and not node.level:
                modules.add(node.module.split(".")[0])
    always = ["databroom", "pandas", "polars"]
    own = sorted(modules - {*always, *sys.stdlib_module_names})
    known = metadata.packages_distributions() if own else {}
    names = {module: known.get(module, [module])[0] for module in (*always, *own)}
    return [{"name": name, "module": module, "version": installed_version(name)} for module, name in names.items()]


def _with_inputs(workflow: WorkflowDefinition, inputs: Mapping[str, Any], base: Path) -> WorkflowDefinition:
    """The workflow with the files its sources are given written in them, as :func:`run_workflow` would take them."""
    document = workflow.document
    used = set()
    for node in document["definition"]["nodes"]:
        config = node["config"]
        key = next((key for key in (node["id"], config.get("source")) if isinstance(key, str) and key in inputs), None)
        if node["kind"] != "source" or key is None:
            continue
        used.add(key)
        source = resolve_source(node, inputs, base, needed=False)
        if source.path is None:
            raise WorkflowError("invalid_request", f"The input '{key}' is a table in memory: write it to a file to "
                                                   "put it in a bundle", node["id"])
        about = {name: getattr(source, name) for name in ("path", "file_type", "read_options", "sha256", "steps",
                                                          "datasets", "engine")}
        config["definition"] = {name: value for name, value in about.items() if value}
        config.pop("state", None)  # its history is already the part that it takes
    unknown = sorted(map(str, set(inputs) - used))
    if unknown:
        raise WorkflowError("invalid_request", f"There is no source '{unknown[0]}' in the workflow")
    return parse_workflow(document)


def _whole(workflow: WorkflowDefinition, base_dir: Any, inputs: Optional[Mapping[str, Any]],
           components: Optional[Mapping[str, Mapping[str, Any]]]) -> Tuple[Dict[str, Any], List[Dict[str, Any]]]:
    """The document that goes in the bundle, whose entries can be changed, and the files that could go with it."""
    base = Path(base_dir or ".")
    document = resolve_components(_with_inputs(workflow, inputs or {}, base), components or {}).document
    found: Dict[Tuple[str, str], Dict[str, Any]] = {}
    for place in _places(document):
        origin = real_path(base / place.entry["path"])
        item = found.setdefault((place.role, os.path.normcase(origin)), {
            "role": place.role, "name": place.name, "nodes": [], "path": origin, "bytes": None, "needed": False,
            "refused": None, "sha256": None, "entries": []})
        if place.node not in item["nodes"]:
            item["nodes"].append(place.node)
        item["needed"] = item["needed"] or place.needed
        item["sha256"] = item["sha256"] or place.entry.get("sha256")
        item["entries"].append(place.entry)
        if _is_pickle(place.entry):
            item["refused"] = "pickle"
        elif not os.path.isfile(origin):
            item["refused"] = "missing"
        else:
            item["bytes"] = os.path.getsize(origin)
    return document, list(found.values())


def workflow_files(workflow: WorkflowDefinition, *, base_dir: Any = None, inputs: Optional[Mapping[str, Any]] = None,
                   components: Optional[Mapping[str, Mapping[str, Any]]] = None) -> List[Dict[str, Any]]:
    """
    The files with data that a workflow uses, to choose what goes in its bundle. The arguments are those of
    :func:`bundle_workflow`. Of each one: its ``role`` (``"data"`` or ``"snapshot"``), the ``name`` that the workflow
    gives it, the ``nodes`` it is for, its ``path``, its ``bytes``, whether the workflow does not run without it
    (``needed``), and ``refused``: why it cannot go in one (``"missing"``, ``"pickle"``) or ``None``.
    """
    return [{key: value for key, value in item.items() if key not in ("entries", "sha256")}
            for item in _whole(workflow, base_dir, inputs, components)[1]]


def bundle_workflow(workflow: WorkflowDefinition, path: Any, *, base_dir: Any = None,
                    inputs: Optional[Mapping[str, Any]] = None,
                    components: Optional[Mapping[str, Mapping[str, Any]]] = None, data: bool = False,
                    snapshots: bool = False, extra: Sequence[BundleItem] = (),
                    written_by: Optional[Mapping[str, str]] = None, overwrite: bool = False,
                    cancel: Optional[Callable[[], bool]] = None) -> Bundle:
    """
    Write a workflow to a ``.broomflow`` file, to send it or to keep it. ``workflow`` is not changed and nothing runs.

    Args:
        base_dir: where the relative paths of the workflow start (the folder of its file).
        inputs: the files of its sources, as in :func:`run_workflow`. A table in memory has none.
        components: the latest versions of what its live nodes follow, to pin them there. One that is not given stays
            live, and who opens the bundle needs it.
        data: put in the files its sources read.
        snapshots: put in the snapshots of its nodes and those that its pipelines and histories carry.
        extra: other files (:class:`BundleItem`), such as the record of its runs.
        written_by, overwrite, cancel: as in :func:`write_bundle`.

    Returns:
        The :class:`Bundle`. Its ``requires`` has all that was left out: also what was asked for and is not there, and
        pickle files, which never go in one.

    Raises:
        WorkflowError: the codes of :func:`write_bundle`, or ``invalid_request`` (an input that is not a file or that
            no source has).
    """
    document, files = _whole(workflow, base_dir, inputs, components)
    items, named = list(extra), [item.path for item in extra]
    for item in files:
        name = _file_name(item["path"])
        if item["role"] == SNAPSHOT and item["sha256"]:
            name = f"{item['sha256']}{Path(name).suffix}"
        inside = bundle_path(_FOLDERS[item["role"]], name, named)
        named.append(inside)
        if item["refused"] is None and (data if item["role"] == DATA else snapshots):
            items.append(BundleItem(inside, item["role"], item["path"], item["sha256"]))
        for entry in item["entries"]:  # also of a file that stays out: where it would be
            entry["path"] = inside
    functions = functions_in(document)
    text = json.dumps(parse_workflow(document).document, indent=2, ensure_ascii=False) + "\n"
    return archive.write_bundle(
        path, [BundleItem(MAIN, WORKFLOW, text.encode("utf-8")), *items], kind=WORKFLOW, name=workflow.name, main=MAIN,
        requires=_requires(document, [item.path for item in items]),
        functions=[{key: item[key] for key in ("name", "sha256")} for item in functions],
        python=platform.python_version(), packages=used_packages(item["source"] for item in functions),
        written_by=written_by, overwrite=overwrite, cancel=cancel)


def bundled_workflow(bundle: Bundle) -> WorkflowDefinition:
    """
    The workflow of a bundle, to look at it without taking it out: its files are named as they are inside. Nothing
    runs.

    Raises:
        WorkflowError: ``invalid_request`` (it is a bundle of something else), ``unsafe_bundle`` (it names a file that
            could be out of the bundle) and the codes of :func:`parse_workflow`.
    """
    if bundle.kind != WORKFLOW:
        raise WorkflowError("invalid_request", f"'{bundle.name}' is a bundle of a {bundle.kind}, not of a workflow")
    try:
        document = json.loads(bundle.read(bundle.main).decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError, RecursionError) as exc:
        raise archive.invalid(f"its workflow cannot be read ({exc})") from exc
    workflow = parse_workflow(document)
    for place in _places(workflow.document):
        problem = name_problem(place.entry["path"])
        if problem is not None:
            raise archive.unsafe(f"its node '{place.node}' reads {place.entry['path'][:200]!r}: {problem}")
    return workflow


def read_bundle(path: Any) -> Bundle:
    """
    Look at a bundle: what it holds, what it needs and the code it carries. Nothing is written, run or installed, and
    everything that can be told without unpacking its data is checked. Of a workflow, ``requires`` and ``functions``
    are read from the workflow itself, not from what the bundle says of it.

    Raises:
        WorkflowError: ``not_a_bundle``, ``unsupported_version`` (it is of a newer databroom), ``unsafe_bundle`` (it
            has something that should not be there: it may have been made to do harm) or ``invalid_bundle`` (it is
            damaged), and those of :func:`parse_workflow`.
        OSError: the file cannot be read.
    """
    bundle = archive._read(path)
    if bundle.kind != WORKFLOW:
        return bundle
    document = bundled_workflow(bundle).document
    return replace(
        bundle, requires=tuple(_requires(document, {file.path for file in bundle.files})),
        functions=tuple({key: item[key] for key in ("name", "sha256")} for item in functions_in(document)))


def extract_bundle(path: Any, folder: Any, *, cancel: Optional[Callable[[], bool]] = None) -> Bundle:
    """
    Take the files of a bundle out to ``folder``, which is new or empty, and check each one. When something is wrong
    nothing is left there. The file to start with is ``folder / bundle.main``: of a workflow, one that
    :func:`load_workflow` reads and :func:`run_workflow` runs with ``base_dir=folder``.

    Raises:
        WorkflowError: the codes of :func:`read_bundle`, ``file_exists`` (the folder has something) or ``cancelled``.
        OSError: the files cannot be written, or there is no room for them.
    """
    bundle = read_bundle(path)
    archive._take_out(bundle, folder, cancel)
    return bundle
