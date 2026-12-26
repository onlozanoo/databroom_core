"""Writing the results of a run to files.

Only a successful full run is published (or, when asked, what a partial one did finish), never over a file it was made
from, and an existing file only with ``overwrite``. Every file is written apart first and then moved into place: a
failure or a cancellation before that leaves everything as it was. Several files are not one transaction: when one
cannot be moved, the error says which were already written.
"""

import os
import time
import uuid
from pathlib import Path
from typing import Any, Callable, Dict, Iterable, Mapping, Optional

from databroom.core import file_io
from databroom.workflow.executor import PARTIAL, SUCCESS, RunResult
from databroom.workflow.model import WorkflowError
from databroom.workflow.paths import real_path
from databroom.workflow.sources import utc

OUTPUT_SUFFIXES = (".csv", ".xlsx", ".json", ".parquet", ".pq")


def _same_name(path: Path) -> str:
    return os.path.normcase(real_path(path))


def _is_one_of(path: Path, others: Iterable[Any]) -> bool:
    for other in others:
        if _same_name(path) == _same_name(Path(other)):
            return True
        try:
            if os.path.samefile(path, other):
                return True
        except OSError:  # one of them does not exist
            pass
    return False


def check_targets(outputs: Mapping[str, str], targets: Mapping[str, Any], *, overwrite: bool = False,
                  protected_paths: Iterable[Any] = ()) -> Dict[str, Path]:
    """Where each result goes, checked: ``outputs`` is node id -> name of the output nodes, and a key of ``targets``
    is one of those ids, or a name only one of them has. Returns node id -> path."""
    if not targets:
        raise WorkflowError("invalid_request", "Give the file of at least one output")
    protected = list(protected_paths)
    found: Dict[str, Path] = {}
    for key, value in targets.items():
        named = [node_id for node_id, name in outputs.items() if name == key]
        node_id = key if key in outputs else named[0] if len(named) == 1 else None
        if node_id is None or node_id in found:
            raise WorkflowError("unknown_output", f"There is no single output '{key}'; give the id of an output "
                                                  f"node: {', '.join(outputs) or 'none ran'}")
        path = Path(value).expanduser()
        if path.suffix.lower() not in OUTPUT_SUFFIXES:
            raise WorkflowError("invalid_target", f"'{path.name}': an output is one of "
                                                  f"{', '.join(OUTPUT_SUFFIXES)}", node_id)
        if not path.parent.is_dir() or path.is_dir():
            raise WorkflowError("invalid_target", f"The folder of '{path}' does not exist", node_id)
        if any(_same_name(path) == _same_name(other) for other in found.values()):
            raise WorkflowError("invalid_target", f"Two outputs go to '{path}'", node_id)
        if _is_one_of(path, protected):
            raise WorkflowError("protected_path", f"'{path}' cannot be replaced: it is the data the run read, or "
                                                  "a protected file", node_id)
        if path.exists() and not overwrite:
            raise WorkflowError("file_exists", f"'{path}' already exists", node_id)
        found[node_id] = path
    return found


def publish_outputs(result: RunResult, targets: Mapping[str, Any], *, overwrite: bool = False,
                    protected_paths: Iterable[Any] = (),
                    cancel: Optional[Callable[[], bool]] = None, allow_partial: bool = False) -> Dict[str, str]:
    """
    Write outputs of a successful full run. ``targets``: output node id (or unique output name) -> file, whose
    extension gives the format. ``allow_partial``: also those of a ``"partial"`` run, where something they do not
    depend on failed. Returns the keys given and what was written, which is also added to ``result.artifacts``. An
    output in a branch that no decision chose (``result.skipped_outputs``) has nothing to write: it is not in what is
    returned, and a file that is there stays as it was.

    Raises:
        WorkflowError: ``not_publishable`` (a preview, or a run that did not succeed or did only in part),
            ``unknown_output``, ``invalid_target``,
            ``protected_path``, ``file_exists``, ``cancelled``, ``write_failed`` (nothing was
            replaced) or ``partial_publish`` (``published``: what was written).
    """
    if result.mode == "full" and result.status == PARTIAL and not allow_partial:
        raise WorkflowError("not_publishable", "Some nodes of the run, or some rounds of a loop, failed; allow a "
                                               "partial run to write the results of the others")
    if result.mode != "full" or result.status not in (SUCCESS, PARTIAL):
        raise WorkflowError("not_publishable", "Only the results of a successful full run are written")
    skipped = {key for key in targets if key not in result.outputs and key not in result.outputs.values()
               and (key in result.skipped_outputs or list(result.skipped_outputs.values()).count(key) == 1)}
    if skipped and skipped == set(targets):
        return {}
    targets = {key: path for key, path in targets.items() if key not in skipped}
    paths = check_targets(result.outputs, targets, overwrite=overwrite,
                          protected_paths=[*result.source_files, *protected_paths])
    keys = dict(zip(paths, targets))  # node id -> the key it was asked with
    staged: Dict[str, Path] = {}
    written: Dict[str, str] = {}
    try:
        for node_id, path in paths.items():
            temporary = path.parent / f".{path.stem}.{uuid.uuid4().hex[:8]}{path.suffix}"
            staged[node_id] = temporary
            try:
                file_io.write_file(result._tables[node_id], str(temporary))
            except Exception as exc:  # engine writers raise many types
                raise WorkflowError("write_failed", f"Cannot write '{path}': {exc}", node_id) from exc
        if cancel is not None and cancel():
            raise WorkflowError("cancelled", "The publication was cancelled: nothing was written")
        for node_id, path in paths.items():
            try:
                os.replace(staged[node_id], path)
            except OSError as exc:
                error = WorkflowError("partial_publish" if written else "write_failed",
                                      f"Cannot replace '{path}': {exc}. Written: "
                                      f"{', '.join(written.values()) or 'nothing'}", node_id)
                error.published = dict(written)
                raise error from exc
            written[keys[node_id]] = str(path)
            result.artifacts.append({"node_id": node_id, "name": result.outputs[node_id], "path": str(path),
                                     "written_at": utc(time.time())})
    finally:
        for temporary in staged.values():
            temporary.unlink(missing_ok=True)
    return written
