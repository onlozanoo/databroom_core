# databroom/core/pipeline_io.py
"""
Pipeline JSON persistence.

Format v2 (written by databroom >= 0.5)::

    {
      "format": "databroom-pipeline",
      "version": 2,
      "databroom_version": "0.6.0",
      "datasets": {"clients": {"path": "clients.csv", "file_type": "csv", "read_options": {}}},
      "steps": [{"function": "remove_empty_cols", "args": [], "kwargs": {"threshold": 0.9},
                 "comment": "Columns nobody filled in"}]
    }

``comment`` (since 1.0.1, optional) is a description of the step in Markdown.
It changes nothing of what the step does; the generated code and notebooks
include it. Earlier versions ignore it.

Format v1 (databroom <= 0.4) is a bare list of steps with the same
``{"function", "args", "kwargs"}`` structure (plus volatile metadata such as
timestamps). Both formats are accepted when loading; v1 documents are migrated
in memory with :func:`migrate`.
"""

import json
from typing import Any, Dict, List, Mapping, Optional

import numpy as np

FORMAT_NAME = "databroom-pipeline"
FORMAT_VERSION = 2
STEP_KEYS = ("function", "args", "kwargs")


class PipelineFormatError(ValueError):
    """The pipeline file is not valid JSON or not a databroom pipeline."""


def _databroom_version() -> str:
    try:
        from importlib.metadata import version
        return version("databroom")
    except Exception:  # pragma: no cover - not installed
        return "unknown"


def normalize_record(rec):
    """Convert numpy scalars / tuples into plain JSON values."""
    def convert(v):
        if isinstance(v, np.generic):  # np.float64, np.int64, etc.
            return v.item()
        if isinstance(v, dict):
            return {k: convert(val) for k, val in v.items()}
        if isinstance(v, (list, tuple)):
            return [convert(val) for val in v]
        return v
    return convert(rec)


def step_comment(step: Mapping[str, Any]) -> Optional[str]:
    """The Markdown comment of a step or history record; ``None`` when it has none or it is blank.
    ``PipelineFormatError`` when it is not text."""
    comment = step.get("comment")
    if comment is not None and not isinstance(comment, str):
        raise PipelineFormatError(f"The comment of a step must be text, got {type(comment).__name__}")
    return comment if comment and comment.strip() else None


def clean_step(record: Dict[str, Any]) -> Dict[str, Any]:
    """Keep only the reproducible part of a history record, and its comment."""
    step = {key: record[key] for key in STEP_KEYS if key in record}
    step.setdefault("args", [])
    step.setdefault("kwargs", {})
    step = normalize_record(step)
    comment = step_comment(record)
    return step if comment is None else {**step, "comment": comment}


def build_document(history: List[Dict[str, Any]],
                   datasets: Optional[Dict[str, Dict[str, Any]]] = None) -> Dict[str, Any]:
    """The pipeline document (format v2) of a history: its steps and the datasets they read."""
    return {
        "format": FORMAT_NAME,
        "version": FORMAT_VERSION,
        "databroom_version": _databroom_version(),
        "datasets": normalize_record(datasets or {}),
        "steps": [clean_step(rec) for rec in history or []],
    }


def save_pipeline(history=None, path: str = "pipeline.json",
                  datasets: Optional[Dict[str, Dict[str, Any]]] = None):
    """Save a pipeline (v2 format). Returns True if successful."""
    if not str(path).endswith(".json"):
        raise ValueError("Unsupported pipeline file format. Use a .json file.")
    document = build_document(history or [], datasets)
    with open(path, "w", encoding="utf-8") as f:
        json.dump(document, f, indent=2, ensure_ascii=False)
    return True


def migrate(document: Any) -> Dict[str, Any]:
    """Return a v2 document from a v1 list or a v2 dict (validating the structure)."""
    from databroom.core.registry import LEGACY_ALIASES

    if isinstance(document, list):
        doc = {"format": FORMAT_NAME, "version": 1, "datasets": {}, "steps": document}
    elif isinstance(document, dict) and document.get("format") == FORMAT_NAME:
        doc = dict(document)
        version = doc.get("version")
        if not isinstance(version, int) or version > FORMAT_VERSION:
            raise PipelineFormatError(
                f"Pipeline format version {version!r} is not supported by this databroom version "
                f"(max {FORMAT_VERSION}). Upgrade databroom."
            )
        doc.setdefault("datasets", {})
        doc.setdefault("steps", [])
    else:
        raise PipelineFormatError(
            "Not a databroom pipeline: expected a list of steps (v1) or an object with "
            f"\"format\": \"{FORMAT_NAME}\" (v2)."
        )

    if not isinstance(doc["datasets"], dict):
        raise PipelineFormatError("'datasets' must be an object mapping aliases to sources")
    if not isinstance(doc["steps"], list):
        raise PipelineFormatError("'steps' must be a list")
    steps = []
    for index, step in enumerate(doc["steps"]):
        if not isinstance(step, dict) or not isinstance(step.get("function"), str):
            raise PipelineFormatError(f"Step {index + 1} is not valid: missing 'function'")
        args = step.get("args") or []
        kwargs = step.get("kwargs") or {}
        if not isinstance(args, list) or not isinstance(kwargs, dict):
            raise PipelineFormatError(f"Step {index + 1} ('{step['function']}'): invalid args/kwargs")
        function = LEGACY_ALIASES.get(step["function"], step["function"])
        try:
            comment = step_comment(step)
        except PipelineFormatError as exc:
            raise PipelineFormatError(f"Step {index + 1} ('{step['function']}'): {exc}") from None
        steps.append({"function": function, "args": args, "kwargs": kwargs,
                      **({} if comment is None else {"comment": comment})})
    doc["steps"] = steps
    return doc


def load_pipeline_document(path: str) -> Dict[str, Any]:
    """Load a pipeline file (v1 or v2) as a v2 document."""
    try:
        with open(path, "r", encoding="utf-8") as f:
            raw = json.load(f)
    except json.JSONDecodeError as e:
        raise PipelineFormatError(f"Invalid pipeline JSON in {path}: {e}") from e
    return migrate(raw)


def load_pipeline(path: str) -> List[Dict[str, Any]]:
    """Load the steps of a pipeline file (v1 or v2). Kept for backward compatibility."""
    return load_pipeline_document(path)["steps"]


# The public API (docs/public-api.md): kept through 1.x, see docs/compatibility.md
__all__ = [
    "FORMAT_NAME", "FORMAT_VERSION", "STEP_KEYS", "PipelineFormatError", "normalize_record", "clean_step",
    "build_document", "save_pipeline", "migrate", "load_pipeline_document", "load_pipeline",
]
