# databroom/generators/emitters/broom.py
"""Python code that replays the pipeline through the Broom API (exact by construction)."""

from typing import Any, Dict, List, Tuple

from databroom.core import custom
from databroom.generators.emitters import Emitter, EmitState, Step, Unsupported, comment_lines, own

TEMPLATE = "python_pipeline.py.j2"


class _BroomEmitter(Emitter):
    """Every registered operation is a Broom method, so every step is supported."""

    def emit(self, step: Step, state: EmitState):
        if step.function == custom.OPERATION:
            return f".apply_function({own.use(state, step)[1]}{own.arguments(step)})"
        params = dict(step.given)
        if step.output:
            params["output"] = step.output
        formatted = ", ".join(f"{key}={value!r}" for key, value in params.items())
        return f".{step.function}({formatted})"


emitter = _BroomEmitter("python", lowers=False)


def non_default(step: Step) -> Step:
    """Drop parameters equal to their default value (cleaner generated code)."""
    from databroom.core import registry

    defaults = registry.get(step.function).defaults()
    step.given = {k: v for k, v in step.given.items() if k not in defaults or defaults[k] != v}
    return step


def assemble(pieces: List[Tuple[Step, Any]], state: EmitState) -> str:
    """One chained statement with a method per line: ``df = df.a() \\``, then ``    .b()``. A step with a comment
    is a statement of its own, below the comment."""
    code = ""
    alone = True  # the next step starts a statement
    for step, piece in pieces:
        if isinstance(piece, Unsupported):  # pragma: no cover - never raised for Broom
            code += f"\nraise NotImplementedError({piece.reason!r})"
            break
        comment = "".join(line + "\n" for line in comment_lines(step))
        if alone or comment:
            code += ("\n\n" if code else "") + comment + f"df = df{piece}"
        else:
            code += " \\\n    " + piece
        alone = bool(comment)
    return own.resolve(code, state)


def context(state: EmitState) -> Dict[str, Any]:
    return own.context(state)
