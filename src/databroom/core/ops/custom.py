# databroom/core/ops/custom.py
"""
The two operations that run what a user made: ``custom_function`` (Python
code, :mod:`databroom.core.custom`) and ``macro`` (several steps as one,
:mod:`databroom.core.macros`).

They are internal: the step carries the definition, so they work in pipelines
like any other operation, but they are not part of the catalog.
"""

from typing import Any, Dict

from databroom.core import custom, macros
from databroom.core.registry import Param, operation


@operation(
    category="transformation",
    params=[
        Param("name", "str", help="Name of the function"),
        Param("source", "str", help="Python code of the function"),
        Param("params", "mapping", default=None, help="Values of the function's parameters"),
    ],
    summary="Run your own Python function on the table",
    internal=True,
    prepare=custom.prepare_step,
)
def custom_function(df, name, source, params=None):
    """Run your own Python function on the table (it needs a permission, see databroom.core.custom)."""
    return custom.execute(df, name, source, params)


def _expand(params: Dict[str, Any]):
    return macros.read_macro(params["definition"]).expand(params.get("params"))


@operation(
    category="transformation",
    params=[
        Param("definition", "mapping", help="The macro: its steps and the fields it asks for"),
        Param("params", "mapping", default=None, help="Values of the macro's fields"),
    ],
    summary="Run the steps of a macro as one",
    internal=True,
    prepare=macros.prepare_step,
    expand=_expand,
    recorded=macros.run_recorded,
    row_local_for=lambda params: macros.read_macro(params["definition"]).row_local,
)
def macro(df, definition, params=None):
    """Run the steps of a macro as one."""
    return macros.run_recorded(df, definition, params)[0]
