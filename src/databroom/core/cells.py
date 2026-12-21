"""Single cells, for interfaces that show and edit a table (public API).

``cell_value`` reads one cell as a JSON value; ``parse_cell_text`` and ``cell_parser`` turn text typed or pasted by
a user into a value of the column's type, as the ``edit_cells`` operation expects it. They live in
:mod:`databroom.core.ops.editing`, which keeps working as an import path.
"""

from databroom.core.ops.editing import cell_parser, cell_value, parse_cell_text

__all__ = ["cell_value", "parse_cell_text", "cell_parser"]
