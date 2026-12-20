# databroom/custom.py
"""Types for the parameters of your own functions (see :mod:`databroom.core.custom`)::

    from databroom.custom import Column, Columns, NewColumn

``Column`` and ``Columns`` are existing columns of the table; ``NewColumn`` is the name of one to create."""

from databroom.core.custom import Column, Columns, NewColumn

__all__ = ["Column", "Columns", "NewColumn"]
