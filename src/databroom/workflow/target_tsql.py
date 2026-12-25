"""The code of a workflow in T-SQL, for SQL Server.

A table is a temporary table, with the order of its rows in a hidden column, and a value is a variable. The operations
are those of the SQL scripts of a pipeline (``generators/emitters/tsql.py``). There are no branches in these scripts:
the decisions, the loops, the rules of an ``assert`` and the functions of the user are refused.
"""

import re
from typing import Any, Dict, List, Mapping, Optional, Sequence, Set, Tuple

from databroom.core.expr.nodes import Node
from databroom.core.expr.printers import _is_int_dtype, sql_ident, sql_string
from databroom.generators.emitters import EmitState, Unsupported, comment_lines, get_emitter, lower, steps_from_history
from databroom.generators.emitters.tsql import DST, ROW, SRC
from databroom.workflow.scalars import Scalar, tsql_scalar
from databroom.workflow.tree import Names, Note
from databroom.workflow.variables import TSQL

_TYPES = {"float": "FLOAT", "integer": "BIGINT", "string": "NVARCHAR(4000)", "bool": "BIT", "date": "DATE"}
_MARK = re.compile(r"_databroom_name_\d+_")


def _stop(message: str) -> str:
    return f"THROW 50001, {sql_string('databroom: ' + message)}, 1;"


class TsqlTarget:
    """What each thing that a workflow does is in T-SQL.

    ``tables``: where the data of each source is, by its name; ``order_column``: the one that says the order of the
    rows there. What has to be told of them goes to ``notes``."""

    code = TSQL
    language = "tsql"
    template = "workflow/tsql.j2"
    comment = "--"
    scripts = "the T-SQL scripts"
    branches = loops = rules = alternatives = own_functions = names_outputs = False
    gives_nothing = True
    nothing = ""
    both = " AND "
    engine = "pandas"  # the one its data is looked at in
    fold = staticmethod(str.lower)

    def __init__(self, names: Names, tables: Optional[Mapping[str, str]], order_column: Optional[str],
                 notes: List[Note]):
        self.names = names
        self.given, self.order_column, self.notes = dict(tables or {}), order_column, notes
        self.state = EmitState(language="tsql")
        self.columns: Set[str] = set()
        self._values: Set[str] = set()  # the marks that are variables: the others are tables
        self._schemas: Dict[str, Tuple[List[str], Dict[str, Any]]] = {}
        self._numbers: Dict[str, int] = {}  # what the steps of a node are numbered from: no two are the same
        self._next = 1
        self._others: Dict[Tuple[str, str], str] = {}

    # -- small things ----------------------------------------------------------------------------------
    @staticmethod
    def literal(value: Any, kind: Optional[str] = None) -> str:
        """A value as JSON has it, of a type, as code."""
        if value is None:
            return "NULL"
        if isinstance(value, bool):
            return str(int(value))
        if isinstance(value, str):
            return f"'{value}'" if kind == "date" else sql_string(value)
        return repr(float(value)) if kind == "float" else str(value)

    @staticmethod
    def scalar(node: Node, names: Mapping[str, str], types: Mapping[str, str], may_lack: Set[str],
               whole: bool) -> Scalar:
        return tsql_scalar(node, names, types, may_lack)

    def assign(self, name: str, code: str, kind: Optional[str] = None) -> str:
        self._values.add(name)
        return f"DECLARE {name} {_TYPES[kind or 'string']} = {code};"

    @staticmethod
    def refuse(message: str) -> str:
        return _stop(message.partition("databroom: ")[2] or message)

    @staticmethod
    def fail_without(name: str, message: str) -> List[str]:
        return [f"IF {name} IS NULL", f"    {_stop(message)}"]

    def take(self, name: str, table: str, column: str, kind: str) -> List[str]:
        self._values.add(name)
        place, dtype = sql_ident(column), str(self._schemas.get(table, ([], {}))[1].get(column))
        lines = [f"IF (SELECT COUNT(*) FROM {table}) <> 1",
                 f"    {_stop('there is an only value in a table of one row, and this one has more, or none')}"]
        exact = {"integer": f"{place} <> FLOOR({place})",
                 "date": f"CAST({place} AS DATETIME2) <> CAST(CAST({place} AS DATE) AS DATETIME2)"}.get(kind)
        if exact and not (kind == "integer" and _is_int_dtype(dtype)):
            lines += [f"IF EXISTS (SELECT 1 FROM {table} WHERE {exact})",
                      f"    {_stop(f'the value of {column!r} is not of the type {kind}')}"]
        return [*lines, f"DECLARE {name} {_TYPES[kind]} = (SELECT {place} FROM {table});",
                *self.fail_without(name, f"there is no value in {column!r}: the table is empty, or all of it is "
                                         "missing")]

    def take_size(self, name: str, table: str, kind: str) -> List[str]:
        return [self.assign(name, f"(SELECT COUNT_BIG(*) FROM {table})", kind)]

    # -- data ------------------------------------------------------------------------------------------
    def source(self, source: Mapping[str, Any], name: str, schema: Any = None, called: str = "") -> List[str]:
        """The lines that take a table of the server. ``schema``: its columns, their types and which ones are text."""
        table = self.given.get(called)
        if table is None:
            table = f"[dbo].{sql_ident(called)}"
            self.notes.append(Note(f"The data of '{called}' is read from the table {table}: load it there, or change "
                                   "the name of the table", "sql_table", source=called, table=table))
        columns, dtypes, _ = schema
        self._schemas[name] = list(columns), dict(zip(columns, dtypes))
        order = sql_ident(self.order_column) if self.order_column else "(SELECT NULL)"
        items = ", ".join([f"ROW_NUMBER() OVER (ORDER BY {order}) AS {ROW}", *map(sql_ident, columns)])
        return [f"SELECT {items}", f"INTO {name}", f"FROM {table};"]

    # -- operations ------------------------------------------------------------------------------------
    def _other(self, dst: str, key: str, hint: str) -> str:
        """Another table that the steps into ``dst`` make: the same one each time they are written."""
        if (dst, key) not in self._others:
            self._others[dst, key] = self.names.new(hint)
        return self._others[dst, key]

    def operation(self, records: Sequence[Dict[str, Any]], tables: Mapping[str, str], src: str, dst: str,
                  state: EmitState) -> str:
        """The steps of ``records`` on the table ``src``, into ``dst``. ``tables``: the others they use, by the name
        they have for them."""
        steps = lower(steps_from_history([dict(record) for record in records]))
        state.tables, state.data["tsql"] = dict(tables), {}
        if src in self._schemas:
            columns, dtypes = self._schemas[src]
            state.data["tsql"] = {"columns": list(columns), "dtypes": dict(dtypes), "initial": list(columns)}
        first = self._numbers.setdefault(dst, self._next)
        self._next = max(self._next, first + len(steps))
        last = max((place for place, step in enumerate(steps) if not step.output), default=None)
        emitter = get_emitter(self.language).emitter
        many, before, current, lines = len(records) > 1, 0, src, []
        for place, step in enumerate(steps):
            index, step.index = step.index, first + place
            if index != before:
                lines += [f"-- {index}. {step.heading}"] if many else []
                lines += comment_lines(step, "--")
                before = index
            try:
                piece = emitter.emit(step, state)
            except Unsupported as exc:
                raise Unsupported((f"step {index}, {step.shown}: " if many else "") + exc.reason) from None
            if step.output:
                into = state.tables[step.output] = self._other(dst, f"output {step.output}", step.output)
            else:
                into = dst if place == last else self._other(dst, f"step {place}", f"{self.names.hint(dst)}_step")
            self._schemas[into] = list(piece.columns), dict(piece.dtypes)
            lines += [statement.replace(SRC, current).replace(DST, into) for statement in piece.statements]
            current = current if step.output else into
        if last is None:
            self._schemas[dst] = self._schemas[src]
            lines.append(f"SELECT *\nINTO {dst}\nFROM {src};")
        return "\n".join(lines)

    @staticmethod
    def tidy(text: str) -> str:
        return text

    @staticmethod
    def inline(text: str, dst: str) -> Optional[str]:
        return None

    # -- the whole script ------------------------------------------------------------------------------
    def finish(self, body: str) -> Dict[str, Any]:
        """What the template needs, and the names that a table or a variable cannot have."""
        body = _MARK.sub(lambda match: self.called_as(match.group()), body)
        own = {name for name in re.findall(r"(?:INTO|DECLARE) [#@](\w+)", body) if not _MARK.fullmatch(name)}
        return {"body": body, "taken": own, "ordered": self.order_column is not None,
                "made": list(dict.fromkeys(re.findall(r"INTO (#\w+)", body)))}

    def called_as(self, mark: str) -> str:
        """A name as the script writes it."""
        return f"{'@' if mark in self._values else '#'}{mark}"

    def result(self, title: str, table: str) -> List[str]:
        columns = ", ".join(map(sql_ident, self._schemas[table][0])) if table in self._schemas else "*"
        return [f"-- {' '.join(title.split())}", f"SELECT {columns}\nFROM {table}\nORDER BY {ROW};"]

    @staticmethod
    def saving(table: str, file: str) -> str:
        return ""


__all__ = ["TsqlTarget"]
