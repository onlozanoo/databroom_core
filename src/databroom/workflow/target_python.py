"""The code of a workflow in Python: with Databroom, with pandas or with polars.

The pandas and polars scripts carry the functions they use, the same ones that the workflow runs with
(``generators/emitters/inline.py``); the Databroom one imports them from :mod:`databroom.workflow.script`.
"""

import builtins
import datetime
import json
import keyword
import re
from importlib import import_module
from typing import Any, Dict, Iterable, List, Mapping, Optional, Sequence, Set, Tuple

from databroom.core import custom, registry
from databroom.core.expr.nodes import Node
from databroom.generators.base import _py_read_kwargs, _source_type
from databroom.generators.emitters import (EmitState, Step, Unsupported, comment_lines, get_emitter, lower, own,
                                           steps_from_history)
from databroom.workflow import script
from databroom.workflow.scalars import Scalar, python_literal, python_scalar
from databroom.workflow.tree import Names, in_text
from databroom.workflow.variables import PYTHON

_WIDTH = 110


def _heading(step: Step, number: int) -> List[str]:
    return [f"# {number}. {step.heading}"]


class PythonTarget:
    """What each thing that a workflow does is in Python. ``language``: ``broom``, ``pandas`` or ``polars``."""

    code = PYTHON
    comment = "#"
    scripts = "the Python scripts"
    template = "workflow/python.j2"
    branches = loops = rules = alternatives = own_functions = names_outputs = True
    gives_nothing = False  # whether a division by zero gives nothing, and not an error
    nothing = "{} = None"
    fold = staticmethod(str)  # what the names that are the same have in common

    def __init__(self, language: str, names: Names, engine: Optional[str] = None):
        self.language, self.names = language, names
        self.engine = None if language == "broom" else language  # the one its data is looked at in
        self.read_in = engine  # the one that Databroom reads the files with
        self.state = EmitState(language=language)
        self.module = get_emitter(language)
        self.called: Set[str] = set()  # functions of Databroom that the script imports
        self._outputs: Dict[Tuple[str, str], str] = {}

    # -- small things ----------------------------------------------------------------------------------
    @staticmethod
    def literal(value: Any, kind: Optional[str] = None) -> str:
        """A value as JSON has it, of a type, as code."""
        if value is None:
            return "None"
        if kind == "date":
            return python_literal(datetime.date.fromisoformat(value))
        return python_literal(float(value) if kind == "float" else value)

    @staticmethod
    def scalar(node: Node, names: Mapping[str, str], types: Mapping[str, str], may_lack: Set[str],
               whole: bool) -> Scalar:
        """An expression made of values. ``whole``: it goes where only a whole number does."""
        found = python_scalar(node, names, may_lack)
        return Scalar(f"int({found.code})", found.needed) if whole else found

    @staticmethod
    def assign(name: str, code: str, kind: Optional[str] = None) -> str:
        """Give ``name`` a table or a value, of the type ``kind``."""
        return f"{name} = {code}"

    def call(self, function: str, *args: str, **kwargs: str) -> str:
        """A call to one of the functions of :mod:`databroom.workflow.script`."""
        if self.language == "broom":
            self.called.add(function)
        else:
            shared = import_module("databroom.core.backends._flow")
            engine = import_module(f"databroom.core.backends.{self.language}.flow")
            self._inline(getattr(engine, function, None) or getattr(shared, function))
        return f"{function}({', '.join([*args, *(f'{key}={value}' for key, value in kwargs.items())])})"

    def _inline(self, function: Any) -> None:
        bucket = self.state.data.setdefault("functions", [])
        if function not in bucket:
            bucket.append(function)

    def refuse(self, message: str) -> str:
        return f"raise NotImplementedError({message!r})"

    @staticmethod
    def fail_without(name: str, message: str) -> List[str]:
        """Stop when a value is missing."""
        return [f"if {name} is None:", f"    raise ValueError({message!r})"]

    def take(self, name: str, table: str, column: str, kind: str) -> List[str]:
        """Give ``name`` the only value of a table."""
        return [f"{name} = {self.call('only_value', table, repr(column), repr(kind))}"]

    @staticmethod
    def take_size(name: str, table: str, kind: str) -> List[str]:
        return [f"{name} = float(len({table}))" if kind == "float" else f"{name} = len({table})"]

    @staticmethod
    def instead(lines: Sequence[str], title: str, name: str, other: str, may_not: bool) -> List[str]:
        """The lines of a node, and the table that goes on in the place of ``name`` when they fail. ``may_not``: that
        table may not be there either."""
        inside = [f"    {line}" for text in lines for line in text.split("\n")]
        return ["try:", *inside, "except Exception as exc:", *([f"    if {other} is None:", "        raise"]
                                                                if may_not else []),
                f'    print(f"{in_text(title)} failed: {{exc}}. Another table goes on in its place")',
                f"    {name} = {other}"]

    # -- conditions ------------------------------------------------------------------------------------
    @staticmethod
    def there(name: str) -> str:
        return f"{name} is not None"

    @staticmethod
    def chose(name: str, port: Any) -> str:
        """Whether a decision chose an output: ``True`` or ``False`` of an ``if``, or what a ``switch`` calls it."""
        return name if port is True else f"not {name}" if port is False else f"{name} == {port!r}"

    @staticmethod
    def when(test: str, code: str) -> str:
        """The table of a branch, or nothing when it did not run."""
        return f"{code} if {test} else None"

    both = " and "

    def cases(self, name: str, tests: Sequence[Tuple[str, str]], other: Optional[str], message: str) -> List[str]:
        """Give ``name`` what the first test that is met says."""
        lines = []
        for number, (test, called) in enumerate(tests):
            lines += [f"{'elif' if number else 'if'} {test}:", f"    {name} = {called!r}"]
        return [*lines, "else:", f"    {name} = {other!r}" if other is not None else (
            f"    raise ValueError({message!r})")]

    @staticmethod
    def one_of(name: str, values: Sequence[Any], kind: str) -> str:
        items = [PythonTarget.literal(value, kind) for value in values]
        return f"{name} == {items[0]}" if len(items) == 1 else f"{name} in ({', '.join(items)})"

    @staticmethod
    def guarded(test: str, lines: Sequence[str]) -> List[str]:
        """Lines that are for when a condition is met."""
        return [f"if {test}:", *(f"    {line}" for line in lines)]

    # -- data ------------------------------------------------------------------------------------------
    def read(self, source: Mapping[str, Any]) -> str:
        """A file as a table."""
        path = json.dumps(str(source["path"]), ensure_ascii=False)
        options, kind = _py_read_kwargs(dict(source)), _source_type(dict(source))
        if self.language == "broom":
            given = "" if not source.get("file_type") else f", {source['file_type']!r}"
            engine = f", engine={self.read_in!r}" if self.read_in else ""
            trusted = ", trust_pickle=True" if kind == "pickle" else ""
            return f"Broom.from_file({path}{given}{engine}{options}{trusted}).get_df()"
        from databroom.core import file_io

        self.state.data.setdefault("kinds", set()).add(kind)
        if kind == "pickle":
            self._inline(file_io.pickled_table)
        if kind == "parquet" and self.language == "pandas":
            self._inline(file_io.index_to_columns)
        return f"missing_integers_as_float(read_data({path}{options}))"

    def source(self, source: Mapping[str, Any], name: str, schema: Any = None, called: str = "") -> List[str]:
        return [f"{name} = {self.read(source)}"]

    # -- operations ------------------------------------------------------------------------------------
    def operation(self, records: Sequence[Dict[str, Any]], tables: Mapping[str, str], src: str, dst: str,
                  state: EmitState) -> str:
        """The steps of ``records`` on the table ``src``, into ``dst``. ``tables``: the others they use, by the name
        they have for them."""
        steps = steps_from_history([dict(record) for record in records])
        if self.language == "broom":
            return self._chain(steps, tables, src, dst, state)
        state.tables = dict(tables)
        lines: List[str] = []
        current, before, many = src, 0, len(records) > 1
        for step in lower(steps):
            if step.index != before:
                lines += [*(_heading(step, step.index) if many else ()), *comment_lines(step)]
                before = step.index
            try:
                piece = self.module.emitter.emit(step, state)
            except Unsupported as exc:
                where = f"step {step.index}, {step.shown}: " if many else ""
                raise Unsupported(where + exc.reason) from None
            into = dst
            if step.output:
                into = self._outputs.setdefault((dst, step.output), "") or self.names.new(step.output)
                self._outputs[dst, step.output] = state.tables[step.output] = into
            lines += [line.replace("$SRC", current).replace("$DST", into) for line in piece]
            current = current if step.output else dst
        if current == src:
            lines.append(f"{dst} = {src}")
        return "\n".join(lines)

    def _chain(self, steps: List[Step], tables: Mapping[str, str], src: str, dst: str, state: EmitState) -> str:
        calls: List[str] = [f".add_dataset({alias!r}, {code})" for alias, code in tables.items()]
        for step in steps:
            if step.comment:
                calls += comment_lines(step)
            if step.function == custom.OPERATION:
                calls.append(f".apply_function({own.use(state, step)[1]}{own.arguments(step)})")
                continue
            defaults = registry.get(step.function).defaults()
            params = {key: value for key, value in step.given.items()
                      if key not in defaults or defaults[key] != value or type(defaults[key]) is not type(value)}
            if step.output:
                params["output"] = step.output
            calls.append(f".{step.function}({', '.join(f'{key}={value!r}' for key, value in params.items())})")
        begins = src if src.startswith("Broom.") else f"Broom({src})"
        return "\n".join([f"{dst} = (", f"    {begins}", *(f"    {call}" for call in calls), "    .get_df()", ")"])

    @staticmethod
    def tidy(text: str) -> str:
        """The code of a node with a single short step in one line. It is done with the names of the values in it: how
        long they are now does not count."""
        lines = text.split("\n")
        whole = lines[0][:-1] + "".join(line.strip() for line in lines[1:-1])
        fits = len(lines) in (4, 5) and lines[0].endswith(" = (") and lines[-1] == ")" and not any(
            line.lstrip().startswith("#") for line in lines) and len(re.sub(r"_databroom_name_", "", whole)) <= _WIDTH
        return whole if fits else text

    def inline(self, text: str, dst: str) -> Optional[str]:
        """The code of a table that is used once, without giving it a name; ``None`` when it takes several lines."""
        code = None
        for line in text.split("\n"):
            if not line.startswith(f"{dst} = ") or code is not None and dst not in line[len(dst):]:
                return None
            code = line[len(dst) + 3:].replace(dst, code or dst)
        return code if code is not None and "\n" not in code and not code.endswith("(") else None

    # -- the whole script ------------------------------------------------------------------------------
    def prelude(self) -> str:
        """The functions that the script carries."""
        if self.language == "broom":
            names = ", ".join(sorted(self.called))
            return f"from databroom.workflow.script import {names}" if names else ""
        return self.module.prelude(self.state)

    def imports(self) -> str:
        """What the script imports, before anything else."""
        if self.language == "broom":
            return "import datetime\nimport sys\n\nfrom databroom import Broom"
        extra = "import pandas as pd\n" if self.language == "polars" and "pickle" in self.state.data.get(
            "kinds", ()) else ""
        own_import = "import numpy as np\nimport pandas as pd" if self.language == "pandas" else (
            f"{extra}import polars as pl")
        return ("import datetime\nimport re\nimport sys\nimport unicodedata\nimport warnings\n"
                f"from typing import Any, Callable, Dict, Iterable, List, Optional, Tuple\n\n{own_import}")

    def finish(self, body: str) -> Dict[str, Any]:
        """What the template needs, once the code of the nodes is written: ``body`` with the names of the functions of
        the user, and the names that a variable cannot have."""
        prelude = self.prelude()
        known = f"{self.imports()}\n\n{prelude}"
        given = own.context(self.state, known)
        body = own.resolve(body, self.state, known)
        taken: Set[str] = {*keyword.kwlist, *dir(builtins), *own.RESERVED[self.language], "exc", "key", "item"}
        for text in (known, given["own_code"]):
            taken |= set(own.bindings(text))
        imports, prints = self.imports(), "print(" in body
        if self.language == "broom":
            used = {"sys": prints, "datetime": re.search(r"\bdatetime\b", body + given["own_code"])}
            for name in (name for name, there in used.items() if not there):
                imports = imports.replace(f"import {name}\n", "").lstrip("\n")
        return {"body": body, "taken": taken, "prelude": prelude, "imports": imports, "prints": prints, **given,
                "kinds": self.state.data.get("kinds", set())}

    def show(self, pieces: Iterable[Tuple[str, Optional[str], str, str, bool]]) -> str:
        """Say a text: ``(what is written, the code of the value after it, how it is written, its type, whether it needs
        to be put as Databroom writes it)``."""
        found, plain, values = [], [], []
        for written, code, form, _, special in pieces:
            for text in (found, plain):
                text.append(written.replace("{", "{{").replace("}", "}}"))
            if code is not None:
                form = f":{form}" if form else ""
                values.append(self.call("written", code) if special else code)
                found.append(f"{{{values[-1]}{form}}}")
                plain.append(f"{{{form}}}")
        if not values:
            return f"print({''.join(written for written, *_ in pieces)!r})"
        text = "".join(found)
        quote = next((mark for mark in ('"', "'", '"""', "'''") if mark not in text and not text.endswith(mark[0])
                      and ("\n" not in text or len(mark) == 3)), None)
        if quote is None or "\\" in text:  # what an f-string cannot have
            return f"print({''.join(plain)!r}.format({', '.join(values)}))"
        return f"print(f{quote}{text}{quote})"

    def show_rows(self, table: str, rows: int) -> str:
        return f"print({table}.head({rows}))"

    @staticmethod
    def called_as(mark: str) -> str:
        """A name as the script writes it."""
        return mark

    def result(self, title: str, table: str) -> List[str]:
        """What the script says of an output."""
        name = json.dumps(title, ensure_ascii=False)
        return [f"print({name}, {table}.shape)", f"print({table}.head())"]

    def saving(self, table: str, file: str) -> str:
        path = json.dumps(f"{file}.csv", ensure_ascii=False)
        if self.language == "broom":
            path = json.dumps(f"{file}.parquet", ensure_ascii=False)
            return f"# Broom({table}).save({path})  # also .csv, .xlsx or .json"
        return f"# {table}.write_csv({path})" if self.language == "polars" else (
            f"# {table}.to_csv({path}, index=False)")


__all__ = ["PythonTarget", "script"]
