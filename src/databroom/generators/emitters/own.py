# databroom/generators/emitters/own.py
"""
The users' own functions in the generated Python scripts.

The script carries the text of each function. Its names could clash with the
ones the script already uses (a helper called ``df``, two versions of the same
function): such a text goes in a namespace of its own, so every function finds
exactly what it found when the engine ran it.

While the steps are written, a function is called by a placeholder; the names
are decided once all of them are known (:func:`resolve`).
"""

import ast
import re
from typing import Any, Dict, List, Optional, Tuple

from databroom.core import custom
from databroom.core.backends.pandas.custom import own_pandas_table
from databroom.core.backends.polars.custom import own_polars_table
from databroom.generators.emitters import EmitState, Step, Unsupported

SRC, DST = "$SRC", "$DST"
_PLACEHOLDER = "_databroom_own_{}_"

#: Names every script of a target already uses: name -> what it imports (None: something of the script's own).
#: The steps' temporary names are here too.
_TEMPORARY = ("_both", "_d", "_f", "_names", "_other", "_own", "_parts", "_sub", "_t")
_COMMON = {"re": "re", "sys": "sys", "unicodedata": "unicodedata", "read_data": None, "missing_integers_as_float": None,
           "df": None, "df_original": None,
           "df_cleaned": None, "datasets": None, **{name: f"typing.{name}" for name in
                                                    ("Any", "Dict", "Iterable", "List", "Optional", "Tuple")},
           **{name: None for name in _TEMPORARY}}
RESERVED: Dict[str, Dict[str, Optional[str]]] = {
    "pandas": {**_COMMON, "np": "numpy", "pd": "pandas", "warnings": "warnings"},
    "polars": {**_COMMON, "datetime": "datetime", "pl": "polars"},
    "broom": {"sys": "sys", "Broom": "databroom.Broom", "df": None, "original_shape": None, "df_cleaned": None,
              "custom": None},
}


class _Bindings(ast.NodeVisitor):
    """The names a text defines at its top level: {name: what it imports, or None}."""

    def __init__(self):
        self.names: Dict[str, Optional[str]] = {}

    def visit_FunctionDef(self, node):
        self.names[node.name] = None

    visit_AsyncFunctionDef = visit_ClassDef = visit_FunctionDef

    def visit_Import(self, node):
        for item in node.names:
            self.names[item.asname or item.name.split(".")[0]] = item.name

    def visit_ImportFrom(self, node):
        for item in node.names:
            self.names[item.asname or item.name] = f"{node.module or ''}.{item.name}"

    def visit_Name(self, node):
        if not isinstance(node.ctx, ast.Load):
            self.names[node.id] = None

    def _skip(self, node):  # they have names of their own
        pass

    visit_Lambda = visit_ListComp = visit_SetComp = visit_DictComp = visit_GeneratorExp = _skip


def bindings(text: str) -> Dict[str, Optional[str]]:
    visitor = _Bindings()
    visitor.visit(ast.parse(text))
    return visitor.names


def _script_text(source: str, language: str) -> Tuple[str, bool]:
    """(the function's text without what a script cannot or need not have, whether it wants the annotations of
    ``from __future__``). In plain scripts the types of ``databroom.custom`` become plain types, so they do not
    need databroom."""
    lines = source.rstrip("\n").split("\n")
    future = False
    for node in reversed(ast.parse(source).body):
        if not isinstance(node, ast.ImportFrom):
            continue
        shared = ";" in "\n".join(lines[node.lineno - 1:node.end_lineno])
        if node.module == "__future__" and not shared:
            future = future or any(item.name == "annotations" for item in node.names)
            lines[node.lineno - 1:node.end_lineno] = []
        elif language != "broom" and node.module in custom.MARKER_MODULES and not shared \
                and all(item.name in custom.MARKERS for item in node.names):
            lines[node.lineno - 1:node.end_lineno] = [
                f"{item.asname or item.name} = {'list' if item.name == 'Columns' else 'str'}" for item in node.names]
    return "\n".join(lines).strip("\n"), future


def _literal(text: str) -> str:
    """The text as a Python literal that can be read."""
    if "'''" not in text and "\r" not in text:
        return f"r'''\n{text}\n'''"
    escaped = text.replace("\\", "\\\\").replace("'''", "\\'\\'\\'").replace("\r", "\\r")
    return f"'''\n{escaped}\n'''"


def _is_simple(source: str) -> bool:
    """The Databroom API can read such a function back from the script: only imports, functions and constants."""
    for node in ast.parse(source).body:
        if isinstance(node, ast.ImportFrom) and node.module in custom.MARKER_MODULES \
                and any(item.asname not in (None, item.name) for item in node.names):
            return False  # Column with another name is just 'str' for who reads it back
        if isinstance(node, (ast.Import, ast.ImportFrom, ast.FunctionDef)):
            continue
        if isinstance(node, ast.Expr) and isinstance(node.value, ast.Constant):
            continue
        value = node.value if isinstance(node, (ast.Assign, ast.AnnAssign)) else None
        try:
            ast.literal_eval(value)  # type: ignore[arg-type]
        except (ValueError, TypeError):
            return False
    return True


def use(state: EmitState, step: Step) -> Tuple[custom.FunctionDefinition, str]:
    """The function of a step and the placeholder that calls it (each text goes once in the script)."""
    try:
        definition = custom.read_definition(step.params["source"], step.params["name"])
    except custom.DefinitionError as exc:
        raise Unsupported(str(exc)) from None
    used = state.data.setdefault("own", [])
    key = (definition.sha256, definition.name)
    if key not in [item[0] for item in used]:
        used.append((key, definition))
    return definition, _PLACEHOLDER.format([item[0] for item in used].index(key))


def arguments(step: Step) -> str:
    return "".join(f", {name}={value!r}" for name, value in (step.params.get("params") or {}).items())


def call_lines(step: Step, state: EmitState, engine: str, inline) -> List[str]:
    """Lines of a step in a pandas or polars script, with the conversion when the function is written for the
    other engine."""
    definition, call = use(state, step)
    args = arguments(step)
    if definition.engine == "pandas":
        inline(state, own_pandas_table)
        if engine == "pandas":
            return [f"{DST} = own_pandas_table({call}({SRC}.copy(){args}), {SRC})"]
        return [f"_own = {SRC}.to_pandas()",
                f"{DST} = pl.from_pandas(own_pandas_table({call}(_own.copy(){args}), _own))"]
    inline(state, own_polars_table)
    if engine == "polars":
        return [f"{DST} = own_polars_table({call}({SRC}{args}))"]
    return [f"{DST} = own_polars_table({call}(pl.from_pandas({SRC}){args})).to_pandas()"]


def unavailable(language: str):
    """Handler of the languages that cannot run Python."""
    def handler(step: Step, state: EmitState):
        raise Unsupported(f"'{step.params['name']}' is a user's own Python function, which {language} cannot run")
    return handler


def _plan(state: EmitState, prelude: str) -> List[Tuple[custom.FunctionDefinition, str, str, bool]]:
    """For each function: (definition, text in the script, name it is called by, whether it has its own
    namespace)."""
    taken: Dict[str, Optional[str]] = dict(RESERVED[state.language])
    taken.update(bindings(prelude) if prelude else {})
    if state.language != "broom" and any(d.engine != state.language for _, d in state.data.get("own", [])):
        taken.update({"pd": "pandas"} if state.language == "polars" else {"pl": "polars"})
    plan = []
    for _, definition in state.data.get("own", []):
        text, _ = _script_text(definition.source, state.language)
        names = bindings(text)
        apart = any(name in taken and (what is None or taken[name] != what) and not _same_type(name, what, text, taken)
                    for name, what in names.items())
        apart = apart or (state.language == "broom" and not _is_simple(definition.source))
        name = definition.name
        if apart:
            number = 2
            while name in taken:
                name, number = f"{definition.name}_{number}", number + 1
            taken[name] = None
        else:
            taken.update({key: what or _type_alias(key, text) for key, what in names.items()})
        plan.append((definition, text, name, apart))
    return plan


def _type_alias(name: str, text: str) -> Optional[str]:
    """``Column = str`` (what the types of databroom.custom became) is the same thing in every function."""
    found = re.search(rf"^{re.escape(name)} = (str|list)$", text, re.MULTILINE)
    return f"{name} = {found.group(1)}" if found else None


def _same_type(name: str, what: Optional[str], text: str, taken: Dict[str, Optional[str]]) -> bool:
    return what is None and taken[name] is not None and taken[name] == _type_alias(name, text)


def resolve(code: str, state: EmitState, prelude: str = "") -> str:
    """The steps' code with the final name of each function."""
    for index, (_, _, name, _) in enumerate(_plan(state, prelude) if state.data.get("own") else []):
        code = code.replace(_PLACEHOLDER.format(index), name)
    return code


def context(state: EmitState, prelude: str = "") -> Dict[str, Any]:
    """Template variables: ``own_code`` (the functions' text) and ``future`` (the script needs postponed
    annotations)."""
    if not state.data.get("own"):
        return {"own_code": "", "future": False}
    blocks, future = [], False
    others = sorted({d.engine for _, d in state.data["own"]} - {state.language, "broom"})
    if state.language != "broom":
        for engine in others:
            blocks.append(f"# A function written for {engine}: the table is converted before and after it.\n"
                          f"# Also needed: pip install {engine} pyarrow\n"
                          f"import {'pandas as pd' if engine == 'pandas' else 'polars as pl'}")
    for definition, text, name, apart in _plan(state, prelude):
        if not apart:
            future = future or _script_text(definition.source, state.language)[1]
            blocks.append(text)
        elif state.language == "broom":
            blocks.append(f"{name} = custom.load_function({_literal(definition.source.strip(chr(10)))}, "
                          f"{definition.name!r})")
        else:
            space = f"_{name}_code"
            postponed = _script_text(definition.source, state.language)[1]
            header = "from __future__ import annotations\n" if postponed else ""
            blocks.append(f"# {definition.name}: some of its names are already used in this script, so it has its own "
                          f"namespace\n{space} = {{'__name__': {definition.name!r}}}\n"
                          f"exec({_literal(header + text)}, {space})\n{name} = {space}[{definition.name!r}]")
    if state.language == "broom" and any(apart for *_, apart in _plan(state, prelude)):
        blocks.insert(0, "from databroom.core import custom")
    return {"own_code": "\n\n\n".join(blocks), "future": future}
