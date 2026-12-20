# databroom/core/custom.py
"""
Your own Python functions as operations.

A function is plain Python text with one public function that receives a table
and returns a table. Its signature says everything an interface needs::

    '''Clean phone

    Keeps the digits and adds the prefix.'''
    import pandas as pd
    from databroom.custom import Column

    def clean_phone(df: pd.DataFrame, column: Column, prefix: str = "+57") -> pd.DataFrame:
        df[column] = prefix + df[column].astype(str).str.replace("[^0-9]", "", regex=True)
        return df

- the type of the table (``pd.DataFrame`` or ``pl.DataFrame``) is the engine
  the function is written for; data of the other engine is converted before and
  after it;
- the other parameters are the fields of its form. Types: :data:`Column`,
  :data:`Columns`, :data:`NewColumn`, ``str``, ``int``, ``float``, ``bool``,
  ``list[str]``, ``dict``, ``Literal[...]`` and ``Optional[...]``.

:func:`read_definition` reads all that **without running the text**, so a
function received from someone else can be shown before it is trusted.

In a pipeline, a function is a step of the ``custom_function`` operation, which
carries the text itself (``{"name", "source", "params"}``): the step gives the
same result wherever it runs, and editing a file never changes it.

**Running it needs a permission.** Such a text can do anything the user can do,
so the engine refuses to run one (:class:`CodeNotAllowedError`) unless the
caller says so: ``broom.run_pipeline(path=path, trust_code=True)``,
``databroom run --trust-code``, ``with custom.trusted():`` or, to run it
somewhere else (another process, for example), ``with custom.use_runner(f):``.
"""

from __future__ import annotations

import __future__

import ast
import builtins
import hashlib
import inspect
import re
import symtable
import sys
import textwrap
import traceback
import types
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable, Dict, Iterable, List, Mapping, Optional, Set, Tuple

from databroom.core import engine as eng
from databroom.core import registry
from databroom.core.registry import REQUIRED, OperationError, Param

#: The operation that runs a user's function.
OPERATION = "custom_function"

#: Annotations of a function's parameters (at run time, plain types).
Column = str
Columns = List[str]
NewColumn = str

MARKERS = {"Column": "column", "Columns": "columns", "NewColumn": "new_column"}
MARKER_MODULES = ("databroom.custom", "databroom.core.custom")
_PLAIN = {"str": "str", "int": "int", "float": "float", "bool": "bool", "list": "list", "dict": "mapping"}
_TYPING = {"List": "list", "Dict": "mapping", "Sequence": "list"}
_TABLES = {"pandas.DataFrame": eng.PANDAS, "pandas.core.frame.DataFrame": eng.PANDAS,
           "polars.DataFrame": eng.POLARS, "polars.dataframe.frame.DataFrame": eng.POLARS}
_SECTION = re.compile(r"^\s*(args|arguments|parameters|params|returns?|raises|par[aá]metros|argumentos|devuelve)"
                      r"\s*:?\s*$", re.IGNORECASE)


class DefinitionError(OperationError):
    """The text is not a function that can be used as an operation. ``line`` says where (1-based), if known."""

    def __init__(self, message: str, line: Optional[int] = None):
        super().__init__(message if line is None else f"{message} (line {line})")
        self.reason = message
        self.line = line


class CodeNotAllowedError(OperationError):
    """The step runs a user's own Python code and nobody allowed it."""

    def __init__(self, name: str, source: str):
        super().__init__(f"'{name}' is Python code written by a user. Review it and allow it before running it "
                         "(run_pipeline(..., trust_code=True) or --trust-code)")
        self.name = name
        self.source = source


class CustomFunctionError(OperationError):
    """The function failed. ``line`` is the line of its text (1-based), ``details`` the Python traceback."""

    def __init__(self, message: str, line: Optional[int] = None, details: str = ""):
        super().__init__(message if line is None else f"{message} (line {line})")
        self.reason = message
        self.line = line
        self.details = details


# ---------------------------------------------------------------------------
# Reading a function without running it
# ---------------------------------------------------------------------------

@dataclass
class FunctionDefinition:
    """What the text of a function says about it."""

    name: str
    title: str
    description: str
    engine: str                          # "pandas" or "polars"
    params: List[Param] = field(default_factory=list)
    line: int = 1                        # line of the "def"
    source: str = ""                     # the text, normalized (see normalize_source)

    @property
    def sha256(self) -> str:
        return digest(self.source)

    def spec(self) -> registry.OperationSpec:
        """The function as an operation (not registered), to check its parameters like any other's."""
        def unavailable(*args, **kwargs):
            raise CodeNotAllowedError(self.name, self.source)

        return registry.OperationSpec(name=self.name, func=unavailable, impl=unavailable,
                                      category="transformation", params=self.params, summary=self.title)

    def describe(self) -> Dict[str, Any]:
        """Serializable description, like the one of the other operations, plus its texts and engine."""
        return {**self.spec().describe(), "title": self.title, "description": self.description,
                "engine": self.engine, "line": self.line, "sha256": self.sha256}


def normalize_source(source: str) -> str:
    """The text as it is kept: LF line ends, no byte order mark, one line end at the end."""
    if not isinstance(source, str):
        raise DefinitionError("the function must be text")
    return source.lstrip("\ufeff").replace("\r\n", "\n").replace("\r", "\n").rstrip() + "\n"


def digest(source: str) -> str:
    """SHA-256 of the text: the same text gives the same digest whatever its line ends are."""
    return hashlib.sha256(normalize_source(source).encode("utf-8", "surrogatepass")).hexdigest()


def _parse(source: str) -> ast.Module:
    try:
        tree = ast.parse(source)
        compile(source, "<function>", "exec", dont_inherit=True)  # e.g. 'return' outside a function
        return tree
    except SyntaxError as exc:
        raise DefinitionError(f"the code has a syntax error: {exc.msg}", exc.lineno) from None
    except (ValueError, RecursionError, MemoryError) as exc:  # null bytes, nested too deep
        raise DefinitionError(f"the code cannot be read: {exc}") from None


def _imports(tree: ast.Module) -> Dict[str, str]:
    """What each imported name of the text stands for: {"pd": "pandas", "Column": "databroom.custom.Column"}."""
    names: Dict[str, str] = {}
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for item in node.names:
                names[item.asname or item.name.split(".")[0]] = item.name if item.asname else item.name.split(".")[0]
        elif isinstance(node, ast.ImportFrom):
            for item in node.names:
                if item.name == "*":
                    raise DefinitionError("import the names you use instead of '*'", node.lineno)
                names[item.asname or item.name] = f"{node.module or ''}.{item.name}"
    return names


def _full_name(node: Optional[ast.AST], imports: Mapping[str, str]) -> Optional[str]:
    """Dotted name of an annotation, with its imports resolved ("pd.DataFrame" -> "pandas.DataFrame")."""
    if isinstance(node, ast.Name):
        return imports.get(node.id, node.id)
    if isinstance(node, ast.Attribute):
        base = _full_name(node.value, imports)
        return None if base is None else f"{base}.{node.attr}"
    return None


def _annotation(node: Optional[ast.AST]) -> Optional[ast.AST]:
    """The annotation's expression; a quoted one is read too."""
    if isinstance(node, ast.Constant) and isinstance(node.value, str):
        try:
            return ast.parse(node.value, mode="eval").body
        except SyntaxError:
            return node
    return node


def _kind(node: Optional[ast.AST], imports: Mapping[str, str]) -> Optional[Dict[str, Any]]:
    """Param fields (kind, choices, nullable) of an annotation, or None when it has no form field."""
    node = _annotation(node)
    if isinstance(node, ast.Constant) and node.value is None:
        return {"nullable": True}
    if isinstance(node, ast.BinOp) and isinstance(node.op, ast.BitOr):  # X | None
        return _optional([node.left, node.right], imports)
    if isinstance(node, ast.Subscript):
        name = (_full_name(node.value, imports) or "").rsplit(".", 1)[-1]
        inner: Any = node.slice
        if type(inner).__name__ == "Index":  # Python 3.8
            inner = inner.value
        if name == "Optional":
            found = _kind(inner, imports)
            return None if found is None else {**found, "nullable": True}
        if name == "Union":
            return _optional(list(inner.elts), imports) if isinstance(inner, ast.Tuple) else None
        if name == "Literal":
            try:
                choices = [ast.literal_eval(item) for item in (inner.elts if isinstance(inner, ast.Tuple) else [inner])]
            except ValueError:
                return None
            found = {"kind": "choice", "choices": tuple(c for c in choices if c is not None)}
            return {**found, "nullable": True} if None in choices else found
        return _kind(node.value, imports)  # list[str], Dict[str, int]
    full = _full_name(node, imports)
    if full is None:
        return None
    module, _, name = full.rpartition(".")
    if name in MARKERS and module in MARKER_MODULES:
        return {"kind": MARKERS[name]}
    if not module and name in _PLAIN:
        return {"kind": _PLAIN[name]}
    if module in ("typing", "collections.abc") and name in _TYPING:
        return {"kind": _TYPING[name]}
    return None


def _optional(sides: List[ast.AST], imports: Mapping[str, str]) -> Optional[Dict[str, Any]]:
    """A union is only a field when it is one type or None."""
    found = [_kind(side, imports) for side in sides]
    if len(found) != 2 or None in found or {"nullable": True} not in found:
        return None
    return {**found[0], **found[1], "nullable": True}  # type: ignore[dict-item]


_FIELD_TYPES = "Column, Columns, NewColumn, str, int, float, bool, list[str], dict or Literal[...]"


def _read_param(arg: ast.arg, default: Optional[ast.AST], imports: Mapping[str, str],
                helps: Mapping[str, str]) -> Param:
    value: Any = REQUIRED
    if default is not None:
        try:
            value = ast.literal_eval(default)
        except ValueError:
            raise DefinitionError(f"the default value of '{arg.arg}' must be a plain value (text, number, list...)",
                                  default.lineno) from None
        value = registry._to_plain(value)
    if arg.annotation is not None:
        found = _kind(arg.annotation, imports)
        if found is None or "kind" not in found:
            raise DefinitionError(f"the type of '{arg.arg}' has no form field: use {_FIELD_TYPES}", arg.lineno)
    else:
        kind = {bool: "bool", int: "int", float: "float", str: "str", list: "list", dict: "mapping"}.get(type(value))
        if kind is None:
            raise DefinitionError(f"add a type to the parameter '{arg.arg}': {_FIELD_TYPES}", arg.lineno)
        found = {"kind": kind}
    param = Param(arg.arg, default=value, help=helps.get(arg.arg, ""), **found)
    if value is not REQUIRED and value is not None:
        try:
            param.default = registry._normalize_kind(param, value, None, None)
            registry._ensure_serializable(arg.arg, {arg.arg: value})
        except (ValueError, TypeError) as exc:
            raise DefinitionError(f"the default value of '{arg.arg}' does not fit its type: {exc}",
                                  arg.lineno) from None
    return param


def _texts(tree: ast.Module, func: ast.FunctionDef) -> Tuple[str, str, Dict[str, str]]:
    """(title, description, help of each parameter) from the docstrings of the text and of the function."""
    names = {a.arg for a in func.args.args + func.args.kwonlyargs}
    helps: Dict[str, str] = {}
    texts = []
    for doc in (ast.get_docstring(tree), ast.get_docstring(func)):
        lines, skipping = [], False
        for line in (doc or "").split("\n"):
            found = re.match(r"^\s*(?::param\s+)?(\w+)\s*(?:\([^)]*\))?\s*:\s*(\S.*)$", line)
            if found and found.group(1) in names:
                helps.setdefault(found.group(1), found.group(2).strip())
                continue
            skipping = skipping or bool(_SECTION.match(line))
            if not skipping:
                lines.append(line)
        texts.append("\n".join(lines).strip())
    title, _, description = (texts[0] or texts[1]).partition("\n")
    if texts[0] and not description.strip():
        description = texts[1]
    title = title.strip().rstrip(".") or func.name.replace("_", " ").strip().capitalize()
    return title, re.sub(r"\n{3,}", "\n\n", description.strip()), helps


def read_definition(source: str, name: Optional[str] = None) -> FunctionDefinition:
    """
    Read the function a text defines, without running it.

    Args:
        source: the text (a whole ``.py`` file: imports, helpers, the function).
        name: the function to read. Without it the text must have exactly one
            function whose name does not start with ``_``.

    Raises:
        DefinitionError: it is not valid Python or not usable as an operation;
            ``line`` says where.
    """
    source = normalize_source(source)
    tree = _parse(source)
    functions = [node for node in tree.body if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))]
    if name is not None:
        found = [node for node in functions if node.name == name]
        if not found:
            raise DefinitionError(f"the code has no function called '{name}'")
        func = found[-1]
    else:
        public = [node for node in functions if not node.name.startswith("_")]
        if not public:
            raise DefinitionError("write one function that receives the table and returns it: "
                                  "def my_operation(df: pd.DataFrame) -> pd.DataFrame")
        if len(public) > 1:
            raise DefinitionError("there must be only one operation per file; start the names of the helper "
                                  f"functions with '_' ({', '.join(node.name for node in public)})", public[1].lineno)
        func = public[0]
    if isinstance(func, ast.AsyncFunctionDef):
        raise DefinitionError("the function cannot be 'async'", func.lineno)

    imports = _imports(tree)
    spec = func.args
    if spec.vararg or spec.kwarg:
        raise DefinitionError("the function cannot use *args or **kwargs: write its parameters", func.lineno)
    positional = [*spec.posonlyargs, *spec.args]
    if not positional:
        raise DefinitionError("the function's first parameter must be the table: df: pd.DataFrame", func.lineno)
    if len(spec.posonlyargs) > 1:
        raise DefinitionError("only the table can be a positional-only parameter", func.lineno)
    table = positional[0]
    engine = _TABLES.get(_full_name(_annotation(table.annotation), imports) or "")
    if engine is None:
        raise DefinitionError(f"say which engine the function is written for: '{table.arg}: pd.DataFrame' (pandas) "
                              f"or '{table.arg}: pl.DataFrame' (polars), with its import", table.lineno)

    title, description, helps = _texts(tree, func)
    defaults: List[Optional[ast.AST]] = [None] * (len(positional) - len(spec.defaults)) + list(spec.defaults)
    params = [_read_param(arg, default, imports, helps) for arg, default in zip(positional[1:], defaults[1:])]
    params += [_read_param(arg, default, imports, helps) for arg, default in zip(spec.kwonlyargs, spec.kw_defaults)]
    return FunctionDefinition(name=func.name, title=title, description=description, engine=engine, params=params,
                              line=func.lineno, source=source)


# ---------------------------------------------------------------------------
# Running it
# ---------------------------------------------------------------------------

def _failure(exc: BaseException, filename: str) -> CustomFunctionError:
    """The error of the user's code: the last line of its text that ran, and the traceback from there on."""
    frames = traceback.extract_tb(exc.__traceback__)
    own = [i for i, frame in enumerate(frames) if frame.filename == filename]
    line = frames[own[-1]].lineno if own else None
    if isinstance(exc, ModuleNotFoundError) and exc.name:
        message = f"the package '{exc.name.split('.')[0]}' is not installed in the Python that runs Databroom"
    elif isinstance(exc, SystemExit):
        message = "the function tried to close the program"
    else:
        text = str(exc).strip()
        message = text if not own and isinstance(exc, ValueError) else \
            f"{type(exc).__name__}: {text}" if text else type(exc).__name__
    shown = traceback.format_list(frames[own[0]:]) if own else []
    details = "".join(shown + traceback.format_exception_only(type(exc), exc))
    return CustomFunctionError(message, line, details.replace(f'File "{filename}", line', "Line"))


def _converted(df, engine: str):
    """``df`` in ``engine``, as a copy of its own: the function may change the table it receives."""
    if eng.detect_backend(df) == engine:
        return eng.copy_df(df)
    try:
        return eng.to_pandas(df).copy() if engine == eng.PANDAS else eng.to_polars(df)
    except Exception as exc:  # e.g. a column that mixes numbers and text
        raise CustomFunctionError(f"the data could not be converted to {engine}: {exc}") from exc


def run_function(df, source: str, params: Optional[Mapping[str, Any]] = None, name: Optional[str] = None):
    """
    Run a function's text here and now on ``df`` and return the table it gives, in the engine of ``df``.

    **This runs the text**: call it only with code the user wrote or allowed.
    ``df`` is never changed. The text runs in a new namespace each time.

    Raises:
        DefinitionError: the text is not a usable function.
        OperationError: a parameter is not valid.
        CustomFunctionError: the function failed or did not return a table.
    """
    from databroom.core.backends.pandas.custom import own_pandas_table
    from databroom.core.backends.polars.custom import own_polars_table

    eng.ensure_dataframe(df)
    definition = read_definition(source, name)
    values = definition.spec().normalize(df, (), dict(params or {}))
    data_engine = eng.detect_backend(df)
    table = _converted(df, definition.engine)
    before = table.iloc[:0].copy() if definition.engine == eng.PANDAS else table  # its columns and index

    key = f"_databroom_own_{definition.sha256[:16]}"
    filename = f"<{definition.name}>"
    module = types.ModuleType(key)
    previous = sys.modules.get(key)
    sys.modules[key] = module  # dataclasses look their module up
    try:
        exec(compile(definition.source, filename, "exec", dont_inherit=True), module.__dict__)
        result = module.__dict__[definition.name](table, **values)
        result = own_pandas_table(result, before) if definition.engine == eng.PANDAS else own_polars_table(result)
    except (Exception, SystemExit) as exc:
        raise _failure(exc, filename) from exc
    finally:
        if previous is None:
            sys.modules.pop(key, None)
        else:
            sys.modules[key] = previous
    try:
        return eng.convert(result, data_engine)
    except Exception as exc:
        raise CustomFunctionError(f"the result could not be converted to {data_engine}: {exc}") from exc


def load_function(source: str, name: Optional[str] = None) -> Callable:
    """
    The function object a text defines. It remembers its text, so ``broom.apply_function`` can save it.

    **This runs the text** (its imports and what it has outside the function).
    """
    definition = read_definition(source, name)
    namespace: Dict[str, Any] = {"__name__": f"_databroom_own_{definition.sha256[:16]}"}
    exec(compile(definition.source, f"<{definition.name}>", "exec", dont_inherit=True), namespace)
    func = namespace[definition.name]
    func.__databroom_source__ = definition.source
    return func


def same_table(a, b) -> bool:
    """Whether two results are the same table (columns, types and values)."""
    if eng.detect_backend(a) != eng.detect_backend(b) or eng.shape(a) != eng.shape(b):
        return False
    return list(a.columns) == list(b.columns) and [str(t) for t in a.dtypes] == [str(t) for t in b.dtypes] \
        and bool(a.equals(b))


# ---------------------------------------------------------------------------
# Permission
# ---------------------------------------------------------------------------

#: ``runner(df, source, params, name)`` -> the table, in the engine of ``df``.
Runner = Callable[[Any, str, Dict[str, Any], str], Any]

_runner: ContextVar[Optional[Runner]] = ContextVar("databroom_code_runner", default=None)


@contextmanager
def use_runner(runner: Runner):
    """
    Allow the users' functions of this block, run by ``runner``.

    An interface gives its own runner to ask the user first, or to run them in
    another process with a time limit. It receives the data, the text, the
    checked parameters and the function's name, and returns the table; it must
    raise (:class:`CodeNotAllowedError`, for example) instead of running a text
    nobody allowed. It applies to the current thread only.
    """
    token = _runner.set(runner)
    try:
        yield
    finally:
        _runner.reset(token)


def trusted():
    """Allow the users' functions of this block and run them in this process."""
    return use_runner(run_function)


def allowed() -> bool:
    """Whether the users' functions can run now (some runner is in use)."""
    return _runner.get() is not None


def execute(df, name: str, source: str, params: Optional[Mapping[str, Any]] = None):
    """Run a function with the runner in use (what the ``custom_function`` operation does)."""
    runner = _runner.get()
    if runner is None:
        raise CodeNotAllowedError(name, source)
    result = runner(df, source, dict(params or {}), name)
    eng.ensure_dataframe(result)
    return eng.convert(result, eng.detect_backend(df))


def code_in_steps(steps: Iterable[Mapping[str, Any]]) -> List[Dict[str, Any]]:
    """
    The users' functions that a list of steps would run, each text once:
    ``[{"name", "source", "sha256", "steps": [positions]}]`` (0-based). Use it
    to show them before allowing them. Nothing runs.
    """
    found: Dict[str, Dict[str, Any]] = {}
    for index, step in enumerate(steps or []):
        if not isinstance(step, Mapping) or step.get("function") != OPERATION:
            continue
        args = dict(zip(("name", "source", "params"), step.get("args") or []))
        args.update(step.get("kwargs") or {})
        source = args.get("source")
        if not isinstance(source, str):
            continue
        key = digest(source)
        entry = found.setdefault(key, {"name": str(args.get("name") or ""), "source": normalize_source(source),
                                       "sha256": key, "steps": []})
        entry["steps"].append(index)
    return list(found.values())


def prepare_step(df, params: Dict[str, Any]) -> Dict[str, Any]:
    """Check a ``custom_function`` step against the function's signature, before running anything."""
    definition = read_definition(params["source"], params["name"])
    values = definition.spec().normalize(df, (), dict(params.get("params") or {}))
    return {"name": definition.name, "source": definition.source, "params": values}


# ---------------------------------------------------------------------------
# The text of a function that is already defined
# ---------------------------------------------------------------------------

def source_of(func: Callable) -> str:
    """
    The text of a function object, complete: with the imports, constants and
    helper functions of its module that it uses.

    Raises:
        DefinitionError: the text is not available or would not be complete by
            itself (a lambda, a function inside another that uses its
            variables, an object that has no text).
    """
    text = getattr(func, "__databroom_source__", None)
    if isinstance(text, str):
        return text
    if not inspect.isfunction(func) or func.__name__ == "<lambda>":
        raise DefinitionError("expected a function defined with 'def'")
    imports: Dict[str, str] = {}
    constants: Dict[str, str] = {}
    functions: Dict[str, str] = {}
    _collect(func, imports, constants, functions)
    blocks = ["\n".join(sorted(imports.values())), "\n".join(constants.values()), *functions.values()]
    return normalize_source("\n\n\n".join(block for block in blocks if block))


def _collect(func: Callable, imports: Dict[str, str], constants: Dict[str, str], functions: Dict[str, str]) -> None:
    if func.__closure__:
        raise DefinitionError(f"'{func.__name__}' uses variables of the function that contains it: define it at the "
                              "top level of the file")
    try:
        text = textwrap.dedent(inspect.getsource(func)).rstrip()
        ast.parse(text)
    except (OSError, TypeError, SyntaxError):
        raise DefinitionError(f"the text of '{func.__name__}' is not available: give it as text or as a .py "
                              "file") from None
    functions[func.__name__] = ""  # reserved: it may call itself
    if func.__code__.co_flags & __future__.annotations.compiler_flag:
        imports["annotations"] = "from __future__ import annotations"
    for name in sorted(_outside_names(symtable.symtable(text, func.__name__, "exec"))):
        if name not in func.__globals__ or name in imports or name in constants or name in functions:
            continue
        value = func.__globals__[name]
        if name in MARKERS and value in (Column, Columns):
            imports[name] = f"from {MARKER_MODULES[0]} import {name}"
        elif inspect.ismodule(value):
            imports[name] = f"import {value.__name__}" + ("" if value.__name__ == name else f" as {name}")
        elif inspect.isfunction(value) and value.__module__ == func.__module__:
            _collect(value, imports, constants, functions)
        elif getattr(value, "__module__", None) not in (None, func.__module__):
            original = getattr(value, "__qualname__", None) or getattr(value, "_name", None) or name
            imports[name] = f"from {value.__module__} import {original}" + \
                            ("" if original == name else f" as {name}")
        elif _is_plain(value):
            constants[name] = f"{name} = {value!r}"
        elif getattr(builtins, name, None) is not value:
            raise DefinitionError(f"'{func.__name__}' uses '{name}', which cannot be saved with it: define it "
                                  "inside the function or give the function as a .py file")
    functions.pop(func.__name__)
    functions[func.__name__] = text  # after what it uses


def _outside_names(table: symtable.SymbolTable) -> Set[str]:
    """The names a text takes from outside: the ones of its module and the built-in ones."""
    top = table.get_type() == "module"
    names = {item.get_name() for item in table.get_symbols()
             if (item.is_referenced() if top else item.is_global())}
    return names.union(*(_outside_names(child) for child in table.get_children()))


def _is_plain(value: Any) -> bool:
    try:
        return bool(ast.literal_eval(repr(value)) == value)
    except (ValueError, SyntaxError):
        return False


def as_source(function: Any) -> Tuple[str, Optional[str]]:
    """(text, name) of a function given as an object, as the path of a ``.py`` file or as text."""
    if callable(function):
        return source_of(function), function.__name__
    if isinstance(function, Path) or (isinstance(function, str) and "\n" not in function
                                      and function.lower().endswith(".py")):
        try:
            return normalize_source(Path(function).read_text(encoding="utf-8-sig")), None
        except (OSError, UnicodeDecodeError) as exc:
            raise DefinitionError(f"the file {function} cannot be read: {exc}") from None
    return normalize_source(function), None


__all__ = [
    "OPERATION", "Column", "Columns", "NewColumn", "FunctionDefinition", "DefinitionError", "CodeNotAllowedError",
    "CustomFunctionError", "read_definition", "run_function", "load_function", "same_table", "use_runner", "trusted",
    "allowed", "code_in_steps", "digest", "normalize_source", "source_of", "as_source",
]
