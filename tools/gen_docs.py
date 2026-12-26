"""Regenerate docs/operations.md, the final matrix of docs/coverage.md and the reference of docs/public-api.md
from the code.

Usage: python tools/gen_docs.py [--check]
    --check  write nothing; exit 1 when one of them is out of date (CI)
"""

import importlib
import inspect
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "src"))
sys.path.insert(1, str(ROOT))

from databroom.core import catalog, registry  # noqa: E402
from databroom.core.expr.functions import FUNCTIONS, PARSER_FUNCTIONS  # noqa: E402
from databroom.core.expr.parser import DSL_OPERATORS  # noqa: E402
from databroom.core.ops.aggregation import AGG_FUNCS  # noqa: E402
from databroom.core.ops.time_series import WINDOW_FUNCS  # noqa: E402
from databroom.core.ops.validation import CHECK_TYPES  # noqa: E402
from tests.public_surface import MODULES, literal, signature  # noqa: E402

MATRIX_START = "<!-- matrix:start -->"
MATRIX_END = "<!-- matrix:end -->"
REFERENCE_START = "<!-- reference:start -->"
REFERENCE_END = "<!-- reference:end -->"
# Modules whose docstring does not say what they are for
PACKAGE_TEXT = {
    "databroom": "The entry points: `Broom`, `CodeGenerator`, the catalog and Parquet conversion.",
    "databroom.core": "The engine's entry points (`Broom` and `convert_to_parquet` are also in `databroom`).",
    "databroom.generators": "`CodeGenerator` (see `databroom.generators.base`).",
}


# Modules that may still change in any version (docs/compatibility.md)
PROVISIONAL = ("databroom.validation",)


def _cell(text):
    return str(text).replace("|", "\\|").replace("\n", " ")


def operations_md() -> str:
    out = ["# Operations reference", "",
           "Generated with `python tools/gen_docs.py` from the operation registry",
           "(`src/databroom/core/registry.py`). Every operation is available in the API",
           "(`broom.<operation>(...)` or `broom.apply(\"<operation>\", ...)`), in the CLI",
           "(`databroom clean data.csv --step '<operation>={...}'`), in Databroom GUI",
           "and in JSON pipelines (`{\"function\": ..., \"kwargs\": {...}}`).", "",
           "- **base**: operation with its own pandas and polars implementation.",
           "- **preset**: predefined configuration that expands into base operations",
           "  (same execution and same generated code as those operations).",
           "- **original**: operations from earlier versions (identifiers and parameters unchanged).",
           "- Parameters marked `*` are required. `output` (when present) stores the result as a",
           "  named dataset and leaves the current data unchanged.", ""]
    out += ["## Index", ""]
    for cat, specs in registry.by_category().items():
        names = ", ".join(f"[`{s.name}`](#{s.name})" for s in specs)
        out.append(f"- **{registry.CATEGORIES[cat]}**: {names}")
    out.append("")
    for cat, specs in registry.by_category().items():
        out += [f"## {registry.CATEGORIES[cat]}", ""]
        for spec in specs:
            kind = "preset" if spec.is_preset else ("original" if spec.legacy else "base")
            out += [f"### {spec.name}", "", f"*{kind} · {spec.kind}*" + (" · order-sensitive" if spec.order_sensitive
                                                                          else ""), "", spec.summary, ""]
            if spec.params:
                out += ["| Parameter | Kind | Default | Description |", "|---|---|---|---|"]
                for p in spec.params:
                    default = "—" if p.required else f"`{json.dumps(p.default, ensure_ascii=False)}`"
                    kind_text = p.kind + (f" ({', '.join(map(str, p.choices))})" if p.choices else "")
                    out.append(f"| `{p.name}`{'*' if p.required else ''} | {_cell(kind_text)} | {_cell(default)} "
                               f"| {_cell(p.help)} |")
                out.append("")
            if spec.is_preset:
                filled = {**spec.defaults(), **(spec.example or {})}
                try:
                    steps = registry.expand_fully(spec.name, filled)
                    out.append("Expands into: " + ", ".join(f"`{op}`" for op, _ in steps) + ".")
                    out.append("")
                except Exception:  # pragma: no cover - examples need columns at run time
                    pass
            if spec.example:
                example = json.dumps(spec.example, ensure_ascii=False)
                args = ", ".join(f"{k}={v!r}" for k, v in spec.example.items())
                out += ["```python", f"broom.{spec.name}({args})", "```", "",
                        "```bash", f"databroom clean data.csv --step '{spec.name}={example}' -o out.csv",
                        "```", ""]
    out += ["## Expression language", "",
            "Used by `filter_rows`, `derive`, `case_when`, `flag`, the `validate` rules and the presets.",
            "It is parsed against a syntax whitelist (no `eval`/`exec`): operators `+ - * / // % **`,",
            "comparisons, `and` / `or` / `not` (also `&`, `|`, `~`), `x in [..]`, `a if c else b`,",
            "columns by name, in backticks (`` `Total amount` ``) or with `col(\"...\")`.", "",
            "Semantics shared by every engine and language: a comparison with a missing value is false;",
            "division by zero gives missing (`zero_division=\"null\"`), infinity (`\"inf\"`) or an error",
            "(`\"error\"`); `%` takes the sign of the divisor; `round` rounds half to even on `x * 10**n`;",
            "`*` multiplies numbers only (text is not repeated: convert the column with `cast_types` first).", "",
            "| Function | Arguments | Description |", "|---|---|---|"]
    for name, (lo, hi, _, desc) in sorted(FUNCTIONS.items()):
        args = f"{lo}" if lo == hi else (f"{lo}+" if hi is None else f"{lo}-{hi}")
        out.append(f"| `{name}` | {args} | {_cell(desc)} |")
    for name, desc in PARSER_FUNCTIONS.items():
        out.append(f"| `{name}` | 1 | {_cell(desc)} |")
    out += ["", "**Condition DSL** (JSON, handy in the GUI and in pipelines): "
            "`{\"column\": c, \"op\": op, \"value\": v}`, `{\"column\": c, \"op\": op, \"value_column\": c2}`, "
            "`{\"all\": [...]}`, `{\"any\": [...]}`, `{\"not\": ...}`, `{\"expr\": \"...\"}`; a list means `all`. "
            "Operators: " + ", ".join(f"`{o}`" for o in DSL_OPERATORS) + ".", "",
            "## Accepted values", "",
            "- Aggregations (`aggregate`): " + ", ".join(f"`{f}`" for f in AGG_FUNCS) + ".",
            "- Window functions (`window`): " + ", ".join(f"`{f}`" for f in WINDOW_FUNCS) + ".",
            "- Validation rules (`validate`): " + ", ".join(f"`{c}`" for c in CHECK_TYPES) + ". Every rule accepts "
            "`name` and `max_failed_pct` (tolerated percentage of failures).", ""]
    return "\n".join(out)


def matrix_md() -> str:
    rows = catalog.coverage()
    out = [MATRIX_START, "",
           "Generated with `python tools/gen_docs.py` (runs every catalog example on pandas and polars and",
           "generates its code in every language). `ok`: runs / translates; `n/a`: input-output (API, CLI, GUI).", "",
           "| # | Category | Item | Status | Resolved by | pandas | polars | Broom | pandas (code) "
           "| polars (code) | R | SQL Server |",
           "|---|---|---|---|---|---|---|---|---|---|---|---|"]
    for r in rows:
        status = {"direct": "D", "preset": "D (preset)", "composition": "C", "io": "D"}[r["resolution"]]

        def mark(v):
            return "ok" if v == "ok" else ("n/a" if str(v).startswith("n/a") else "limited")
        out.append(f"| {r['number']} | {r['category']} | {r['name']} | {status} | {_cell(r['operations'])} | "
                   + " | ".join(mark(r[k]) for k in ("pandas_engine", "polars_engine", "python", "pandas", "polars",
                                                      "r", "sql")) + " |")
    out += ["", MATRIX_END]
    return "\n".join(out)


def _summary(obj) -> str:
    """First paragraph of the docstring, on one line."""
    doc = inspect.getdoc(obj) or ""
    text = " ".join(doc.split("\n\n")[0].split())
    return text[:-1] if text.endswith("::") else text


def _call(obj) -> str:
    """Signature without ``self`` / ``cls`` and without annotations (their text changes between Python versions)."""
    text = signature(obj) or "(...)"
    for first in ("self", "cls"):
        if text == f"({first})":
            return "()"
        if text.startswith(f"({first}, "):
            return "(" + text[len(first) + 3:]
    return text


def _with(text: str, summary: str) -> str:
    return f"{text}: {summary}" if summary else text


def _class_entry(name: str, cls) -> list:
    bases = [b for b in cls.__mro__[1:] if b is not object]
    if issubclass(cls, Warning):
        head = f"- warning `{name}` ({bases[0].__name__})"
    elif issubclass(cls, BaseException):
        head = f"- exception `{name}` ({bases[0].__name__})"
    else:
        init = vars(cls).get("__init__")
        head = f"- class `{name}{_call(init) if init else ''}`"
    lines = [_with(head, _summary(cls))]
    operations = set(registry.names())
    members = []
    for klass in reversed(cls.__mro__):
        if not klass.__module__.startswith("databroom"):
            continue
        for member, value in vars(klass).items():
            if member.startswith("_") or member in operations or member in members:
                continue
            if isinstance(value, (staticmethod, classmethod)):
                members.append(member)
                lines.append(_with(f"  - `{name}.{member}{_call(value.__func__)}`", _summary(value.__func__)))
            elif isinstance(value, property):
                members.append(member)
                lines.append(_with(f"  - `{name}.{member}` (property)", _summary(value)))
            elif inspect.isfunction(value):
                members.append(member)
                lines.append(_with(f"  - `{name}.{member}{_call(value)}`", _summary(value)))
    if any(hasattr(cls, op) for op in operations):
        lines.append(f"  - one method per operation, `{name}.<operation>(...)`: see [operations.md](operations.md)")
    return lines


# What constants whose value the reference does not show hold
CONSTANT_TEXT = {
    "GUIDES": "operation id -> its `Guide`",
    "GUIDES_LIST": "every `Guide`, in the order of the catalog",
}


def _entry(name: str, obj, seen: dict) -> list:
    own = (inspect.isclass(obj) or inspect.isfunction(obj)) and obj.__module__.startswith("databroom")
    if own and id(obj) in seen:
        return [f"- `{name}`: the same as `{seen[id(obj)]}`"]
    if inspect.isclass(obj):
        if obj.__module__.startswith("databroom"):
            return _class_entry(name, obj)
        return [f"- `{name}`: alias of `{obj.__qualname__}`"]
    if inspect.isfunction(obj):
        return [_with(f"- `{name}{_call(obj)}`", _summary(obj))]
    if type(obj).__module__ == "typing":
        return [f"- `{name}`: type `{str(obj).replace('typing.', '')}`"]
    value = literal(obj)
    if value.startswith("<"):
        return [f"- `{name}`: {CONSTANT_TEXT.get(name, 'a ' + type(obj).__name__)}"]
    return [f"- `{name}` = `{value}`"]


def public_api_md() -> str:
    out = [REFERENCE_START, "",
           "Generated with `python tools/gen_docs.py` from the `__all__` of each module and its docstrings.",
           "Signatures show parameter names and defaults; the docstrings say what each one takes."]
    seen = {}
    for name in MODULES:
        module = importlib.import_module(name)
        out += ["", f"### `{name}`", "", PACKAGE_TEXT.get(name) or _summary(module), ""]
        if name in PROVISIONAL:
            out += ["**Provisional**: all of it may still change in any version ([compatibility.md]"
                    "(compatibility.md#provisional)).", ""]
        for item in module.__all__:
            obj = getattr(module, item)
            out += _entry(item, obj, seen)
            seen.setdefault(id(obj), f"{name}.{item}")
    out += ["", REFERENCE_END]
    return "\n".join(out)


def _replaced_between(text: str, start: str, end: str, block: str) -> str:
    head, rest = text.split(start, 1)
    return head + block + rest.split(end, 1)[1]


def documents():
    """{path: text} of the generated documents, as they should be."""
    docs = ROOT / "docs"
    public, coverage = docs / "public-api.md", docs / "coverage.md"
    text = coverage.read_text(encoding="utf-8")
    if MATRIX_START in text:
        head, rest = text.split(MATRIX_START, 1)
        tail = rest.split(MATRIX_END, 1)[1]
        text = head + matrix_md() + tail
    else:
        text = text.rstrip() + "\n\n## 3. Final coverage matrix\n\n" + matrix_md() + "\n"
    return {
        public: _replaced_between(public.read_text(encoding="utf-8"), REFERENCE_START, REFERENCE_END, public_api_md()),
        docs / "operations.md": operations_md() + "\n",
        coverage: text,
    }


def main(argv=None) -> int:
    """Write the generated documents; with --check, write nothing and fail when one is out of date."""
    check = "--check" in (sys.argv[1:] if argv is None else argv)
    outdated = []
    for path, text in documents().items():
        if not path.exists() or path.read_text(encoding="utf-8") != text:
            outdated.append(path.relative_to(ROOT).as_posix())
            if not check:
                path.write_text(text, encoding="utf-8")
    if check and outdated:
        print(f"Out of date: {', '.join(outdated)}. Run: python tools/gen_docs.py")
        return 1
    if outdated:
        print(f"Updated: {', '.join(outdated)}")
    else:
        print("The generated docs are current")
    return 0


if __name__ == "__main__":
    sys.exit(main())
