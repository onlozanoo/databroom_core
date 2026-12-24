"""The public surface of Databroom Core as data: public names and their parameters, operation ids and parameters,
CLI commands and options, and the functions of the expression language.

``tests/test_public_api.py`` compares it with ``tests/fixtures/public_api.json`` (docs/compatibility.md). After a
deliberate change, write the fixture again and commit it with the change:

    python tests/public_surface.py --write

Annotations are left out on purpose: their text changes between Python versions, the names and the order of the
parameters do not.
"""

import importlib
import inspect
import json
import sys
from pathlib import Path

FIXTURE = Path(__file__).resolve().parent / "fixtures" / "public_api.json"

# The public modules (docs/public-api.md). Each one lists its public names in ``__all__``.
MODULES = [
    "databroom",
    "databroom.custom",
    "databroom.core",
    "databroom.core.engine",
    "databroom.core.file_io",
    "databroom.core.folders",
    "databroom.core.registry",
    "databroom.core.execution",
    "databroom.core.pipeline_io",
    "databroom.core.history",
    "databroom.core.snapshots",
    "databroom.core.custom",
    "databroom.core.macros",
    "databroom.core.profiling",
    "databroom.core.guides",
    "databroom.core.cells",
    "databroom.i18n",
    "databroom.generators",
    "databroom.generators.base",
    "databroom.workflow",
    "databroom.validation",
]

_SIMPLE = (bool, int, float, str, type(None))


def literal(value):
    """Stable text of a value: the value of simple literals and of containers of them, else only its type."""
    if isinstance(value, _SIMPLE):
        return repr(value)
    if isinstance(value, (tuple, list)) and all(isinstance(v, _SIMPLE) for v in value):
        return repr(value)
    if isinstance(value, (set, frozenset)) and all(isinstance(v, _SIMPLE) for v in value):
        return f"{type(value).__name__}({sorted(value, key=repr)!r})"
    if isinstance(value, dict) and all(isinstance(k, _SIMPLE) and isinstance(v, _SIMPLE) for k, v in value.items()):
        return repr(dict(sorted(value.items(), key=lambda item: repr(item[0]))))
    if isinstance(value, type):
        return f"<class {value.__module__}.{value.__qualname__}>"
    if type(value).__module__ == "dataclasses":  # the marker of a field with a default_factory
        return "<factory>"
    return f"<{type(value).__name__}>"


def signature(func):
    """``(a, b=1, *, c=None, **kwargs)``: parameter names, kinds and defaults, without annotations."""
    try:
        sig = inspect.signature(func)
    except (TypeError, ValueError):
        return None
    # written by hand: generated signatures may put a parameter without default after one with a default, which
    # inspect.Signature.replace refuses
    parts, star = [], False
    params = list(sig.parameters.values())
    for i, p in enumerate(params):
        if p.kind is p.KEYWORD_ONLY and not star:
            parts.append("*")
        star = star or p.kind in (p.VAR_POSITIONAL, p.KEYWORD_ONLY)
        text = {p.VAR_POSITIONAL: "*", p.VAR_KEYWORD: "**"}.get(p.kind, "") + p.name
        if p.default is not p.empty:
            text += "=" + literal(p.default)
        parts.append(text)
        if p.kind is p.POSITIONAL_ONLY and (i + 1 == len(params) or params[i + 1].kind is not p.POSITIONAL_ONLY):
            parts.append("/")
    return "(" + ", ".join(parts) + ")"


def _own(module_name):
    return module_name == "databroom" or module_name.startswith("databroom.")


def describe_class(cls):
    info = {"kind": "class", "bases": [f"{b.__module__}.{b.__qualname__}" for b in cls.__mro__[1:] if b is not object]}
    members = {}
    for klass in reversed(cls.__mro__):
        if not _own(klass.__module__):
            continue
        for name, value in vars(klass).items():
            if name.startswith("_") and name != "__init__":
                continue
            if isinstance(value, (staticmethod, classmethod)):
                members[name] = {"kind": type(value).__name__, "signature": signature(value.__func__)}
            elif isinstance(value, property):
                members[name] = {"kind": "property"}
            elif inspect.isfunction(value):
                members[name] = {"kind": "method", "signature": signature(value)}
            else:
                members[name] = {"kind": "attribute", "value": literal(value)}
    info["members"] = members
    return info


def describe(obj):
    if inspect.ismodule(obj):
        return {"kind": "module", "name": obj.__name__}
    if inspect.isclass(obj):
        if not _own(obj.__module__):
            return {"kind": "alias", "of": f"{obj.__module__}.{obj.__qualname__}"}
        return describe_class(obj)
    if inspect.isfunction(obj):
        return {"kind": "function", "signature": signature(obj)}
    if type(obj).__module__ == "typing":
        return {"kind": "typing"}
    return {"kind": "constant", "type": type(obj).__name__, "value": literal(obj)}


def modules():
    out = {}
    for name in MODULES:
        module = importlib.import_module(name)
        out[name] = {item: describe(getattr(module, item)) for item in sorted(module.__all__)}
    return out


def operations():
    from databroom.core import registry

    out = {}
    for name, spec in sorted(registry._REGISTRY.items()):
        params = []
        for param in spec.params:
            item = {"name": param.name, "kind": param.kind}
            item["default"] = "<required>" if param.default is registry.REQUIRED else literal(param.default)
            if param.choices:
                item["choices"] = literal(tuple(param.choices))
            if param.nullable:
                item["nullable"] = True
            params.append(item)
        out[name] = {"category": spec.category, "kind": spec.kind, "params": params}
    return out


def operation_aliases():
    """Old operation names that pipelines may still use, and the operation each one runs."""
    from databroom.core import registry

    return dict(sorted(registry.LEGACY_ALIASES.items()))


def cli():
    import typer

    from databroom.cli.main import app

    group = typer.main.get_command(app)
    out = {"<options>": sorted(opt for p in group.params for opt in p.opts + p.secondary_opts)}

    def add(prefix, commands):
        for name, command in sorted(commands.items()):
            if hasattr(command, "commands"):  # a group of commands: its own are listed as "group name"
                add(f"{prefix}{name} ", command.commands)
                continue
            items = []
            for param in command.params:
                if param.param_type_name == "argument":  # click's own word: typer's classes vary between versions
                    items.append(f"<{param.name}>")
                else:
                    items += param.opts + param.secondary_opts
            out[prefix + name] = sorted(items)

    add("", group.commands)
    return out


def expression_functions():
    from databroom.core.expr.functions import FUNCTIONS, PARSER_FUNCTIONS

    return sorted(set(FUNCTIONS) | set(PARSER_FUNCTIONS))


def surface():
    return {
        "modules": modules(),
        "operations": operations(),
        "operation_aliases": operation_aliases(),
        "cli": cli(),
        "expression_functions": expression_functions(),
    }


def dump(data) -> str:
    return json.dumps(data, indent=1, sort_keys=True, ensure_ascii=True) + "\n"


if __name__ == "__main__":
    if sys.argv[1:] != ["--write"]:
        sys.exit("usage: python tests/public_surface.py --write")
    FIXTURE.write_text(dump(surface()), encoding="utf-8", newline="\n")
    print(f"wrote {FIXTURE}")
