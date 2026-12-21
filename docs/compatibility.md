# Compatibility policy

From 1.0, Databroom Core follows [semantic versioning](https://semver.org/): versions are `MAJOR.MINOR.PATCH`, and
what a version may change depends on which number goes up.

| Version | May change |
|---|---|
| Patch, `1.0.x` | Fixes only. The public API does not change. A result changes only when it was wrong, and the release notes say so |
| Minor, `1.x` | Additions: operations, optional parameters, public names, CLI options, expression functions, languages of the generated code. Something may be **deprecated**, never removed |
| Major, `2.0` | Removals and incompatible changes, only of what was deprecated in at least one earlier minor version |

## What 1.x keeps

- **Public names** ([public-api.md](public-api.md)): their names, the names, order and defaults of their parameters,
  and the type of the errors they raise (a later version may raise a more specific subclass of the same error).
  A minor version may add parameters, always optional and after the existing ones.
- **Operations**: ids, parameter names, defaults and meaning ([operations.md](operations.md)). The same steps on the same
  data give the same result in every 1.x version, unless a release note lists a fix of a wrong result. Operations
  replaced by better ones keep running, and their guide names the replacement.
- **Pipeline files**: every 1.x version reads the files of every earlier version, from 0.5 on (format v1 lists and
  format v2 documents), and runs them with the same result. `tests/fixtures/pipelines/` keeps files written by each
  version since 0.5.0 with the results it gave, and `tests/core/test_old_pipelines.py` runs them
  (`tools/pipeline_fixtures.py` writes them; each release adds its tag). A file written by a newer format version is refused with a clear message
  (`PipelineFormatError`), never misread. Keys a version does not know are left alone in the document; a step keeps
  its `function`, `args` and `kwargs`.
- **Command line**: the commands of `databroom` and their options, and exit code 0 on success and non-zero on failure.
  The text printed may change: do not parse it.
- **Expression language**: its syntax, operators and functions.
- **Generated code**: it keeps doing what the steps did, in every language. Its text may improve in any version;
  a step that a language cannot express stops the generation (`UntranslatableStepError`) instead of producing
  different code.

`tests/test_public_api.py` checks names, parameters, operations, CLI options and expression functions against
`tests/fixtures/public_api.json`, so none of them can change by accident.

## What is not covered

Everything [public-api.md](public-api.md) does not list: other modules (`databroom.core.ops`, the backends, the
pipeline internals, the code emitters), names outside a module's `__all__` or starting with `_`, the history records
of `Broom.get_history()` beyond the keys of a pipeline step, the text of messages, logs and generated code, and
performance.

## Deprecations

A deprecated name, parameter, option or operation keeps working until the next major version. Python code gets a
`DeprecationWarning`, the CLI prints a warning, and the README's "What's new" of that version says what to use
instead.

## Python and dependencies

| | Supported in 1.0 |
|---|---|
| Python | 3.10, 3.11, 3.12 and 3.13, on Linux and Windows (both tested in CI); macOS is not tested |
| pandas | 1.3 or later, including pandas 3 |
| polars | 1.37 or later, including polars 2 |
| pyarrow | 14 or later |

The lower bounds are the ones `pyproject.toml` declares, and CI tests them. A minor version may raise them, and may
drop a Python version after its end of life, saying so in its release notes. Upper bounds are not declared: when a
new major version of a dependency breaks something, a patch release fixes it.

Databroom GUI 1.x requires `databroom>=1.0,<2.0`.
