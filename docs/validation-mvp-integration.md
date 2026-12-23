# Validation: contracts and integration points

Working note of the Validation module while it is being built. It says what exists, where the next parts go in the
real code of both repositories, and what was decided on the way. `databroom.validation` is **not public API yet**: it is
not in [public-api.md](public-api.md) and can change in any version.

## State

| Stage | What it adds | State |
|---|---|---|
| V01 | Versioned contracts, JSON documents, digests | done |
| V02 onwards | Reading data, layers, engine, interface, export, code | not started |

Nothing here compares data yet.

## Documents

Three JSON documents, each with its `format` and version. A newer version is refused (`unsupported_version`), a missing
key takes its default, and an unknown key is kept and written back, at any level.

| Document | Read / write | For |
|---|---|---|
| `databroom-validation-session` (`version` 1) | `load_session`, `dump_session` | What is compared with what, and how. The source of truth of the configuration |
| `databroom-validation-spec` (`version` 1) | `load_spec`, `dump_spec` | What one run is asked for, already resolved. Its digest is the `spec_digest` of the result |
| `databroom-validation-result` (`schema_version` 1) | `load_result`, `dump_result` | What the run found: a summary and references to its details, never the rows |

`session_schema()` and `result_schema()` give their JSON Schema. The readers check more than a schema can say (repeated
ids, profiles that do not exist, results that claim too much).

A session, with only what has no default:

```json
{"format": "databroom-validation-session", "version": 1, "id": "lgd",
 "bindings": [{"id": "main",
               "working": {"dataset_id": "lgd_final"},
               "reference": {"dataset_id": "sas_lgd", "revision": "sha256:...", "mode": "pinned"}}]}
```

The design document sketches the session with `"execution": {"mode", "engine"}`. The approved plan names that part
`settings`, and `execution` is already a dimension of results, so it is `"settings": {"execution_mode", "engine"}`.

Other additions to the types that the plan lists: a session has a `name` and its `presentation`, and its version is in the
document, not in the object; the rules of a profile are `ToleranceOverride`, so that they can leave fields unsaid; a
layer has its own `equivalence`, and `excluded`; `Scope`, `SampleConfig`, `SessionSettings`, `Revisions`, `Diagnostic`,
`ResourceBudget` and `CancelToken` give a shape to what the plan only names.

### Rules that the contracts enforce

- A `pinned` state has its exact revision; a `current` one has none. A pinned state is never resolved to another revision.
- Mapping and keys are one to one, always `[reference column, working column]`, and do not contradict each other.
- Columns are referred to by the `id` of their `ColumnSpec`: the name, unless two columns share it.
- The profile `strict` always exists, tolerates nothing and cannot be redefined. It is the only one that does not take the
  tolerances of the project: a result that says `strict` was strict.
- Tolerances are overridden field by field: project, profile, logical type, reference column. An override only holds
  the fields it changes, so `0` and "not said" are different things.
- A text is only compared with `==` and `!=` in an acceptance rule; `true` is not `1`.
- Execution, coverage, equivalence and acceptance are separate. Only `full` coverage can be `exact`, `accepted` or
  `passed`; sampled or partial data can be `rejected`, because a difference seen is real.
- `full` is about what was asked for. A layer left out on purpose, or impossible without a key, is there as `excluded`,
  with its reason in `diagnostics`; a `full` run tells about the five layers, so nobody has to guess what is missing.
- `exact` and `accepted` need the structure, the types, the matching and the content evaluated. Only the profile can be
  left out: it describes, it does not compare. A run without a key can be `full` and `passed`, never `exact`.
- A completed run is `rejected` when, and only when, one of its layers is.
- The id of an artifact is unique in its result, whichever layer it is in.
- Freshness (`fresh`, `stale`, `unavailable`) is not in a result: it is worked out when the result is shown.
- NaN and infinite metrics, and cells of a page, are written `{"non_finite": "nan" | "inf" | "-inf"}`. Anywhere else
  they are refused. Other values (dates, decimals, numbers of numpy) are refused too: one shared conversion has to be
  written with the first layer that needs it.
- JSON deeper than 100 levels is refused, and so are numbers that no float can hold where a number is expected.
- Objects cannot be changed once made, nor through the document they were read from.

### Digests

`canonical_digest(document)` is the SHA-256 of the JSON with sorted keys. `1` and `1.0` are the same, because JSON has one
kind of number and JavaScript writes both alike. For a session or a specification, a field with its default does not
count, written or not: a later version can add optional keys without changing the digests that results keep. It also means
that a default can never change within a version. The `name` and `presentation` of a session do not count either. An
unknown key does count: it might matter to whoever wrote it.

It is not `databroom.workflow.cache.digest`, which tells `1` from `1.0` and turns unknown objects into text; the keys of
the workflow cache depend on that and stay as they are.

## Where the next parts go

### Core

| Need | Use | Notes |
|---|---|---|
| Read a file | `core/file_io.py::read_file`, `_scan_rows` | Reads whole tables; there is no public reading by batches yet (V02) |
| Engines | `core/engine.py` (`select_engine`, `detect_backend`, `schema`, `shape`, `convert`) | |
| Logical types | `core/backends/common.py::dtype_category` | Groups decimals with floats and dates with datetimes: too coarse for the types layer (V02) |
| Profile | `core/profiling.py::profile_data` | |
| Memory of a table | `core/memory.py::frame_buffers` | |
| Identity | `core/snapshots.py::file_sha256`, `workflow/sources.py::source_key` | |
| Results in memory | `workflow/cache.py::MemoryCache` | There is no shared manager of RAM and disk: Pipeline Builder D08 plans it |
| Cancel, progress | `cancel=` (a function) and `on_event=` of `workflow/executor.py` | `CancelToken` wraps the same function |
| Compare by unique keys | operation `reconcile` (`core/ops/validation.py`) | Refuses repeated keys and rounds nothing; kept as it is |
| Code | `generators/base.py::CodeGenerator`, `generators/emitters/` | Refuses what it cannot translate |
| CLI | `cli/main.py` with `cli/workflow.py` as the pattern of a group of commands | |

The operation `validate` and the workflow node of kind `validation` check rules on **one** dataset. This module compares
**two**; the names are close and the things are not.

### GUI

Paths of `databroom_gui` at `2efabbe`. V01 changes nothing there.

| Plan | Real place |
|---|---|
| `api/validation.py` | `src/databroom_gui/api/routes/validation.py`, added to the list of routers of `api/app.py::create_app` (prefix `/api`) |
| Access to Core | Only `services/core_adapter.py`. `tests/test_core_contract.py` allows public modules only, so `databroom.validation` has to be public before the GUI uses it |
| Long work | `api/routes/tasks.py::as_task`, `services/tasks.py`; its `KINDS` needs `validation` |
| Session files | `projects/manifest.py` and `project.schema.json`, following `projects/workflows.py` (a folder, one file each, atomic writes, revisions) |
| Recovery | `projects/recovery.py` |
| Runs and stale results | `projects/workflow_runs.py` as the pattern; the project session is checked before a late result is kept |
| State after a step | `ProjectSession._frame_at`, `_signature`: the signature says what each step runs, not its id |
| Identity on all the rows | `ProjectSession._full_inputs`, `_full_key` |
| Frozen references | `projects/snapshots.py` |
| Module | `frontend/src/modules/validation/index.ts` in `modules/registry.ts`; `modules/contract.test.ts` forbids imports between modules |
| Texts | `frontend/src/i18n/locales/{en,es}.ts` (the plan says `i18n/{en,es}.ts`) |
| Pages of rows | At most 1000 rows each, as `MAX_PAGE_ROWS` |

`_full_key` uses the modification time and size of the source, not its contents. A pinned revision needs the contents
(`file_sha256`); V02 decides when that is computed.

## Compatibility and publication

- Only new files: no operation, pipeline JSON v2, workflow document or public name changes.
- `databroom.validation` enters the public API, with its reference page, when the GUI first needs it.
- The version files are not changed by a stage. Both repositories publish when `main` is **pushed** with a version that
  PyPI does not have, so stages are merged locally and not pushed until the release is authorised.

## Checks

From each repository, with its own environment:

```bash
python -m pytest tests/validation    # Core, this module
python -m pytest                     # Core and GUI
python tools/gen_docs.py --check     # Core
npm --prefix frontend test           # GUI
```

Before V01 (Core `9d91611`, GUI `2efabbe`, Windows, Python 3.11), without failures: Core 2990 passed and 15 skipped
(pandas 2.3, with SQL Server); GUI 643 passed; Vitest 409 passed.
