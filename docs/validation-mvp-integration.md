# Validation: contracts and integration points

Working note of the Validation module while it is being built. It says what exists, where the next parts go in the
real code of both repositories, and what was decided on the way. The names in the `__all__` of `databroom.validation` are
in [public-api.md](public-api.md) since V06. Databroom 1.0.2 is the first version that has them, as **provisional**
([compatibility.md](compatibility.md#provisional)): they can still change on purpose until the module is finished, and the
release notes of that version have to say what changed. Each layer on its own (`match_records`, `compare_content`...) and
the work by parts are internal.

## State

| Stage | What it adds | State |
|---|---|---|
| V01 | Versioned contracts, JSON documents, digests | done |
| V02 | Reading datasets; structure, types and profile layers; pairs of columns | done |
| V03 | Matching records; analysing and suggesting keys | done |
| V04 | Comparing values, tolerances by level, acceptance rules | done |
| V05 | Details on disk read by pages; comparing by parts what does not fit in memory | done |
| V06 | Running the layers together: plans, quick and full runs, budget, cancelling, samples | done |
| V07 | Sessions with several comparisons: states, what a change makes old, results used again, history | done |
| V08 onwards | Interface, export, code | not started |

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
  they are refused. Other values (dates, decimals, numbers of numpy) are refused too. Metrics give dates as ISO text, a
  time with a zone in UTC (`Z`), and decimals as text with the unit `decimal`, so they keep every digit.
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

## Running a validation

```python
from databroom import validation as v

binding = v.ValidationBinding("main", working=v.StateRef("lgd"), reference=v.StateRef("sas"), profile_id="near",
                              matching=v.MatchingConfig("key", (("id", "id"),)))
near = v.ValidationProfile("near", global_rule=v.ToleranceOverride(atol=0.0001))
result = v.validate(v.open_dataset("sas.parquet"), v.open_dataset("lgd.parquet"), v.ValidationSpec(binding, near))
result.execution, result.coverage, result.equivalence, result.acceptance
```

`validate(reference, working, spec, context=None, revisions=None)` works out the layers in order and gives one result.
`plan_validation`, with the same arguments, says what it would do, and why, without doing it: what happens to each layer (`run`, `exclude`,
`postpone`) and how, the engines, the budget and an estimate of the work. A run makes its own plan and keeps it in
`provenance`.

- **Each layer is on its own.** One that fails is an `error` with its reason in `diagnostics` (one of `ERROR_CODES`, or
  `unexpected_error`) and the others go on. The run is then an `error` too, with what the others found: a technical failure is
  never told as a difference, nor hides one. Without a matching the content stays `pending`. A layer that nobody
  asked for, or that is impossible (no strategy, no common columns), is `excluded`, which is not a failure. The content
  needs the matching, so asking only for the content works out both.
- **`validate` raises** only when there is nothing to run: a mapping with columns that do not exist, something that is not a
  dataset, a file that changed or went away since it was opened, also for a quick run, or a pinned state that is not that of
  the data (`missing_state`). What the functions of who asks raise (`progress`, the cancel token) goes through as it is, and
  then no detail of the run is left.
- **A quick run** looks at the structure and the types, from the schema and the number of rows: it reads no data, not even to
  know the identity of a file, unless its state is pinned. The other layers that were asked for are `not_evaluated`
  (`quick_run`), so it is `partial` and never `passed`; with only those two in `layers` it is `full`.
- **A full run** looks at every row. The run is `full` when every layer that was asked for is, and only then `exact`,
  `accepted` or `passed`.
- **A profile that is `partial`** (the median of a column with too many distinct values) keeps the run `partial`, as every layer
  does. When it is the only one, `only_profile_partial` says so: with more memory, or leaving the profile out of
  `layers`, the run can be certified. The equivalence of each layer can be read anyway.
- **A sample** (`sample_config`) is of the rows that go together: they are matched first, all of them, and then only
  some are compared. That way no row is `missing` because it is not in the sample, and the details have the numbers of the rows in their
  dataset. The profile takes a sample of the rows of each side. Those two layers are `sampled`, and nothing is certified. Rows matched by
  `multiset` or `group` are already compared (`sample_not_used`), so a run of only those layers can be `full`. The `sample` of
  the provenance says in which `layers` it was used. The same seed gives the same rows with any version of numpy.
- **Cancelling** gives a result, `cancelled`, with the layers that had ended; the one that was working is `cancelled` and those
  after it `pending`. What a layer wrote before it stopped, or failed, is deleted; the details of other runs, and those of
  the same run from before, are not touched.
- **Progress**: `context.progress` takes `{"run_id", "binding_id", "mode", "phase", ...}`. The phases are `waiting`, `planning`,
  `layer` (with `layer`, `done`, `total`), `reading` (with the `layer` and what it tells: `side`, `rows`, `column`...) and
  `finished` (with `execution`).
- **`revisions`** of the result are the identities of the datasets, or those that who asks gives because it knows them.
- **`provenance`** has the whole specification, versions, engines, budget, estimate, plan of each layer, sample, times and the
  outcome of every acceptance rule.

### Memory, disk and turns

- Without a `memory_bytes` a run plans with half of the memory that is free (1 GB when nobody can tell). With one, that is the
  limit, or what is free if it is less. It is never below 64 MB unless it was given.
- What does not fit is compared by parts when the context has a store. Without one that layer ends as `resource_exhausted`;
  the plan warns before (`may_not_fit`).
- `budget_from_limits` turns the limits of the workflows (`memory_mb`, `disk_mb`) into a budget. There `0` is to keep nothing: here
  it is the least memory, and no details on the disk.
- One full run works at a time in each program: the others wait (`waiting`) and can be cancelled. Quick runs do not wait.
  The runs of workflows do not take turns with them: the GUI has to see to it (V09). A `progress` function can start another
  full run and wait for it, but not in another thread: that one waits for the turn of the first.
- Budgets of a few KB work, and are very slow.

Measured once (3 million rows on each side, a key and 3 more columns, Parquet, 5% of one column different;
Windows, Python 3.11, 12 threads; RAM of the process over what it had before):

| Run | Time | Peak of RAM |
|---|---|---|
| Quick | 0.03 s | 2 MB |
| Full | 18.4 s (profile 9.9, matching 3.2, content 5.2) | 0.9 GB |
| Full, with a budget of 200 MB | 21.0 s | 0.6 GB |
| Sample of 10,000 rows | 5.5 s (the matching is of every row) | 0.8 GB |
- `ArtifactStore.evict()` leaves alone the details of the runs that are working with that store. The Parquet copy of a CSV
  that `open_dataset` wrote before the run is only safe once it starts, and another program does not know of it.

### Sessions

A session has several bindings: each one compares a working state with a reference, and they can share either. `SessionManager`
runs them, keeps their results in memory and tells which ones are old. It writes nothing: who uses it saves the results
(`dump_result`) and gives them back with `add`.

```python
manager = v.SessionManager()
result = manager.run_binding(session, "lgd", resolver, context)   # or a result that is about the same
manager.freshness(session, result, resolver).status               # fresh, stale or unavailable
manager.invalidate(session, v.StateRef("recoveries"), resolver.state_dependencies)  # {"recoveries", "lgd"}
v.compare_history(before, after, store=store)
```

The `resolver` is of the program that has the datasets (`StateResolver`):

| Method | Gives |
|---|---|
| `resolve(ref)` | `ResolvedState`: the data, its revision, and `coverage` `sampled` when it is only some rows of its source |
| `revision(ref)` | The same revision without loading the data; `None` when nobody can tell |
| `state_dependencies(ref)` | The states that this one is made from, those of its own steps included |

- **A state is found by the id of its step**, wherever the step is. A `pinned` one is that revision or `missing_state`: never the
  current one instead, also when the resolver gives another by mistake.
- **A revision is of the content.** Two contents never share one, nor do all the rows and a sample of them: it is what lets a
  result be used again. Without a revision a result is never used again, and its freshness is `unavailable`.
- **Dependencies** are those that the steps and the workflows know; the module keeps no graph. A live one makes old whatever is
  made from it; a pinned one stops there, until the step uses another revision. `invalidate` looks at no data, so it can name
  more bindings than those that changed (any state of a dataset that changed, or one whose dependencies are unknown), never fewer.
  `freshness` compares revisions and tells for certain; `state_changed` says in which `dependencies` the change began.
- **A result never changes.** Being old is not written in it: it is worked out when asked, from its revisions and its
  specification. The tolerances of the project count (`project=`); the name of the session, its `presentation` and which binding
  is `primary` do not.
- **A result is used again** (`reuse`) when the specification, both revisions, the engine and the versions of the packages
  are the same, it looked at all it was asked for, and its details are still in the store of the context. That needs only
  revisions, and loads no data. A sample is never used for a full run, nor the other way round. One that is `partial`, or an
  `error`, is worked out again.
- **The history** is in the order in which the runs began: one with older data that ends later is not the last one. A cancelled
  run is given and not kept. `run_id` cannot be repeated, not even by a run
  that has not ended. Quick runs are kept too: `forget` takes out what is not wanted.
- **Data with some rows of its source** (`data_coverage` `sampled`): nothing is certified nor rejected, in any layer, and no
  rule is decided, because a step can make rows, columns and types out of the rows it has. The metrics are there.
- `provenance` has also the `session_id`, the `dependencies` with their revisions, `details` (whether it had a store) and the
  `cache_key`. `started_at` is from before looking at the data.

`compare_history(old, new)` says what changed between two results: before and after a correction, or after two steps. They have to
be of the same revision of the reference and compared in the same way (mapping, matching, tolerances, rules and sample); otherwise
`comparable` is false and `reasons` says why.

- **Metrics** come with both values, the `delta` and both denominators. Of a layer that was not looked at whole, only the columns
  that both runs looked at whole; a sampled layer is `not_comparable`, because each sample is of other rows, and so is every layer of data with some
  rows of its source.
- **Columns** are `clean`, `resolved`, `introduced`, `persistent` or `not_comparable`. One without rejected values is only `resolved`
  when every row of the reference was compared, or when the details show that none of its differences was in a row that has no
  pair any more: losing a row is not mending it. With `multiset` and `group` a wrong value is a row that is alone, so columns are
  `not_comparable` unless no row is.
- **Details** are only counted when a `store` is given: rows `resolved`, `introduced`, `persistent` (and `changed`), and those that
  one of the runs did not compare. Rows are told apart by their number in the reference, and the extra ones by their key; without a
  key there is `no_stable_identity`. An extra row that is gone may still be there without its key, so as many as
  rows without a key has the other run are not told as mended. Details that were deleted are `details_unavailable`, and those that do not fit in the budget
  `resource_exhausted`. They are held in memory and do not wait for the
  turn of the full runs. Measured once, with 1 million differences in each run and 3 million rows on each side: 0.65 s and 200 MB.

### Engines

The closest setting wins: the `engine` of the specification, `engine_preference` of the context, and `auto`. It is for opening
the datasets: one that is open keeps its engine and is validated as it is, and the plan says so when it is not the
one asked for (`engine_not_used`). Values are compared in one form, with polars, so a dataset of each engine gives the same as two
of either; only a NaN in a float column of pandas, which is a missing value there, is not the same as in polars (`mixed_engines`).

## Reading datasets

`open_dataset(source, *, read_options=None, engine="auto")` opens a table of pandas or polars, a `Broom` or a file, and
never changes it. `iter_batches` gives `pyarrow.RecordBatch` with the ids of the columns as names; both engines give the
same Arrow types.

| Source | Engine | `capabilities` | `identity()` |
|---|---|---|---|
| Table of pandas or polars, `Broom` | its own | `in_memory` | `None`: nothing tells when it changes |
| Parquet, with `auto` or `polars` | polars | `streaming`, `identity` | contents and how they are read |
| Parquet with `pandas`, and every other file | as `read_file` | `in_memory`, `identity` | contents and how they are read |

- A file that changes after it was opened is refused (`missing_state`); so are options that can leave rows out (`nrows`,
  `filters`, `skipfooter`, a list in `skiprows`, `on_bad_lines="skip"`...), because the result would pass for the whole file.
  The change is noticed by the time and the size of the file.
- A Parquet file read in place keeps its types. `read_file` (what the GUI and the rest of Databroom use) gives `Float64` to
  the integers with missing values, so the same file opened both ways can have different types; so can a `date64` column,
  which polars loads as a date with time. Compare data that was read the same way.
- A table keeps its engine: converting it could change what is validated.
- Offsets that polars does not know (`+05:30`) are read, and keep their name. Values that do not fit in the units of polars
  (seconds of more than 292 million years) are refused, not cut.
- The id of a column is its name; if another column has it, or it is blank, it is `name#1`, `name#2`...
- The index of a pandas table counts as data, or not, as in `file_io.index_to_columns`.

### Logical types

`integer`, `float`, `decimal`, `boolean`, `text`, `binary`, `category`, `date`, `datetime`, `time`, `duration`, `null` (nothing
but missing values), `nested`, `mixed` and `other`. The values of an `object` column of pandas are looked at one by one: with
more than one type it is `mixed`, also for whole numbers with floats and for dates with times, which Arrow would convert. The
same goes for what its lists and objects hold and for the categories of a category. Such a column has no size or precision of
its own, so whole numbers in it are the same type as `Int64` or `Int8`.
`mixed` and `other` columns (and whole numbers of 128 bits, or decimals of more than 38 digits) say why in
`metadata["not_evaluable"]`; their missing values are counted, and the rest is not evaluated.

`int64` of pandas and `Int64` of polars are the same type. Another size, precision, unit or zone, a float for an integer, or a
category for a text are `compatible`: a difference, accepted only with `allow_compatible_dtype`. A time with a zone and one
without it are different; `+02:00` and `Etc/GMT-2` are the same zone. A category has the type of its values: numbers can be
compared with a category of numbers.

A float column of numpy has no other way to say "missing" than NaN, so there NaN counts as missing; polars tells them apart.
The name of a column is its text: the columns `1` and `"1"` of two pandas tables have the same name.

### Layers without a key

- **Structure**: rows, columns, names and order. It is rejected by any difference; only the order of the columns can be
  tolerated (`order_required=False` in the general rule of the profile).
- **Types**: only columns that go together. Without any, the layer is `excluded`.
- **Profile**: each dataset, and both side by side as `.reference`, `.working` and `.delta` (or `.equal`); `.extra` for a
  working column without a reference. It never says whether the data is the same. Sums, means and deviations are exact before
  they are rounded once, so the order of the rows does not change them. A sum that no float can hold is infinite and
  `approximate`. `std` divides by the count less one; percentiles go
  between the two nearest values.
- The `frequencies` of a profile and the `categories` of a comparison hold **values of the data**, in `diagnostics`: exports
  have to treat them as data.
- A column is read by blocks. Its distinct values are held in memory, up to a quarter of the budget (512 MB when there is no
  other): beyond that, `distinct`, `duplicates`, `uniqueness` and the percentiles are `not_evaluated` and the layer is
  `partial`, as it is with a column that cannot be read. The budget is a limit to
  plan with, not a hard one.

Measured once (5 million rows, 4 columns, Parquet of 41 row groups; Windows, Python 3.11, 12 threads): 4.3 s with a peak of 677 MB of
memory and every metric; 3.2 s and 275 MB with a budget of 40 MB, where the two columns of distinct values lose those
metrics. Python alone takes 96 MB of both.

### Pairs of columns

Without a mapping, columns go together by exact name, if each side has it once. `suggest_column_maps` proposes others and
changes nothing: every candidate needs a person to confirm it, and the ones that tie are `ambiguous`.

### Matching records

`match_records(reference, working, config, mapping)` says which rows go together; `matching_layer` turns what it returns into
the `matching` layer of a run. Rows are numbered from 0, in the order of each dataset.

| Strategy | Rows go together when | `pairs` | Depends on the order |
|---|---|---|---|
| `none` | never: the layer is `excluded` | | |
| `key` | they have the same key, and each side has it once | yes | no |
| `group` | they have the same key and the same values, as many times as both sides have them | no, only counts | no |
| `multiset` | they have the same values, as many times as both sides have them | no, only counts | no |
| `occurrence` | they are the nth row of the same key | yes | yes |
| `positional` | they are the nth row | yes | yes |

- A key with several rows on either side, when both have it, is `ambiguous`: its rows are told and not paired. So is a row
  with a missing value (or NaN) in the key. With ambiguous rows the coverage is `partial`, so the layer is never `exact`; it is
  `rejected` if the number of rows of some key is different, because then some row is missing even if nobody can tell which.
- A repeated key that only one side has is not ambiguous: all its rows are `missing`, or `extra`.
- `matched + missing + ambiguous.reference` are the rows of the reference, and `matched + extra + ambiguous.working` those of the
  working data.
- `group` and `multiset` compare the columns that go together by their exact value: tolerances are for the content. With
  100, 200, 300, 300 against 300, 100, 210, 300 three rows match, one is missing and one is extra; nothing says that 200 became
  210. A missing value is the same as another one, and is not NaN. The columns without a pair are told in
  `columns_not_compared`.
- `handles` are datasets to read the rows from: `pairs`, `missing`, `extra`, `ambiguous` (with the side and the reason) and
  `groups` (how many rows each key has, and how many match). All but `pairs` hold **values of the keys**, in `key.<column>`,
  written alike on both sides: equal keys are the same there, and only them. When the types are different they can be text, and
  moments are in UTC. They are in memory, or in the store of the run (see "Details on the disk").
- `group` also has `group_sums`: what the columns of numbers of each group add up to on each side. They are floats, rounded as
  floats are: to look at where a group is different, not to decide.

Values are compared exactly whatever their types: whole numbers never go through a float, `-0.0` is `0.0`, a date is its
midnight, and a moment is the same in any unit or zone. Text is compared letter by letter, without changing case, spaces or
accents. A number and a text cannot be a key together (`invalid_key`), nor can lists and objects, or a decimal with a float
(`unsupported_capability`): one of them has to be converted before, where it can be seen.

`analyze_key` reads every row and says how many keys each side has, how many are repeated or have a missing value, and how
many they share. `suggest_keys` looks for keys that tell the rows of the reference apart: it tries groups of columns on the
first 10,000 rows, and those that pass on every row, until there are `max_candidates`. Numbers with decimals and columns with
missing values are not suggested. A key that fails in the working data goes after the valid ones, with `diagnostics` that say
it. Its `complete` is false when a limit was reached: then an empty list does not mean that there is no key. Nothing is used
without being asked for.

The columns needed are held in memory. With a budget and a store they are compared by parts when they do not fit, and with a
budget alone the work is refused (`resource_exhausted`); without a budget there is no limit. Measured once (5 million rows on each side, 4 columns, Parquet; the same machine as above):

| Work | Time | Peak of memory |
|---|---|---|
| `key`, whole number | 1.7 s | 1.2 GB |
| `key`, text of 12 letters | 3.4 s | 1.6 GB |
| `occurrence` | 3.4 s | 1.2 GB |
| `multiset`, 4 columns | 4.2 s | 2.7 GB |
| `group`, key and 3 columns | 5.5 s | 2.8 GB |

### Comparing values

`compare_content(reference, working, matching, mapping, profile)` is the `content` layer: the rows that the matching put
together, in the columns that go together. `compare_value` does the same with two values. Each compared value is counted once:

| Status | When |
|---|---|
| `exact` | It is the same value, whatever the type of each side |
| `accepted` | It is not, and the rule of its column allows the difference |
| `rejected` | Neither |

A column that cannot be compared (a text with a number, a column of several types) is `not_comparable`, with its reason. Its
cells are counted apart and the layer is `partial`: `rejected` if something else is, and `undetermined` otherwise.

- Rows without a pair are in the matching only: `content.*` never counts them. The columns of the key are not counted either,
  because they are the same by definition (`key_columns`). Rows matched by `multiset` or `group` are the same in every column,
  so they are counted as exact and tolerances do nothing there (`tolerances_not_used`).
- With the key `id` = `code` and no mapping, an `id` or a `code` that the other side also has goes with it by its name but not
  by the key. They are not compared (`columns_not_compared`), and the layer is `partial`.
- The matching has to be of these datasets and of this mapping. One with another number of rows, or by whole rows that did not
  look at a column, is refused (`invalid_spec`). Other values in as many rows are not noticed: who keeps a matching has to know
  what it is of.
- The coverage is that of the matching: with ambiguous rows or a sample the layer is never `exact` nor `accepted`. When no row
  goes with another the layer is `excluded`.
- **Types** are for the layer of types: 3 and 3.0 are the same value, and the layer of types still tells the difference.
- **Numbers** are accepted when `abs(working - reference) <= atol + rtol * abs(reference)`. Whether two are equal is exact:
  whole numbers and decimals never go through a float. The limit is worked out in floats of 64 bits, as numpy does, so a
  difference right at the limit can fall on either side. The difference itself is that of the nearest floats when one side is a
  decimal and the other a float, or when 38 digits cannot hold both. Two numbers that are not the same never have a difference
  of 0: when rounding hides it, it is told as one step of the float, without its sign (`bias` can be off by
  as much). With a reference of 0 only `atol` counts. An infinite number is only
  the same as itself.
- **A decimal and a float** are the same only when they are the same number (0.5), which 0.45 is not. With
  `allow_compatible_dtype` they are `accepted` when they are the same once converted to the less precise type; so are floats of
  32 and 64 bits. A whole number that a float has rounded is never accepted that way.
- **Missing values**: missing is the same as missing, and NaN as NaN, so that a table is the same as itself. Missing and NaN are
  different unless `null_equivalence`, which then accepts them. A missing value and any other one are always `rejected`.
- **Text** is compared letter by letter; with `case_sensitive=False` it is `accepted` when it is the same in lower
  case (`ß` and `SS` are not). `atol` and `rtol` are for numbers
  only: dates and durations have to be the same moment, in any unit or zone.
- **Lists and objects** are the same when all they hold is. Tolerances do nothing inside them. For pandas a NaN is a missing
  value, inside a list too. What they hold has to be of the same type: `list<int32>` and `list<int64>`, a list that only has
  empty ones and any other, or objects with their fields in another order are `not_comparable`. pyarrow decides the order of the
  fields of Python objects, and old versions sort them.
- A pandas category without categories is of numbers for pandas: against a text it is `not_comparable`, though all is missing.

For each column: `content.status`, `.compared`, `.exact`, `.accepted`, `.rejected`, `.rate.*`, `.missing_in_one`, and for numbers
`content.error.{max_abs,mean_abs,bias,rmse,max_relative}` over the pairs of finite ones (`bias` is working less reference). Any
difference from a reference of 0 has an infinite `max_relative`, so a limit rejects it. For the
layer, the same counts of cells, `content.rows.*` and `content.columns.*`. The order of the rows changes none of them.

One pair of columns is held in memory at a time, or some of its rows (see "What does not fit in memory").

### Tolerances and acceptance

`resolve_tolerance(project, profile, logical_type, column_id)` goes from the project to the general rule of the profile, the type
and the column (types and columns of the reference), field by field. `effective_profile(project, profile)` puts the project into
the profile, as a specification needs it. `strict` takes nothing from the project.

`evaluate_acceptance(layers, profile, scope=None)` applies the rules to metrics that were already worked out: other rules can be
tried without comparing again.

- Every rule has to pass. One that fails rejects; one that cannot be decided leaves it `undetermined`, and its `reason` says why.
  `critical` only puts a rule first for now: all of them count the same. Weighing them is for later.
- A rule of scope `global` reads the metric of the whole layer (`content.rejected`); one of scope `column`, that of a reference
  column. `matching.order_equal` tells whether the rows were in the same order, for who needs it: a key does not look at it.
- A rule on a column depends on that column only. When a layer is `partial` because another column could not be read or
  compared, its `covered` says which ones were looked at whole, and their rules pass or fail as usual. The result of the whole
  is still not certified: with every rule passed it is `undetermined` (`not_certified`), unless it was asked for that column.
- On any other part of the data (a sample, ambiguous rows, a rule on the whole layer) no rule passes. One can be rejected only
  when more data could not mend it: a count that is already over its limit. That is never so for the profile, nor for the rows
  that a sample does not have.
- A total of decimals is written as text and compared as a number: `"0.1"` and `"0.10"` are the same.
- Without rules the comparison is the rule: structure, types, matching and content have to be `exact` or `accepted`.

Measured once (5 million rows on each side, a key and 3 more columns, Parquet; the same machine as above): 4.6 s when all is the same and 4.9 s with a
column within the tolerance and another rejected, after 1.7 s of matching by a whole number. The peak of memory is that of the
matching, 1.2 GB.

### Details on the disk

An `ExecutionContext` with an `artifact_store` and a `run_id` writes the rows and the values that were found, and the layers have
an `ArtifactRef` to each detail. Without a store nothing is written.

| Kind | Rows |
|---|---|
| `matching.pairs`, `.missing`, `.extra`, `.ambiguous`, `.groups`, `.group_sums` | Those of the `handles` of the matching, that are then read from here. The pairs of `positional` are not written: they are the nth with the nth |
| `content.differences` | One for each value that is not the same: `column` (of the reference), `reference_row`, `working_row`, `status` (`accepted`, `rejected`), `reference` and `working` as texts that lose nothing (`null` is a missing value), `delta` for numbers, and `key.<column>` with the key as the reference has it |
| `source.table` | A CSV that `open_dataset(..., context=...)` wrote as Parquet, to read it by blocks |

A detail without rows has no reference: the metrics say that there are none.

`ArtifactStore(root, disk_bytes=None)` is a folder of its own. `write_batches(kind, batches, run_id=...)` and `writer(...)` write;
`query(ref, filters, order, offset, limit)` gives a page (200 rows unless asked otherwise, 1000 at most) and how many rows there are
with those filters; `dataset(ref)` reads all of it by blocks; `persist(ref)` keeps a detail; `evict(cache_only=True, run_id=None)`
deletes the others; `refresh(ref)` says how a reference is now.

- A detail gets its name when it is whole. Cancelling, or a full disk, deletes what was being written and touches nothing else.
- When there is no room for a detail the comparison goes on: its counts are right, the reference is `omitted` and a
  `details_omitted` says why. By parts the disk is needed for the work itself, and it is refused.
- Filters are `{"column", "operator", "value"}` and an order is `{"column", "descending"}`: data, never code. Columns and types are
  checked (`invalid_spec`). Values are compared exactly, and the text that a page shows for a date, an hour or a decimal finds it.
  `!=` also finds the missing values. What is equal in the order stays as it was written, so a row is
  never in two pages.
- An order holds in memory the rows up to the end of the page: a page far down a detail of many millions takes as much as them.
- A reference that comes from a file is not trusted to say which file to open: only names that a store gives are.
- Evicting only deletes files with such names. A detail that is being read stays, in Windows, and so do those of a run
  that has not ended.
- A working file that something else holds is counted, and deleted the next time that the store evicts or opens.
- Details hold values of the data. They are where the store is and nowhere else.

### What does not fit in memory

With a `memory_bytes` and a store, `match_records`, `analyze_key` and `compare_content` work by parts when the columns are not expected
to fit, or turn out not to. `partitions=` asks `match_records` for so many, whatever the size. The result is the same: metrics,
diagnostics, and rows in the same order. `partition_pairs` gives the parts, for work of another kind.

- **Rows are put together** by cutting both datasets by a digest of the key (of the whole row for `multiset`). The digest only says
  in which part a row is; inside it the values are compared as they are.
- A key with most of the rows is no trouble for `key`, `group` and `multiset`: they count, and hold the different values only.
  `occurrence` needs all the rows of a key together, and is refused when they do not fit.
- **Values are compared** by blocks of rows that go together. When the rows are in the same order on both sides nothing is written
  for it; otherwise both columns are cut on the disk, one pair of columns at a time.
- A column that fails further down is not compared at all, as in memory.
- `suggest_keys` still needs to hold each candidate of the reference in memory.
- Without a budget these functions do everything in memory, however large. `validate` always gives them one.
- A Parquet file is read in place. A CSV that polars would open is, too, when `open_dataset` has a `context` with a store, with the types and values that it
  has when it is loaded: whole numbers in a column with missing values are floats. Excel, JSON
  and pickle files are loaded, and so are tables in memory: the budget does not count what was already there.

The budget is a limit to plan with. It counts what the comparison holds, not what the engines take for themselves, which does not
grow with the data. Measured once (9 million rows on each side, 4 columns, Parquet, 350 MB in all; 12 threads; RAM of the process
over what it had before):

| Work | Memory | Time (matching + content) | Peak of RAM | Disk |
|---|---|---|---|---|
| `key`, rows in another order, 450,000 differences | no limit | 6 + 10 s | 2.0 GB | 83 MB |
| the same | 200 MB | 10 to 14 + 21 to 24 s | 0.5 to 0.7 GB | 666 MB |
| `occurrence`, the same | 200 MB | 23 + 26 s | 0.6 GB | 666 MB |
| `positional`, all the same | 200 MB | 0 + 11 s | 0.4 GB | 292 MB |
| `multiset`, 4 columns | 200 MB | 22 s | 0.6 GB | 607 MB |
| `group`, key and 3 columns | 200 MB | 46 s | 0.6 GB | 870 MB |

A page of 200 of those differences, filtered by column and ordered by `delta`, takes less than 0.1 s.

## Where the next parts go

### Core

| Need | Use | Notes |
|---|---|---|
| Read a file | `core/file_io.py::read_file`, through `validation/adapters.py::open_dataset` | |
| Engines | `core/engine.py` (`select_engine`, `detect_backend`, `schema`, `shape`, `convert`) | |
| Logical types | `core/backends/common.py::dtype_category` | Groups decimals with floats and dates with datetimes: too coarse, so the module has `validation/semantics.py` |
| Profile | `core/profiling.py::profile_data` | For the data table. It holds the whole table, turns decimals into floats and counts NaN as missing: `validation/profiling.py` does not |
| Memory of a table | `core/memory.py::frame_buffers` | |
| Identity | `core/snapshots.py::file_sha256`, `workflow/sources.py::source_key` | |
| Results in memory | `workflow/cache.py::MemoryCache` | `workflow/limits.py` has the limits of memory and disk of a pipeline, and `workflow/disk.py` its results on disk. `budget_from_limits` turns those limits into the `ResourceBudget` of a run |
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
(`file_sha256`), as the `identity()` of a file does the first time it is asked for.

## Compatibility and publication

- Only new files: no operation, pipeline JSON v2, workflow document or public name changes.
- `databroom.validation` is in the public API since V06. Its reference page for users comes with the interface (V14). The GUI
  has to add it to the list of `tests/test_core_contract.py` when it uses it.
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
