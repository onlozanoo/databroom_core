# Public API

From 1.0, Databroom Core has a public API: the names this page lists. Through all of 1.x they keep their names,
their parameters and their meaning ([compatibility.md](compatibility.md)). Everything else is internal and may change
in any version:

- modules that are not listed here (`databroom.core.ops`, `databroom.core.backends`, `databroom.core.pipeline`, …);
- names that a listed module does not put in its `__all__`;
- names that start with `_`.

One module is **provisional**: `databroom.validation` is listed here because it can be used, but it is unfinished, and it may
change in any version ([compatibility.md](compatibility.md#provisional)).

Besides the Python names, these are public too, with the same promise:

- the **operations**: their ids, parameters and results ([operations.md](operations.md));
- the **pipeline file** (format v2) and the migration of older files ([pipelines.md](pipelines.md));
- the **workflow file** (format v1), the graph of operations over several datasets ([workflows.md](workflows.md)), and its
  **bundles** ([workflows.md](workflows.md#bundles));
- the **command line**: `databroom` with its commands and options (`databroom --help`);
- the **expression language** of `derive`, `filter_rows` and the other operations that take expressions, with its
  functions ([operations.md](operations.md#expression-language));
- the **generated code** keeps doing what the steps did; its exact text may improve in any version.

`tests/test_public_api.py` freezes all of it in `tests/fixtures/public_api.json`: names, parameters, operation ids
and parameters, CLI options and expression functions.

## Where to start

| You want to | Use |
|---|---|
| Clean a table in Python | `databroom.Broom`: `Broom.from_file(...)`, one method per operation, `get_df()`, `save_pipeline()` |
| Write the code of the steps | `databroom.CodeGenerator`: `load_history(broom.get_history())`, then `export_code(...)` |
| Read the data files of a folder | `databroom.core.folders`: `scan_folder(...)` lists them, `read_folder(...)` reads them, one `Broom` per file |
| Run saved steps again | `Broom.run_pipeline(...)` or `databroom run` |
| Read, write and run graphs of operations over several datasets | `databroom.workflow`, `databroom workflow run` ([workflows.md](workflows.md)) |
| Write the code of a graph, in five languages | `databroom.workflow.workflow_code(...)`, `databroom workflow code` ([workflows.md](workflows.md#the-code-of-a-workflow)) |
| Send a graph with its data, or open one that you were sent | `databroom.workflow.bundle_workflow(...)`, `read_bundle`, `extract_bundle`, `databroom workflow bundle` ([workflows.md](workflows.md#bundles)) |
| Compare a dataset with a reference (types, records, values with tolerances) | Provisional. `databroom.validation`: `open_dataset(...)`, `ValidationSpec`, `validate(...)` |
| Build an interface on top of Core | `databroom.core.execution`, `history`, `snapshots`, `file_io`, `folders`, `engine`, `cells`, `registry`, `guides`, `i18n` (what Databroom GUI uses) |
| Your own operations | `databroom.core.custom`, `databroom.core.macros` and the types in `databroom.custom` ([custom-operations.md](custom-operations.md)) |

## Errors

Every error of Databroom is a `ValueError`, so `except ValueError` catches them all. More specific ones:

| Error | Module | When |
|---|---|---|
| `OperationError` | `registry` | A step cannot run: unknown operation, a parameter that does not fit, a missing column. Operations raise it with a message for the user |
| `DefinitionError`, `CodeNotAllowedError`, `CustomFunctionError` | `custom` | Your own function cannot be read, is not allowed to run yet, or failed (all are `OperationError`) |
| `MacroError` | `macros` | A macro document is not valid (an `OperationError`) |
| `StepExecutionError` | `execution` | `run_steps` stopped at a step; it says which one |
| `WorkflowError` | `workflow` | A workflow cannot be read or run; it has a `code`, `node_id` and `edge_id` |
| `ValidationError` | `validation` | (Provisional.) A validation cannot be read or run; it has a `code` and the `path` in the document. Differences are not errors |
| `HistoryError` | `history` | An edit of a step list refers to a step that does not exist or would leave the list invalid |
| `PipelineFormatError` | `pipeline_io` | A file is not a Databroom pipeline, or it was written by a newer version |
| `SnapshotError` | `snapshots` | A snapshot is missing or its content is not the one recorded (SHA-256) |
| `UntrustedPickleError` | `file_io` | A pickle file was read without `trust_pickle=True` |
| `UntranslatableStepError` | `generators.base` | A language cannot express a step (`strict=True`); Databroom never writes different code instead |
| `UntranslatableWorkflowError` | `workflow` | The same, for a workflow (a `WorkflowError`): `problems` has every node and why |

`DatabroomFallbackWarning` (a `UserWarning`) says that polars could not read a file and pandas read it instead
(`LoadReport` has the reason). Files that do not exist raise the usual `FileNotFoundError`; unknown engine or language
names raise `ValueError`.

## Reference

<!-- reference:start -->

Generated with `python tools/gen_docs.py` from the `__all__` of each module and its docstrings.
Signatures show parameter names and defaults; the docstrings say what each one takes.

### `databroom`

The entry points: `Broom`, `CodeGenerator`, the catalog and Parquet conversion.

- class `Broom(df, load_report=None)`: Fluent DataFrame cleaning API that runs on pandas or polars.
  - `Broom.from_csv(file_source, engine='auto', polars_threshold_mb=None, **csv_kwargs)`: Create Broom from a CSV file path or uploaded file object.
  - `Broom.from_excel(file_source, sheet_name=0, engine='auto', polars_threshold_mb=None, **excel_kwargs)`: Create Broom from an Excel file.
  - `Broom.from_json(file_source, engine='auto', polars_threshold_mb=None, **json_kwargs)`: Create Broom from a JSON file.
  - `Broom.from_parquet(file_source, engine='auto', polars_threshold_mb=None, **parquet_kwargs)`: Create Broom from a Parquet file.
  - `Broom.from_pickle(file_source, trust_pickle=False, engine='auto', polars_threshold_mb=None)`: Create Broom from a pickled DataFrame.
  - `Broom.from_file(file_source, file_type=None, engine='auto', polars_threshold_mb=None, **kwargs)`: Smart factory method - auto-detects file type (csv, excel, json, parquet) and engine.
  - `Broom.engine` (property): Engine of the current DataFrame: 'pandas' or 'polars'.
  - `Broom.load_report` (property): How the file was read (engine and why, file type, separator, a fallback to pandas); None when this Broom was made from a DataFrame.
  - `Broom.original_shape` (property): (rows, columns) of the data as it was read, before any step.
  - `Broom.get_df(as_=None)`: Return the current DataFrame (optionally converted: as_='pandas' or 'polars').
  - `Broom.to_pandas()`: Return the current DataFrame as pandas.
  - `Broom.to_polars()`: Return the current DataFrame as polars.
  - `Broom.save(path, compression='zstd')`: Save the current DataFrame; format from the extension (.csv, .xlsx, .json, .parquet).
  - `Broom.to_clipboard(excel=True)`: Copy the current DataFrame to the system clipboard (tab separated).
  - `Broom.to_parquet(path, compression='zstd')`: Save the current DataFrame as Parquet and return the path.
  - `Broom.save_temp_parquet(path=None)`: Keep the temporary Parquet created by the Parquet bridge (polars fallback).
  - `Broom.convert_to_parquet(input_path, output_path=None, engine='auto', compression='zstd', threshold_mb=None, **read_kwargs)`: Convert a CSV / Excel / JSON / Parquet / pickle file to Parquet and return the output path.
  - `Broom.get_history()`: Return the complete history of operations performed.
  - `Broom.reset()`: Reset the DataFrame to its initial state.
  - `Broom.can_step_back()`: Check if step back is possible.
  - `Broom.step_back()`: Step back to the previous DataFrame state.
  - `Broom.rewind(steps)`: Go back to the state after the first ``steps`` steps (0: the original data), forgetting the rest.
  - `Broom.at(steps)`: Another Broom with the state after the first ``steps`` steps (0: the original data) and those steps as its history. This one does not change, and both share the memory of what they have in common.
  - `Broom.limit_states(max_mb)`: Limit the memory of the earlier states kept for ``step_back``, ``rewind`` and ``at`` (None: no limit, the default). The original data and the current state are always kept, besides the limit. Over it the oldest states are released and computed again when needed: results are the same, going back to them takes longer. With a limit, do not change the DataFrame of ``get_df()`` in place.
  - `Broom.save_pipeline(path='pipeline.json')`: Save the data pipeline from a Broom instance. Return True if successful.
  - `Broom.load_pipeline(path)`: Load data into a Broom instance.
  - `Broom.load_pipeline_document(path)`: Load a pipeline file as a full v2 document (steps + dataset sources).
  - `Broom.run_pipeline(loaded_history=False, path='pipeline.json', trust_code=False)`: Re-run a saved pipeline (file path, steps list or v2 document) from the original data.
  - `Broom.apply(operation_name, /, *args, **params)`: Run any registered operation by name: broom.apply("filter_rows", where="age >= 18").
  - `Broom.apply_function(function, /, **params)`: Run your own function as a step: ``broom.apply_function(clean_phone, column="phone")``.
  - `Broom.add_dataset(alias, source, **read_options)`: Register a named dataset for multi-table operations (join, concat, reconcile, referential checks). ``source`` is a DataFrame, a Broom or a file path (the path is saved with the pipeline so it can be reloaded).
  - `Broom.datasets` (property): Named datasets: {alias: DataFrame} (sources and results stored with output=...).
  - `Broom.dataset_sources()`: The registered source datasets as the ``datasets`` section of a pipeline file writes them: ``{alias: {"path", "file_type"?, "read_options"?, "sha256"?}}``, ``{}`` for a DataFrame given as it is. Results stored with ``output=...`` are left out. A copy: changing it changes nothing here.
  - `Broom.remove_dataset(alias)`: Forget a source dataset registered with :meth:`add_dataset` or :func:`databroom.core.execution.register_datasets`; nothing happens when ``alias`` is not registered.
  - `Broom.get_dataset(alias)`: Return a named dataset (e.g. a validation report stored with output=...).
  - `Broom.validation_results` (property): Datasets produced by validation operations ({alias: DataFrame}).
  - one method per operation, `Broom.<operation>(...)`: see [operations.md](operations.md)
- class `CodeGenerator(language)`: Writes the code of a history in one language: Databroom, pandas, polars, R or SQL Server.
  - `CodeGenerator.function_defaults` (property): Default parameter values of every operation (from the registry).
  - `CodeGenerator.load_history(history, datasets=None)`: Load the history to translate.
  - `CodeGenerator.translate(strict=True)`: Return (body, state) for the loaded history.
  - `CodeGenerator.untranslatable_steps()`: [(step, operation, reason)] for the loaded history (does not raise).
  - `CodeGenerator.generate_code(strict=True)`: Generate the code of the steps (without the script header / loading code).
  - `CodeGenerator.render_script(data_filename=None, engine=None, strict=True, source=None, **options)`: Generate the complete script.
  - `CodeGenerator.render_notebook(data_filename=None, engine=None, strict=True, source=None, title=None, **options)`: The script of :meth:`render_script` as a Jupyter notebook (nbformat 4 JSON text).
  - `CodeGenerator.export_code(filename, data_filename=None, engine=None, strict=True, **options)`: Write the complete script to ``filename``.
- `catalog()`: The 44-item functional coverage catalog (see databroom.core.catalog).
- `convert_to_parquet(input_path, output_path=None, engine='auto', compression='zstd', threshold_mb=None, **read_kwargs)`: Convert a CSV / Excel / JSON / Parquet / pickle file to Parquet and return the output path.

### `databroom.custom`

Types for the parameters of your own functions (see :mod:`databroom.core.custom`):

- `Column`: alias of `str`
- `Columns`: type `List[str]`
- `NewColumn`: alias of `str`

### `databroom.core`

The engine's entry points (`Broom` and `convert_to_parquet` are also in `databroom`).

- `Broom`: the same as `databroom.Broom`
- `convert_to_parquet`: the same as `databroom.convert_to_parquet`
- warning `DatabroomFallbackWarning` (UserWarning): Emitted when polars could not read a file and the Parquet bridge was used.
- class `LoadReport(engine, reason, file_type, size_bytes=None, source_name=None, fallback_used=False, fallback_reason=None, temp_parquet_path=None, separator=None)`: Describes how a file was loaded.
  - `LoadReport.size_label` (property): The file size as text (``format_size``).
  - `LoadReport.summary()`: One line: source, size, engine and why that engine.
  - `LoadReport.fallback_message()`: What to tell the user when the Parquet bridge was used (empty text otherwise).

### `databroom.core.engine`

Engine selection and backend-agnostic DataFrame helpers.

- `PANDAS` = `'pandas'`
- `POLARS` = `'polars'`
- `AUTO` = `'auto'`
- `VALID_ENGINES` = `('auto', 'pandas', 'polars')`
- `DEFAULT_POLARS_THRESHOLD_MB` = `50.0`
- `THRESHOLD_ENV_VAR` = `'DATABROOM_POLARS_THRESHOLD_MB'`
- `get_threshold_mb(threshold_mb=None)`: Resolve the polars size threshold: explicit value > env var > default.
- `get_file_size_bytes(source)`: Return the size in bytes of a file path or file-like object (None if unknown).
- `normalize_engine(engine)`: Validate and normalize an engine name.
- `select_engine(source, engine='auto', threshold_mb=None, file_type=None)`: Decide which engine to use for a file.
- `format_size(size_bytes)`: Human readable file size.
- `is_pandas(df)`: Whether ``df`` is a pandas DataFrame.
- `is_polars(df)`: Whether ``df`` is a polars DataFrame.
- `is_dataframe(df)`: Whether ``df`` is a pandas or a polars DataFrame.
- `detect_backend(df)`: ``"pandas"`` or ``"polars"`` (ValueError for anything else).
- `copy_df(df)`: An independent copy of a DataFrame: changing one never changes the other.
- `shape(df)`: (rows, columns).
- `columns(df)`: Column names, in order.
- `column_dtypes(df)`: One dtype string per column, in column order (engine-native names).
- `schema(df)`: Column name -> dtype string (engine-native names), in column order.
- `is_empty(df)`: Whether the table is empty (pandas ``DataFrame.empty``, polars ``is_empty()``).
- `missing_counts(df)`: Missing values per column (null + NaN, matching pandas isnull()).
- `total_missing(df)`: Missing cells in the whole table (null + NaN).
- `percent_missing(df)`: Average percentage of missing cells (same formula as df.isnull().mean().mean() * 100).
- `memory_bytes(df)`: Memory the data uses, in bytes (pandas ``memory_usage(deep=True)``, polars ``estimated_size()``).
- `duplicate_count(df)`: Rows that repeat an earlier row (as pandas ``duplicated().sum()``).
- `dtype_summary(df)`: Number of columns of each dtype (engine-native names).
- `head(df, n=5)`: The first ``n`` rows.
- `to_pandas(df)`: The table as a pandas DataFrame (a pandas one is returned as is).
- `to_polars(df)`: The table as a polars DataFrame (a polars one is returned as is).
- `convert(df, target)`: Convert a DataFrame to the target engine ('pandas' or 'polars').

### `databroom.core.file_io`

File reading / writing for both engines, Parquet conversion, and the "Parquet bridge" fallback.

- `SUPPORTED_FILE_TYPES` = `('csv', 'excel', 'json', 'parquet', 'pickle')`
- `EXTENSION_TO_TYPE` = `{'.csv': 'csv', '.json': 'json', '.jsonl': 'json', '.ndjson': 'json', '.parquet': 'parquet', '.pickle': 'pickle', '.pkl': 'pickle', '.pq': 'parquet', '.tsv': 'csv', '.txt': 'csv', '.xls': 'excel', '.xlsx': 'excel'}`
- `JSON_LINES_EXTENSIONS` = `('.ndjson', '.jsonl')`
- `PARQUET_COMPRESSIONS` = `('zstd', 'snappy', 'gzip', 'lz4', 'brotli', 'none')`
- `TAKE` = `('first', 'last', 'random')`
- `PICKLE_WARNING` = `'Pickle files can execute arbitrary code when they are loaded. Only open pickle files that you created yourself or that come from a source you trust.'`
- `DatabroomFallbackWarning`: the same as `databroom.core.DatabroomFallbackWarning`
- exception `UntrustedPickleError` (ValueError): A pickle file was read without trust_pickle=True.
- `LoadReport`: the same as `databroom.core.LoadReport`
- `read_file(source, file_type=None, engine='auto', threshold_mb=None, nrows=None, take='first', seed=0, **kwargs)`: Read a CSV / Excel / JSON / Parquet file (path or file-like object).
- `write_file(df, path, compression='zstd')`: Write a pandas or polars DataFrame; the format is taken from the extension.
- `count_rows(source, file_type=None, **read_options)`: Number of data rows of a file without loading it, or ``None`` when that is not possible.
- `row_positions(total, nrows, take='first', seed=0)`: Positions, in order, of the rows that ``read_file(nrows=, take=, seed=)`` gives of a file of ``total`` rows.
- `detect_file_type(source)`: Detect the file type from the file name / path extension.
- `is_delimited(name)`: True for delimited text files (.csv, .tsv, .txt).
- `sniff_separator(source, default=',', peek_bytes=65536)`: Detect the separator of a delimited text file from its first lines.
- `default_separator(source)`: Separator to use for a delimited file when none is given (None = pandas default, comma).
- `mixed_columns(df)`: Columns of a pandas table with values that a Parquet column cannot hold together, such as numbers and text: :func:`make_arrow_safe` (so every Parquet file Databroom writes) stores them as text.
- `read_pickle_table(source, trust_pickle=False)`: The pandas or polars table of a pickle file, of the library it was saved with (only with explicit trust).
- `convert_to_parquet`: the same as `databroom.convert_to_parquet`
- `save_parquet_copy(temp_path, destination)`: Copy a (temporary) Parquet file to a permanent destination.
- `default_parquet_path(input_path)`: Where :func:`convert_to_parquet` writes by default: the same name with ``.parquet`` (``_converted.parquet`` when the input already is one).
- `to_parquet_bytes(df, compression='zstd')`: Serialize a pandas or polars DataFrame to Parquet bytes (for downloads).
- `to_csv_bytes(df)`: The table as UTF-8 CSV bytes, without the index (for downloads); dates as :func:`write_file` writes them.
- `to_clipboard(df, excel=True)`: Copy a DataFrame to the system clipboard (tab separated, ready to paste in Excel).

### `databroom.core.folders`

The data files of a folder: find them, and read them together.

- class `DataFile(path, relative_path, file_type, size_bytes, modified)`: A file of a folder that Databroom can read.
  - `DataFile.name` (property): The file name, without its folder.
- class `FolderScan(folder, files=<factory>, truncated=False, unreadable=<factory>)`: What :func:`scan_folder` found.
- class `FolderLoad(folder, brooms=<factory>, errors=<factory>)`: What :func:`read_folder` read. Both dictionaries go by the relative path of the file.
- `scan_folder(folder, recursive=False, file_types=None, pattern=None, limit=None, stop=None)`: The files of a folder that Databroom can read, by their extension. No file is opened.
- `read_folder(folder, files=None, recursive=False, file_types=None, pattern=None, options=None, file_options=None, engine='auto', errors='raise')`: Read the data files of a folder, each one into its own Broom.

### `databroom.core.registry`

Operation registry: the single source of truth for every operation databroom can run.

- `REQUIRED`: alias of `_empty`
- `TRANSFORM` = `'transform'`
- `INTEGRATION` = `'integration'`
- `VALIDATION` = `'validation'`
- `KINDS` = `('transform', 'integration', 'validation')`
- `CATEGORIES` = `{'aggregation': 'Aggregation', 'cleaning': 'Cleaning', 'integration': 'Integration', 'io': 'Input and output', 'selection': 'Selection', 'standardization': 'Standardization', 'structure': 'Structure', 'time_series': 'Time series', 'transformation': 'Transformation', 'validation': 'Validation'}`
- `PARAM_KINDS` = `('column', 'columns', 'new_column', 'int', 'float', 'bool', 'str', 'choice', 'mapping', 'list', 'condition', 'expression', 'dataset', 'datasets', 'any')`
- exception `OperationError` (ValueError): Invalid operation or parameters (raised before anything is executed).
- class `Param(name, kind='any', default, help='', choices=(), nullable=False, min=None, max=None, must_exist=True, validator=None, ui=<factory>)`: Schema of one operation parameter.
  - `Param.required` (property): Whether the parameter has no default.
  - `Param.to_dict()`: Serializable description (for the CLI, GUI and documentation).
- class `OperationSpec(name, func, impl, category, params, kind='transform', summary='', legacy=False, order_sensitive=False, expand=None, supports_output=False, example=None, resolve=None, dataset_refs=None, row_local=False, internal=False, prepare=None, recorded=None, row_local_for=None, on_sample=None)`: Description of one operation.
  - `OperationSpec.is_row_local(params=None)`: ``row_local`` of the operation with these (already checked) parameters.
  - `OperationSpec.is_preset` (property): Whether the operation expands into other operations.
  - `OperationSpec.param_names` (property): Names of the parameters, in order.
  - `OperationSpec.param(name)`: The parameter called ``name`` (KeyError when there is none).
  - `OperationSpec.defaults()`: Default value of each optional parameter.
  - `OperationSpec.dataset_params()`: The parameters that name other datasets.
  - `OperationSpec.describe()`: Serializable description of the operation and its parameters (for interfaces and documentation).
  - `OperationSpec.bind(args, kwargs)`: Bind positional and keyword arguments to parameter names.
  - `OperationSpec.normalize(df, args=(), kwargs=None, datasets=None)`: Validate and normalize parameters before execution.
  - `OperationSpec.call_kwargs(record, datasets=None, engine=None)`: Turn recorded parameters into implementation kwargs (aliases -> DataFrames).
- `get(name)`: The operation called ``name`` (OperationError when there is none).
- `exists(name)`: Whether an operation called ``name`` is registered (internal ones included).
- `names()`: Names of the catalog's operations (without the internal ones, see ``OperationSpec.internal``).
- `all_operations(category=None, include_legacy=True)`: The catalog's operations (internal ones left out) in category order; ``category`` keeps one category.
- `by_category(include_legacy=True)`: The catalog's operations grouped by category (categories without operations left out).
- `expand_fully(name, params)`: Expand a preset (recursively) into base operations; base operations map to themselves.

### `databroom.core.execution`

Execution helpers for interfaces that keep a dataset's steps outside a :class:`~databroom.core.broom.Broom` (for example the Databroom GUI, which stores them in a project manifest).

- `DEFAULT_SAMPLE_ROWS` = `1000`
- `DISABLED` = `'disabled'`
- `ERROR` = `'error'`
- `NOT_RUN` = `'not_run'`
- `OK` = `'ok'`
- class `StepCheck(index, function, status, message=None, columns=None)`: How one step of a list behaves (see :func:`check_steps`).
  - `StepCheck.to_dict()`: The check as JSON data.
- exception `StepExecutionError` (ValueError): A step could not run. ``index`` is its 0-based position in the list given.
- class `StepPreview(df, step, total_rows, sample_rows, row_local, output=None)`: Result of :func:`preview_step`.
  - `StepPreview.sampled` (property): True when the preview did not use every row.
  - `StepPreview.approximate` (property): True when the sample may not show what the full run gives for those rows.
- class `StepsCheck(steps, total_rows, sample_rows)`: Result of :func:`check_steps`.
  - `StepsCheck.ok` (property): Whether no step failed.
  - `StepsCheck.first_error` (property): Index of the first failing step, or ``None``.
  - `StepsCheck.sampled` (property): True when the check did not use every row: a step may still fail (or pass) on the full data.
  - `StepsCheck.to_dict()`: The checks as JSON data.
- `check_steps(data, steps, start=0, sample_rows=1000)`: Run ``steps[start:]`` on a copy of the first rows of ``data`` and report, for each step, whether it runs and which columns it leaves. ``data`` is never changed and nothing is recorded.
- `preview_step(data, function, args=(), kwargs=None, sample_rows=1000)`: Run one operation on the first ``sample_rows`` rows of ``data`` without changing it or recording anything.
- `register_datasets(broom, datasets)`: Register named datasets on ``broom`` for the steps that reference them (``join(other=...)``, ``concat(others=...)``, ``reconcile(other=...)``).
- `run_steps(broom, steps, until=None, start=0, datasets=None)`: Run ``steps`` in order on ``broom`` (each one is recorded in its history).

### `databroom.core.pipeline_io`

Pipeline JSON persistence.

- `FORMAT_NAME` = `'databroom-pipeline'`
- `FORMAT_VERSION` = `2`
- `STEP_KEYS` = `('function', 'args', 'kwargs')`
- exception `PipelineFormatError` (ValueError): The pipeline file is not valid JSON or not a databroom pipeline.
- `normalize_record(rec)`: Convert numpy scalars / tuples into plain JSON values.
- `clean_step(record)`: Keep only the reproducible part of a history record, and its comment.
- `build_document(history, datasets=None)`: The pipeline document (format v2) of a history: its steps and the datasets they read.
- `save_pipeline(history=None, path='pipeline.json', datasets=None)`: Save a pipeline (v2 format). Returns True if successful.
- `migrate(document)`: Return a v2 document from a v1 list or a v2 dict (validating the structure).
- `load_pipeline_document(path)`: Load a pipeline file (v1 or v2) as a v2 document.
- `load_pipeline(path)`: Load the steps of a pipeline file (v1 or v2). Kept for backward compatibility.

### `databroom.core.history`

Editing a dataset's linear history as a list of steps.

- class `HistoryChange(steps, first_affected)`: Result of a history edit.
  - `HistoryChange.changed` (property): Whether the edit changed any step.
- exception `HistoryError` (ValueError): A history edit refers to a step that does not exist or gives an invalid step.
- `first_difference(old, new)`: Index of the first step at which ``old`` and ``new`` may give a different state. Only ``function``, ``args``, ``kwargs`` and ``enabled`` are compared. Returns ``len(new)`` when every state of ``new`` is also a state of ``old`` (identical lists, or ``new`` only drops trailing steps).
- `insert_step(steps, index, step)`: Insert ``step`` so that it becomes ``steps[index]`` (``index == len(steps)`` appends).
- `move_step(steps, index, to)`: Move ``steps[index]`` so that it ends up at position ``to``.
- `remove_step(steps, index)`: Remove ``steps[index]``.
- `replace_step(steps, index, step)`: Give ``steps[index]`` the ``function``, ``args`` and ``kwargs`` of ``step`` (for example after editing its parameters). The other keys of the existing step (``enabled``, an id...) are kept unless ``step`` sets them.
- `set_enabled(steps, index, enabled)`: Enable or disable ``steps[index]``; a disabled step is kept but not run.
- `truncate(steps, count)`: Keep only the first ``count`` steps (for example to replace the steps after an earlier state).

### `databroom.core.snapshots`

Snapshots: a dataset state frozen in a Parquet file.

- `FILE_TYPE` = `'parquet'`
- `SUFFIX` = `'.parquet'`
- exception `SnapshotError` (ValueError): A snapshot file is missing, unreadable or not the one that was recorded.
- class `SnapshotInfo(path, sha256, rows, columns, schema=<factory>, engine='pandas')`: What :func:`write_snapshot` wrote: enough to check and describe the file later.
  - `SnapshotInfo.to_dict()`: The snapshot's details as JSON data.
  - `SnapshotInfo.source(path=None)`: The dataset source for a pipeline document (``path`` overrides the stored one, for example to make it relative to the pipeline file).
- `file_sha256(path)`: SHA-256 (hex) of a file's bytes.
- `write_snapshot(df, path, compression='zstd')`: Write ``df`` (pandas or polars) to the Parquet file ``path`` and describe it.
- `verify_snapshot(path, sha256)`: Raise :class:`SnapshotError` unless ``path`` exists and has the SHA-256 ``sha256``.
- `load_snapshot(path, sha256=None, engine=None)`: Read a snapshot written by :func:`write_snapshot`.

### `databroom.core.custom`

Your own Python functions as operations.

- `OPERATION` = `'custom_function'`
- `Column`: alias of `str`
- `Columns`: type `List[str]`
- `NewColumn`: alias of `str`
- class `FunctionDefinition(name, title, description, engine, params=<factory>, line=1, source='')`: What the text of a function says about it.
  - `FunctionDefinition.sha256` (property): SHA-256 of the function's text (:func:`digest`).
  - `FunctionDefinition.spec()`: The function as an operation (not registered), to check its parameters like any other's.
  - `FunctionDefinition.describe()`: Serializable description, like the one of the other operations, plus its texts and engine.
- exception `DefinitionError` (OperationError): The text is not a function that can be used as an operation. ``line`` says where (1-based), if known.
- exception `CodeNotAllowedError` (OperationError): The step runs a user's own Python code and nobody allowed it.
- exception `CustomFunctionError` (OperationError): The function failed. ``line`` is the line of its text (1-based), ``details`` the Python traceback.
- `read_definition(source, name=None)`: Read the function a text defines, without running it.
- `run_function(df, source, params=None, name=None)`: Run a function's text here and now on ``df`` and return the table it gives, in the engine of ``df``.
- `load_function(source, name=None)`: The function object a text defines. It remembers its text, so ``broom.apply_function`` can save it.
- `same_table(a, b)`: Whether two results are the same table (columns, types and values).
- `use_runner(runner)`: Allow the users' functions of this block, run by ``runner``.
- `trusted()`: Allow the users' functions of this block and run them in this process.
- `allowed()`: Whether the users' functions can run now (some runner is in use).
- `code_in_steps(steps)`: The users' functions that a list of steps would run, each text once: ``[{"name", "source", "sha256", "steps": [positions]}]`` (0-based). Use it to show them before allowing them. Nothing runs.
- `digest(source)`: SHA-256 of the text: the same text gives the same digest whatever its line ends are.
- `normalize_source(source)`: The text as it is kept: LF line ends, no byte order mark, one line end at the end.
- `source_of(func)`: The text of a function object, complete: with the imports, constants and helper functions of its module that it uses.
- `as_source(function)`: (text, name) of a function given as an object, as the path of a ``.py`` file or as text.
- `prepare_step(df, params)`: Check a ``custom_function`` step against the function's signature, before running anything.

### `databroom.core.macros`

Macros: several steps saved as one operation, without any code.

- `OPERATION` = `'macro'`
- `FORMAT_NAME` = `'databroom-macro'`
- `FORMAT_VERSION` = `1`
- `PROBLEMS` = `{'cells': 'it changes cells or rows by their position, which only makes sense in the data where they were chosen', 'datasets': 'it uses another dataset', 'output': 'it stores its result as another dataset', 'own': "it is a user's own operation", 'unknown': 'the operation is not available'}`
- exception `MacroError` (OperationError): The document is not a usable macro.
- class `MacroDefinition(name, title, description, steps, params, targets, document=<factory>)`: A macro document, checked.
  - `MacroDefinition.row_local` (property): Whether every step of the macro works row by row (see ``OperationSpec.row_local``).
  - `MacroDefinition.spec()`: The macro as an operation (not registered), to check its parameters like any other's.
  - `MacroDefinition.describe()`: Serializable description, like the one of the other operations, plus its texts and steps.
  - `MacroDefinition.expand(values=None)`: The macro's steps with the values of its fields in place.
- `read_macro(document)`: Check a macro document and read it. Nothing runs.
- `step_problem(step)`: Why ``step`` cannot be part of a macro: a key of :data:`PROBLEMS`, or ``None`` when it can.
- `propose_fields(steps)`: The fields a macro made of ``steps`` could ask for, in order: ``[{"name", "kind", "value", "ask", "targets": [{"step", "param"}]}]``.
- `prepare_step(df, params)`: Check a ``macro`` step before running anything.

### `databroom.core.profiling`

Profile: the schema of a DataFrame and basic statistics of each column.

- `CATEGORIES` = `('integer', 'float', 'boolean', 'datetime', 'text', 'category', 'mixed', 'other')`
- class `ColumnProfile(name, dtype, category, missing, missing_percent, unique, min=None, max=None, mean=None, top=<factory>)`: One column. Values (``min``, ``max``, ``top``) are JSON scalars: numbers, booleans, or text (ISO for dates; ``"inf"`` / ``"-inf"`` for infinite numbers).
- class `DataProfile(engine, rows, total_columns, missing, missing_percent, duplicate_rows, memory_bytes, columns=<factory>)`: What :func:`profile_data` returns.
  - `DataProfile.to_dict()`: The profile as JSON data.
- `profile_data(data, top=5)`: Schema and basic statistics of ``data`` (a Broom or a DataFrame), which is not changed.

### `databroom.core.guides`

Interactive guides: a plain-language explanation and runnable scenarios for every operation.

- class `Guide(name, title, what, when, data, scenarios, columns=None, tips=<factory>, datasets=<factory>, replacement=None)`: Explanation of an operation: title, what it does, when to use it, tips and runnable scenarios.
  - `Guide.spec` (property): The operation the guide explains.
  - `Guide.frame()`: The demo table the scenarios run on.
  - `Guide.data_label(lang='en')`: Name of the demo table, in ``lang``.
  - `Guide.translated(lang)`: A copy with the texts in ``lang`` (parameters and data are language independent).
- class `Scenario(label, params, note='', fails=False)`: A runnable example of an operation: its parameters, a note and whether it is meant to fail.
- class `RunResult(before, after=None, output=None, result=None, error=None, broom=None, params=<factory>)`: What :func:`run` returns: the data before and after the step, its result or its error.
- class `FrameDiff(new_columns, removed_columns, changed=None, removed_rows=None, added_rows=None, reordered=False, reshaped=False, renamed=<factory>, columns_moved=False, mixed=False)`: What a step changed (:func:`compare_frames`).
  - `FrameDiff.changed_cells` (property): Number of cells whose value changed.
  - `FrameDiff.summary(before, after, lang='en', colors=True)`: What changed, one line each. ``colors`` adds where the change is highlighted in the GUI.
- `GUIDES`: operation id -> its `Guide`
- `GUIDES_LIST`: every `Guide`, in the order of the catalog
- `PARAM_KIND_LABELS` = `{'any': 'value', 'bool': 'yes / no', 'choice': 'option', 'column': 'column', 'columns': 'list of columns', 'condition': 'condition', 'dataset': 'dataset (alias)', 'datasets': 'datasets (alias)', 'expression': 'expression', 'float': 'number', 'int': 'integer', 'list': 'JSON list', 'mapping': 'JSON dictionary', 'new_column': 'new column name', 'str': 'text'}`
- `get_guide(name, lang='en')`: The guide of an operation, translated to ``lang`` (None when it has none).
- `param_help(param, lang='en')`: Help of a parameter: its own help, else the shared one.
- `run(name, params, data=None, datasets=None, engine='pandas')`: Apply one operation to the guide's demo data (or ``data``) without touching anything else.
- `compare_frames(before, after, reshaped=False)`: Describe what a step changed (pandas or polars frames).
- `demo_frame(name, columns=None)`: One of the demo tables of the guides (a key of ``DATA``), optionally only some columns.
- `extra_datasets()`: Other tables available to joins, concatenations, reconciliations and referential checks.

### `databroom.core.cells`

Single cells, for interfaces that show and edit a table (public API).

- `cell_value(df, row, column)`: Exact value of one cell as a JSON scalar (``None`` for missing values, ISO text for dates).
- `parse_cell_text(df, column, text)`: Value of the type of ``column`` from text typed or pasted by the user.
- `cell_parser(df, column)`: :func:`parse_cell_text` for many values of one column (the column type is read once).

### `databroom.i18n`

Interface languages.

- `DEFAULT` = `'en'`
- `LANGUAGES` = `{'en': 'English', 'es': 'Español'}`
- `normalize(lang)`: A supported language code ('es-CO' -> 'es'); anything else falls back to English.
- `messages(lang)`: The translation table of a language (empty for English).
- `t(text, lang='en', **kwargs)`: Translate English ``text`` into ``lang`` and fill its placeholders (only when given).
- `has(text, lang)`: Whether ``text`` has a translation in ``lang`` (English always has it).
- `category_label(key, lang='en')`: Display label of an operation category.

### `databroom.generators`

`CodeGenerator` (see `databroom.generators.base`).

- `CodeGenerator`: the same as `databroom.CodeGenerator`

### `databroom.generators.base`

Code generation from a pipeline history.

- `CodeGenerator`: the same as `databroom.CodeGenerator`
- exception `UntranslatableStepError` (ValueError): Raised by strict generation when some steps cannot be translated.
- `LANGUAGE_LABELS` = `{'broom': 'Python (Databroom)', 'pandas': 'Python (pandas)', 'polars': 'Python (polars)', 'r': 'R (tidyverse)', 'tsql': 'SQL Server (T-SQL)'}`
- `READ_OPTIONS` = `('sep', 'encoding', 'sheet_name')`
- `resolve_language(language)`: Target id (``broom``, ``pandas``, ``polars``, ``r``, ``tsql``) of a language name or alias (ValueError when unknown).

### `databroom.workflow`

Workflows: graphs of data operations kept in a JSON file (format ``databroom-workflow``).

- `FORMAT_NAME` = `'databroom-workflow'`
- `FORMAT_VERSION` = `1`
- `PARAMETER_TYPES` = `('float', 'integer', 'string', 'bool', 'date')`
- `EXECUTION_MODES` = `('manual', 'hybrid', 'reactive')`
- `ERROR_POLICIES` = `('fail_fast', 'fail_branch')`
- `ENGINES` = `('inherit', 'auto', 'pandas', 'polars')`
- `CACHE_POLICIES` = `('auto', 'memory', 'disk', 'off')`
- class `WorkflowDefinition(document)`: A valid workflow document. It keeps its own copy and gives copies, so it cannot be changed from outside.
  - `WorkflowDefinition.document` (property): The whole document, as :func:`save_workflow` writes it.
  - `WorkflowDefinition.id` (property): The workflow's stable id.
  - `WorkflowDefinition.name` (property): The workflow's name.
  - `WorkflowDefinition.nodes` (property): The nodes of the graph.
  - `WorkflowDefinition.edges` (property): The connections between the nodes.
  - `WorkflowDefinition.parameters` (property): The declared parameters.
- exception `WorkflowError` (ValueError): A workflow cannot be read, checked or run. ``code`` says why (``invalid_format``, ``unsupported_version``, ``duplicate_id``, ``incompatible_type``, ``cycle``, …); ``node_id`` and ``edge_id`` which node and connection, when it is about one.
- `parse_workflow(document)`: Check a workflow document (a dictionary) and give it as a :class:`WorkflowDefinition`.
- `load_workflow(path)`: Read a workflow file. A newer format version raises ``unsupported_version``; the file is never changed.
- `save_workflow(workflow, path)`: Write a workflow file. It is written apart and then moved into place, so a failure leaves the previous one.
- `new_workflow(name)`: An empty workflow with a new id.
- `workflow_schema()`: The JSON Schema of the workflow file, for other programs. :func:`parse_workflow` checks more than it can say.
- `SCOPES` = `('all', 'until', 'selection', 'branch')`
- `check_graph(workflow, node_ids=None)`: Every problem of the graph, or of ``node_ids`` and the connections into them: nodes that are not supported or badly configured, unknown ports, incompatible types, missing or repeated connections, values that do not fit where they go and cycles, also inside the loops (``inside``: which of the nodes in there). An empty list: it can run, once its sources have data and its parameters a value. (What does not stop it but may not be what was meant is in :func:`graph_notices`.)
- `validate_graph(workflow, node_ids=None)`: Raise the first problem of :func:`check_graph`.
- `plan_nodes(workflow, *, scope='all', targets=())`: The nodes to run, each after those it depends on; ties go by id, so the order does not depend on the file.
- `descendants(workflow, node_ids)`: The nodes that depend on ``node_ids``, directly or not. A node with a snapshot depends on none.
- `input_edges(workflow, node_id)`: The connections into a node, by port; those of one port in their ``order``.
- `describe_nodes()`: The node kinds. Those that run an operation list their ``operations`` (parameters and texts are in the operation registry); the others give their ports. ``places``: where each one can be, in the ``workflow`` or inside a ``loop``.
- `node_ports(node)`: ``{"inputs": [...], "outputs": [...]}`` of a configured node: some ports depend on its ``config``.
- `port_types()`: The port types and, for each one, the types that can be connected to it.
- `RUN_MODES` = `('full', 'preview')`
- `run_workflow(workflow, *, inputs=None, scope='all', targets=(), mode='full', sample_rows=1000, engine=None, default_engine=None, cache=None, cancel=None, base_dir=None, progress=None, error_policy=None, limits=None, default_limits=None, keep='all', interrupt=None, components=None, parameters=None, project_parameters=None, global_parameters=None, loop_rounds=None, on_round=None)`: Run a workflow, or the part of it that ``scope`` and ``targets`` need (see :func:`plan_nodes`).
- class `RunResult(run_id, workflow_id, digest, mode, scope, targets, status, nodes, outputs, source_files, seconds=0.0, started_at='', error_policy='fail_fast', engine='auto', sources=<factory>, artifacts=<factory>, parameters=<factory>, skipped_outputs=<factory>, loop=None)`: One run: ``nodes`` in the order they were planned, ``outputs`` (node id -> name) the results that can be published and ``source_files`` what was read. ``digest`` is :func:`semantic_digest` of what ran. ``status``: ``success``, ``partial`` (something failed and, with ``error_policy`` ``fail_branch``, what did not depend on it got to its end, or some rounds of a loop failed and it went on with the others), ``failed`` or ``cancelled``. ``sources``: for each source node, and each one that gave a snapshot, its ``files`` (path, bytes, when they were modified), how many ``steps`` they went through and the ``digest`` of all that, when it is known (a run with a cache). ``artifacts``: the files :func:`publish_outputs` wrote. ``parameters``: what each parameter of the workflow was worth, ``{"id", "type", "value", "level"}``, and where it came from: the ``"run"``, the ``"workflow"``, the ``"project"``, ``"global"`` (the computer) or nowhere (``None``). ``skipped_outputs`` (node id -> name): those in a branch that was not chosen, which have no result and are not published. ``loop``: of :func:`run_round`, the round it is of: ``{"node", "number", "value", "total", "values"}``, and then ``nodes`` are those inside that loop.
  - `RunResult.kept(node_id)`: Where the rows a node gave are now: ``"result"`` (this run holds them), ``"memory"`` or ``"disk"`` (the cache does, until it needs the room), or ``None``: they have to be computed again. Of a loop, those of the table that is seen when none of its outputs is asked for.
  - `RunResult.round_tables(node_id, port=None, form='dict')`: The table that each round of a loop gave to one of its outputs (its name or its port; the first one when it is not said), as a ``"dict"`` (the value of the round -> its table), a ``"list"`` or a ``"tuple"``. The errors are those of :meth:`data`, and ``invalid_request`` when that output does not have the rows of the rounds one after the other.
  - `RunResult.collection(node_id, port=None)`: The ``list``, ``tuple``, ``set`` or ``dict`` that a loop gathered, by its name or its port (the first one when it is not said). ``WorkflowError``: ``no_data``.
  - `RunResult.warnings` (property): What the nodes say that has to be looked at although they did what they had to: ``{"node_id", "code", "message"}``.
  - `RunResult.data(node_id, offset=0, limit=None, port=None, round_number=None)`: A copy of the rows a node gave, or of ``limit`` of them from ``offset``. ``port``: by which of its outputs, for an ``assert``, whose ``"report"`` is there also when it failed, and for a loop, whose tables can also be called by their name; without it, its first table, or its ``"summary"``. ``round_number``: only the rows of a round of the loop, counted from 1. ``WorkflowError``: ``no_data`` (it gave none) or ``not_kept`` (they are nowhere now; run up to that node to have them).
  - `RunResult.failing_rows(node_id, check, columns=None, offset=0, limit=None)`: The rows that do not meet a rule of an ``assert``: the one at the position ``check``, for one of its ``columns`` when it looks at several. ``WorkflowError``: ``invalid_request`` (it is not a rule about rows, or it could not be checked), ``no_data`` or ``not_kept`` (the table is nowhere now).
  - `RunResult.to_dict()`: The run as JSON data, without the tables: the record of what was done, with what and how it went.
- class `NodeRun(node_id, status, rows=None, columns=None, sample=False, approximate=False, cached=False, cached_in=None, engine=None, conversions=<factory>, seconds=0.0, code=None, message=None, failures=<factory>, fallback=None, snapshot=None, component=None, values=<factory>, value=None, decision=None, omitted_by=None, branches=None, checks=None, warnings=<factory>, shown=None, rounds=None, outputs=None, error=None)`: What happened to one node. ``sample``: its rows come from only the first rows of a source; ``approximate``: and they may not be those of the whole data, because something on the way looks at other rows (a join, an aggregation, a ranking, your own code) instead of at each row by itself. ``engine``: the one it worked in, and ``conversions`` the inputs that came in the other one, or the table given to a source: ``{"port", "node", "from", "to", "rows"}``.
  - `NodeRun.to_dict()`
  - `NodeRun.failed_rounds` (property): The rounds of a loop that failed: with some of them, what it gives is only a part.
- `publish_outputs(result, targets, *, overwrite=False, protected_paths=(), cancel=None, allow_partial=False)`: Write outputs of a successful full run. ``targets``: output node id (or unique output name) -> file, whose extension gives the format. ``allow_partial``: also those of a ``"partial"`` run, where something they do not depend on failed. Returns the keys given and what was written, which is also added to ``result.artifacts``. An output in a branch that no decision chose (``result.skipped_outputs``) has nothing to write: it is not in what is returned, and a file that is there stays as it was.
- `semantic_digest(workflow)`: Identity of what a workflow computes: its nodes, connections, parameters and engine, and the content of its snapshots. Names, positions, notes, groups and export preferences are not part of it.
- class `MemoryCache(max_bytes=536870912, disk=None)`: Results of nodes, up to ``max_bytes`` of tables in memory and, with a :class:`DiskCache`, on disk. Pass the same one to several runs: a node whose inputs and configuration did not change is not computed again. When there is no room, or the computer runs short of memory, the results that go first are those that take the least time to have again for the memory they use; what is not used any more goes too, in the end.
  - `MemoryCache.size_bytes` (property): Memory of the tables it holds (columns that several tables share are counted once).
  - `MemoryCache.clear()`: Forget what is in memory. What is on disk stays (``disk.clear()``).
  - `MemoryCache.shrink()`: Let go now of what is over ``max_bytes``, in memory and on disk: after lowering them.
- `DEFAULT_CACHE_BYTES` = `536870912`
- `collapse_to_subpipeline(workflow, node_ids, *, label=None)`: The workflow with the chain of ``node_ids`` as one subpipeline node, and that node's id. ``workflow`` is not changed. Nothing runs. Of where their results may be kept (``cache``), the new node takes the strictest.
- class `EngineChoice(engine, level)`: The engine set for a node (``auto``, ``pandas`` or ``polars``) and where: ``node``, ``dataset``, ``workflow``, ``default``, or ``None`` when nothing sets one.
- `resolve_engines(workflow, *, engine=None, default_engine=None, dataset_engines=None)`: The engine set for every node that makes a table, by node id. An output and the nodes that choose a branch or check a table give the one they get.
- `working_engine(engine, inputs)`: The engine a node works in, from the one set for it and those of its inputs in the order of its ports.
- `node_digests(workflow)`: Identity of what each node computes, by node id: its configuration, its engine and the identity of all it depends on. After a change, the nodes with another one (or a new one) are those whose results are old: the changed ones and what depends on them. A node with a snapshot is what the snapshot holds, so a change before it reaches nothing after it. A parameter counts by its value, in the nodes that use it. The contents of the files are not looked at.
- class `DiskCache(folder, max_bytes=2147483648, secret=None)`: Results kept as files in ``folder``, up to ``max_bytes``; the least recently used go first. Give it to a :class:`MemoryCache`. ``secret``: signs what it writes, and then only what it signed is used.
  - `DiskCache.usage()`: ``results`` (tables on disk) and ``bytes`` (all its files).
  - `DiskCache.clear()`: Delete its files, and only them.
  - `DiskCache.shrink()`: Delete the least recently used results until they are within ``max_bytes``.
- `DEFAULT_DISK_BYTES` = `2147483648`
- class `RunLimits(memory_mb=None, disk_mb=None, parallel=2)`: What a run may use. ``memory_mb`` and ``disk_mb`` are ``None`` when nothing sets them: the size its cache was made with.
- `DEFAULT_PARALLEL` = `2`
- `resolve_limits(workflow, *, limits=None, default_limits=None)`: The limits a run works with. ``limits``: the ones it is asked for, in place of the workflow's; ``default_limits``: what applies where the workflow sets none.
- `resolve_cache_policies(workflow)`: Where the result of each node may be kept (``auto``, ``memory``, ``disk`` or ``off``), by node id.
- `take_snapshot(result, node_id, folder, *, base_dir=None)`: Keep what a node gave in a full run as a file of ``folder``, named by its content. Returns what goes in the ``snapshot`` of the node (:func:`set_snapshot`), which also says where the table came from.
- `set_snapshot(workflow, node_id, snapshot)`: The workflow with a node frozen at ``snapshot`` (see :func:`take_snapshot`), or live again (``None``).
- `snapshot_states(workflow, *, inputs=None, base_dir=None)`: How the snapshot of each frozen node stands, by node id. Nothing is run, but the files its data would come from are read to tell whether they are the same.
- `node_fingerprint(workflow, node_id, *, inputs=None, base_dir=None, live=True)`: The fingerprint of what a node would give now if it were live, or ``None`` when it cannot be told: what goes in ``origin.fingerprint`` of a snapshot made from a table that is known to be that one. With ``live=False``, of what it gives as it is, which for a frozen node is its snapshot: what :func:`publish_table` notes. The other arguments are those of :func:`snapshot_states`.
- class `SnapshotState(outdated, missing)`: How the snapshot of a node stands. ``outdated``: the node would give something else now (its own configuration, something before it or a file changed since it was taken); ``None``: it cannot be told, because it comes from a table given in memory, or from data that is not there now. ``missing``: its file is not there.
- `publish_table(result, node_id, folder, *, allow_partial=False)`: Keep the table a node or an output gave in a successful full run as a Parquet file of ``folder``, named by its content, to use it as data outside the workflow. Returns what :func:`take_snapshot` does, with the whole ``path``. ``origin.fingerprint`` is the one :func:`node_fingerprint` gives with ``live=False`` while the node would give that same table; it is ``None`` when that will not be possible to tell, because something else was used in the place of a node that failed, some rounds of a loop failed, or a file it comes from changed after the run.
- `COMPONENT_MODES` = `('pinned', 'live')`
- `use_component(workflow, node_id, content, *, component_id=None, mode='pinned', name=None)`: The workflow with a node at a version of a component. ``workflow`` is not changed.
- `resolve_components(workflow, components)`: The workflow with each live component pinned at the version ``components`` gives for its id: what a run with them computes. The ones nobody gives stay live, and cannot run. ``workflow`` is not changed.
- `component_digest(content)`: The identity of a version of a component: SHA-256 of what it says. The paths of the data it carries and the version of databroom that wrote it are not part of it, so it is the same wherever the component is.
- `compare_components(before, after)`: What changes from a version of a component to another one of the same kind, as JSON data:
- `read_component(path)`: A version of a component from its file: a pipeline or a macro (``.json``) or a function (``.py``). Nothing in it is run. The data a pipeline carries is named by its full path.
- class `ParameterValue(id, type, value=None, level=None, code=None, message=None)`: What a parameter is worth and the ``level`` it comes from: ``"run"``, ``"workflow"``, ``"project"``, ``"global"``, or ``None`` when no level gives one, and then it is null. ``code`` and ``message``: why it cannot be used.
  - `ParameterValue.to_dict()`
- `parameter_values(workflow, *, parameters=None, project_parameters=None, global_parameters=None)`: What each parameter of the workflow is worth, in the order they are declared. One without a value, or whose value from outside is not what the workflow declares, says why in ``code``.
- `resolve_parameters(workflow, *, parameters=None, project_parameters=None, global_parameters=None)`: The workflow with the values of its parameters in the nodes that use them and as their defaults: what a run with the same arguments computes. The nodes whose values cannot be told stay as they were, and what another node gives stays bound to it. ``workflow`` is not changed. The arguments and the errors are those of :func:`parameter_values`.
- `parse_parameters(parameters)`: Check a list of declared parameters (those of a workflow, or the ones a project or a computer gives to all of them) and give a copy of it.
- `node_bindings(node)`: What a node can take from somewhere else with ``bindings``: ``params`` (``{"name", "types"}``), of its operation, function or macro, and ``names``: those its expressions use, which are columns unless they are bound. In a node that decides, in the rules of an ``assert`` about the whole table and in the text of a ``show``, every name has to be bound. Nothing when the node takes no values or what it does cannot be read.
- `graph_notices(workflow)`: What does not stop the workflow but may not be what was meant: ``choices_without_case``, a ``switch`` that looks at a parameter some of whose ``choices`` are in none of its cases (they are its ``values``). The switches inside loops too.
- `loop_body(workflow, node_id)`: What is inside a loop, as a workflow of its own: its nodes and connections, the parameters it can use (those of the workflow, and the value of the round) and how it is drawn. To look at it: it runs only as part of the loop (:func:`run_workflow`, :func:`run_round`).
- `run_round(workflow, node_id, *, targets=(), inputs=None, mode='full', sample_rows=1000, engine=None, default_engine=None, cache=None, cancel=None, base_dir=None, progress=None, limits=None, default_limits=None, interrupt=None, components=None, parameters=None, project_parameters=None, global_parameters=None, loop_rounds=None)`: Run one round of a loop to see what is inside: what the loop ``node_id`` needs, and then, of its body, ``targets`` and what they need (everything, without any); with ``targets``, the rest of the body can be unfinished. The result is about the nodes inside, with all their tables, and ``RunResult.loop`` says which round it is. Nothing of it is an output of the workflow. What does not depend on a node that fails goes on. The round is the first one, or that of ``loop_rounds``.
- `ORDER_MODES` = `('automatic', 'assisted', 'manual')`
- class `ExportOrder(mode, nodes, choices=<factory>, added=(), removed=(), moved=(), needs=<factory>)`: The order in which the nodes are written.
  - `ExportOrder.changed` (property): Whether the preference had to be put right.
  - `ExportOrder.to_dict()`: The order as JSON data.
- `export_order(workflow, *, scope='all', targets=())`: The order in which a script writes the nodes, from the preference of the workflow and what its graph is now.
- `with_export_order(workflow, mode, order=())`: The workflow with another preference for the order of its nodes in scripts. What it does does not change.
- `workflow_code(workflow, language='python', *, inputs=None, parameters=None, scope='all', targets=(), strict=True, engine=None, base_dir=None, components=None, project_parameters=None, global_parameters=None, sql_tables=None, sql_order_column=None, names=None, default_engine=None, cancel=None)`: The script that does what a workflow does, or the part of it that ``scope`` and ``targets`` need (see :func:`plan_nodes`): the code of a node has that of all it depends on.
- class `WorkflowCode(language, label, code, spans=(), problems=(), notes=(), order=<factory>, title='', variables=<factory>, parts=(), names=<factory>)`: The code of a workflow.
  - `WorkflowCode.notebook(title=None)`: The script as a Jupyter notebook (the text of an ``.ipynb`` file): a cell that prepares it all, one for each node, or for the nodes of a branch or a loop together, and one with the results. Its kernel is ``python3``, or ``ir`` for R.
  - `WorkflowCode.to_dict()`: The code and what is known of it as JSON data.
- class `CodeSpan(node, first, last, inside=None)`: The lines of a script that a node wrote: from ``first`` to ``last``, counted from 1. ``inside``: the loop it is in, whose own span has these lines too.
  - `CodeSpan.to_dict()`: The span as JSON data.
- exception `UntranslatableWorkflowError` (WorkflowError): A language (``label``: how it is called) cannot do what some nodes do. ``problems``: which ones, and why.
- `BUNDLE_SUFFIX` = `'.broomflow'`
- `bundle_workflow(workflow, path, *, base_dir=None, inputs=None, components=None, data=False, snapshots=False, extra=(), written_by=None, overwrite=False, cancel=None)`: Write a workflow to a ``.broomflow`` file, to send it or to keep it. ``workflow`` is not changed and nothing runs.
- `workflow_files(workflow, *, base_dir=None, inputs=None, components=None)`: The files with data that a workflow uses, to choose what goes in its bundle. The arguments are those of :func:`bundle_workflow`. Of each one: its ``role`` (``"data"`` or ``"snapshot"``), the ``name`` that the workflow gives it, the ``nodes`` it is for, its ``path``, its ``bytes``, whether the workflow does not run without it (``needed``), and ``refused``: why it cannot go in one (``"missing"``, ``"pickle"``) or ``None``.
- `read_bundle(path)`: Look at a bundle: what it holds, what it needs and the code it carries. Nothing is written, run or installed, and everything that can be told without unpacking its data is checked. Of a workflow, ``requires`` and ``functions`` are read from the workflow itself, not from what the bundle says of it.
- `bundled_workflow(bundle)`: The workflow of a bundle, to look at it without taking it out: its files are named as they are inside. Nothing runs.
- `extract_bundle(path, folder, *, cancel=None)`: Take the files of a bundle out to ``folder``, which is new or empty, and check each one. When something is wrong nothing is left there. The file to start with is ``folder / bundle.main``: of a workflow, one that :func:`load_workflow` reads and :func:`run_workflow` runs with ``base_dir=folder``.
- class `Bundle(source, kind, name, main, files, created_at='', written_by=<factory>, requires=(), functions=(), python=None, packages=())`: What a bundle says it holds. ``requires``: what it needs and does not have (``kind``: ``data``, ``snapshot``, ``component`` or ``parameter``, and its ``name``). ``functions``: the code of users it carries, by ``name`` and ``sha256``. ``python`` and ``packages``: what that code was used with.
  - `Bundle.size_bytes` (property): What its files take once they are taken out.
  - `Bundle.read(path, max_bytes=20000000)`: One of its files, checked, without taking it out.
  - `Bundle.missing_packages()`: The ``packages`` that are not installed here. Nothing is imported.
  - `Bundle.to_dict()`: The bundle as JSON data.
- class `BundleFile(path, role, bytes, sha256)`: A file of a bundle. ``path``: its name inside, with ``/``. ``role``: what it is (``workflow``, ``data``, ``snapshot``, …).
- class `BundleItem(path, role, content, sha256=None)`: A file to put in a bundle. ``content``: its bytes, or the path of the file they are read from. ``sha256``: what they have to be, when it is known.
- `write_bundle(path, items, *, kind, name, main, requires=(), functions=(), python=None, packages=(), written_by=None, overwrite=False, cancel=None)`: Write a bundle of any kind (:func:`bundle_workflow` writes that of a workflow). It is written apart and then moved into place, so a failure leaves the file there was.
- `bundle_path(folder, name, taken=())`: A name in ``folder`` for a file called ``name`` that is not in ``taken`` and is right on every system.
- `name_problem(path)`: Why a name cannot be that of a file in a bundle (``None``: it can): it has to be one inside a folder on every system.
- `named_files(document)`: Every place where a workflow (its ``document``) names a file with data, to check them or to change their paths. A frozen node needs only that of its snapshot; the others are to go back to what it does. A path that is written alone becomes ``{"path": …}`` in the document.
- class `NamedFile`: Where a workflow names a file with data. ``role``: ``"data"`` or ``"snapshot"``. ``name``: what the workflow calls it. ``node``: the one it is for; of what is inside a loop, the loop. ``entry``: the object of the document whose ``path`` says which file it is. ``needed``: whether the workflow does not run without it.
- `used_packages(sources)`: The packages that Python code (each of ``sources``) imports, and databroom, pandas and polars, with the version of each one that is installed here (``None``: it is not): ``{"name", "module", "version"}``. The code is read, never run.

### `databroom.validation`

Compare a dataset with a reference, layer by layer: structure, types, profile, records and values.

**Provisional**: all of it may still change in any version ([compatibility.md](compatibility.md#provisional)).

- `validate(reference, working, spec, *, context=None, revisions=None, data_coverage='full')`: Compare ``working`` with ``reference`` as ``spec`` says, and tell what was found, layer by layer.
- `plan_validation(reference, working, spec, *, context=None)`: What :func:`validate` would do with these datasets now. It looks at the schema, at the number of rows and, for a full run, at the first rows, to tell how much memory putting them together takes. A mapping with columns that are not there is refused (``invalid_mapping``), because every layer depends on it; a problem with the key is only told.
- class `ExecutionPlan(mode, steps, engine=<factory>, budget=<factory>, estimate=<factory>, diagnostics=(), *, extra=<factory>)`: What a run would do. ``engine`` says which one was asked for, at which level, and which ones are used; ``budget`` the memory and the disk that the run plans with, and where the first comes from; ``estimate`` how much there is to do. It is about the data and the memory of when it was made: a run makes its own.
  - `ExecutionPlan.to_dict()`: The JSON document, with every key.
  - `ExecutionPlan.meaning()`: The JSON document without the fields that have their default: what a digest is made of. A key that a later version adds does not change it until it is used, so a default can never change within a version.
  - `ExecutionPlan.from_dict(document)`: The object of a JSON document. Missing keys take their default; unknown ones go to ``extra``.
- class `LayerPlan(layer_id, action, strategy=None, reason='requested', message='It was asked for', *, extra=<factory>)`: What a run does with a layer (one of ``run``, ``exclude`` and ``postpone``), how (``strategy``) and why: ``reason`` is for programs and ``message`` for people.
  - `LayerPlan.to_dict()`: The JSON document, with every key.
  - `LayerPlan.meaning()`: The JSON document without the fields that have their default: what a digest is made of. A key that a later version adds does not change it until it is used, so a default can never change within a version.
  - `LayerPlan.from_dict(document)`: The object of a JSON document. Missing keys take their default; unknown ones go to ``extra``.
- `ACTIONS` = `('run', 'exclude', 'postpone')`
- `budget_from_limits(limits)`: The budget of a run from the limits of the workflows (:class:`databroom.workflow.RunLimits`, or a dictionary with ``memory_mb`` and ``disk_mb``), so that both share them. There ``0`` is to keep nothing: a run takes then the least memory it can work with, and writes nothing.
- class `SessionManager()`: The results of some sessions, and how to get more. Several threads can use it at once.
  - `SessionManager.run_binding(session, binding_id, resolver, context=None, *, mode='full', layers=('structure', 'types', 'profile', 'matching', 'content'), sample=None, project=None, reuse=True)`: Compare the states of a binding as they are now, and keep the result in the :meth:`history`.
  - `SessionManager.add(session_id, result)`: Put a result that was saved in the history of a session, where it goes by its date. The same one twice is there once.
  - `SessionManager.history(session_id, binding_id=None)`: The results of a session, or of one of its bindings, in the order in which their runs began.
  - `SessionManager.forget(session_id, run_id=None)`: Take the results of a session out, or only that of a run. Their details are of the store.
  - `SessionManager.invalidate(session, changed, dependencies)`: The ids of the bindings that a change of a state may make old: those that compare it, and those whose states are made from it. ``dependencies`` is the ``state_dependencies`` of a resolver, or a dictionary. A pinned state does not follow its dataset. It looks at no data and deletes nothing: :meth:`freshness` tells for certain.
  - `SessionManager.freshness(session, result, resolver, *, project=None)`: Whether a result is about the states and the configuration of now. It loads no data and changes nothing.
- class `StateResolver(*args, **kwargs)`: What a program that has the datasets offers, so that its states can be compared. A state that is not there raises ``missing_state``: it is never another one instead.
  - `StateResolver.resolve(ref)`: The data of a state, with its revision. It does not change while it is compared.
  - `StateResolver.revision(ref)`: The revision that :meth:`resolve` would give, without loading the data. Two different contents never have the same one, nor do all the rows and some of them. ``None``: nobody can tell.
  - `StateResolver.state_dependencies(ref)`: The other states that this one is made from, those of its own steps included. A pinned state has none: what it was made from can change and it does not.
- class `ResolvedState(ref, revision, source_identity, dataset, coverage='full')`: The data behind a :class:`StateRef`. ``coverage`` is ``sampled`` when the dataset works on some rows of its source: then no result about it is full.
- `binding_spec(session, binding_id, *, project=None, mode='full', layers=('structure', 'types', 'profile', 'matching', 'content'), sample=None)`: What a run of a binding is asked for, as the session is now. ``project`` has the tolerances of the project. Being the primary one changes no result, so it is left out.
- `cache_key(spec, revisions, options=None)`: What tells whether a result can be used again: the same question about the same data. ``options`` is whatever else can change the answer (the engine, the versions of the packages). ``None`` when the revision of a side is not known: then no result is ever used again.
- class `Freshness(status, reasons=(), *, extra=<factory>)`: Whether a result is about the data and the configuration of now. ``unavailable``: nobody can tell, because a state is not there or has no revision. The result itself never changes. The ``reasons`` have a code: ``binding_removed``, ``configuration_changed``, ``state_changed``, ``missing_state`` or ``unverifiable``.
  - `Freshness.to_dict()`: The JSON document, with every key.
  - `Freshness.meaning()`: The JSON document without the fields that have their default: what a digest is made of. A key that a later version adds does not change it until it is used, so a default can never change within a version.
  - `Freshness.from_dict(document)`: The object of a JSON document. Missing keys take their default; unknown ones go to ``extra``.
- `compare_history(old, new, *, store=None, budget=None, cancel=None)`: What changed between two results with the same reference and the same way of comparing: before and after a correction, or after two steps of a dataset.
- class `HistoryComparison(old_run, new_run, comparable, reasons=(), layers=<factory>, metrics=(), columns=<factory>, details=(), diagnostics=(), *, extra=<factory>)`: What changed from a result to another one. When it is not ``comparable`` the ``reasons`` say why, and there is nothing else. ``layers`` says how much of each can be compared: ``full``, ``partial`` (only the columns that both looked at whole) or ``not_comparable``. ``columns`` has the state of each one (:data:`COLUMN_CHANGES`).
  - `HistoryComparison.to_dict()`: The JSON document, with every key.
  - `HistoryComparison.meaning()`: The JSON document without the fields that have their default: what a digest is made of. A key that a later version adds does not change it until it is used, so a default can never change within a version.
  - `HistoryComparison.from_dict(document)`: The object of a JSON document. Missing keys take their default; unknown ones go to ``extra``.
- class `MetricChange(id, scope, status='same', old=None, new=None, delta=None, unit=None, old_denominator=None, new_denominator=None, *, extra=<factory>)`: A metric in both results. ``delta`` is the new one less the old one, for numbers. The denominators tell whether both were measured on as many things.
  - `MetricChange.to_dict()`: The JSON document, with every key.
  - `MetricChange.meaning()`: The JSON document without the fields that have their default: what a digest is made of. A key that a later version adds does not change it until it is used, so a default can never change within a version.
  - `MetricChange.from_dict(document)`: The object of a JSON document. Missing keys take their default; unknown ones go to ``extra``.
- class `DetailChange(kind, resolved=None, introduced=None, persistent=None, changed=None, not_comparable=None, reason=None, *, extra=<factory>)`: The rows of a detail that are no longer there (``resolved``), that are new (``introduced``) and that stay (``persistent``; ``changed`` are those of them whose value is another one). ``not_comparable`` are those that one of the runs did not compare, because their row had no pair or their column could not be compared: nobody mended them. They are ``None`` when they cannot be told, and ``reason`` says why.
  - `DetailChange.to_dict()`: The JSON document, with every key.
  - `DetailChange.meaning()`: The JSON document without the fields that have their default: what a digest is made of. A key that a later version adds does not change it until it is used, so a default can never change within a version.
  - `DetailChange.from_dict(document)`: The object of a JSON document. Missing keys take their default; unknown ones go to ``extra``.
- `CHANGES` = `('same', 'changed', 'not_comparable')`
- `COLUMN_CHANGES` = `('clean', 'resolved', 'introduced', 'persistent', 'not_comparable')`
- `DETAIL_KINDS` = `('matching.missing', 'matching.extra', 'content.differences')`
- `open_dataset(source, *, read_options=None, engine='auto', context=None)`: A dataset to read, from a table of pandas or polars, a ``Broom`` or the path of a file.
- `CAPABILITIES` = `('in_memory', 'streaming', 'identity')`
- `LOGICAL_TYPES` = `('integer', 'float', 'decimal', 'boolean', 'text', 'binary', 'category', 'date', 'datetime', 'time', 'duration', 'null', 'nested', 'mixed', 'other')`
- `suggest_column_maps(reference, working, *, limit=10, reference_profile=None, working_profile=None)`: Pairs for the columns that have no other with their name, best first, at most ``limit`` for each reference column. They come from how alike the names are and from the types; also from the statistics, when the profiles of both datasets are given (nothing is computed here). Columns whose values cannot be compared are never paired.
- class `MappingCandidate(reference, working, score, reasons=(), ambiguous=False, requires_confirmation=True, *, extra=<factory>)`: A pair of columns that may be the same one. ``score`` (0 to 1) orders candidates, it is not a probability. ``ambiguous``: another candidate for one of the two columns is as good.
  - `MappingCandidate.to_dict()`: The JSON document, with every key.
  - `MappingCandidate.meaning()`: The JSON document without the fields that have their default: what a digest is made of. A key that a later version adds does not change it until it is used, so a default can never change within a version.
  - `MappingCandidate.from_dict(document)`: The object of a JSON document. Missing keys take their default; unknown ones go to ``extra``.
- `analyze_key(reference, working, keys, *, context=None)`: Whether ``keys`` (``(reference, working)`` columns) tell the rows of both datasets apart, and how many keys they share. It reads every row.
- `suggest_keys(reference, working, mapping, *, max_candidates=20, max_width=2, context=None)`: Keys that tell every row of the reference apart, best first, for a person to confirm: none is ever used without being asked for. One that is repeated or missing in the working data goes after the valid ones, and its ``diagnostics`` tell it.
- class `KeyDiagnostics(keys, reference, working, common=0, only_reference=0, only_working=0, one_to_one=0, diagnostics=(), *, extra=<factory>)`: A key in both datasets, looked at on every row. ``common``, ``only_reference`` and ``only_working`` count keys; ``one_to_one`` are the common ones with a single row on each side.
  - `KeyDiagnostics.to_dict()`: The JSON document, with every key.
  - `KeyDiagnostics.meaning()`: The JSON document without the fields that have their default: what a digest is made of. A key that a later version adds does not change it until it is used, so a default can never change within a version.
  - `KeyDiagnostics.from_dict(document)`: The object of a JSON document. Missing keys take their default; unknown ones go to ``extra``.
  - `KeyDiagnostics.valid` (property): Whether it tells every row of both datasets apart.
- class `KeyQuality(rows, null_rows, distinct, repeated_keys, repeated_rows, largest_group, *, extra=<factory>)`: A key in one dataset. ``null_rows`` have a missing value in it and are in no other count; ``distinct`` are the keys, ``repeated_keys`` those of several rows, and ``largest_group`` the rows of the one with most.
  - `KeyQuality.to_dict()`: The JSON document, with every key.
  - `KeyQuality.meaning()`: The JSON document without the fields that have their default: what a digest is made of. A key that a later version adds does not change it until it is used, so a default can never change within a version.
  - `KeyQuality.from_dict(document)`: The object of a JSON document. Missing keys take their default; unknown ones go to ``extra``.
  - `KeyQuality.unique` (property): Whether it tells every row apart.
- class `KeyCandidate(keys, score, diagnostics, ambiguous=False, requires_confirmation=True, *, extra=<factory>)`: A key that may be the right one, for a person to confirm. ``score`` (0 to 1) orders candidates, it is not a probability. ``ambiguous``: another one with as many columns is as good.
  - `KeyCandidate.to_dict()`: The JSON document, with every key.
  - `KeyCandidate.meaning()`: The JSON document without the fields that have their default: what a digest is made of. A key that a later version adds does not change it until it is used, so a default can never change within a version.
  - `KeyCandidate.from_dict(document)`: The object of a JSON document. Missing keys take their default; unknown ones go to ``extra``.
- class `KeySuggestions`: The keys that were found, best first. ``complete`` is false when a limit of the search was reached: there may be others, and an empty list does not mean that there is no key.
- `resolve_tolerance(project, profile, logical_type, column_id)`: The rule for a reference column: what the project says, then the general rule of the profile, its logical type and the column itself. A level only changes the fields it gives. The profile ``strict`` takes nothing from the project.
- `effective_profile(project, profile)`: The profile with the tolerances of the project in it, as a :class:`ValidationSpec` keeps it.
- `evaluate_acceptance(layers, profile, scope=None)`: Apply the acceptance rules of ``profile`` to the metrics of ``layers``; with a ``scope``, only those about that layer or column.
- class `AcceptanceResult(status, outcomes=(), diagnostics=(), *, extra=<factory>)`: ``passed`` when every rule is, ``rejected`` when one is, ``undetermined`` otherwise. It is ``undetermined`` too when every rule passed and a part of what they are about was not looked at (``not_certified``). The ``outcomes`` have the critical rules first.
  - `AcceptanceResult.to_dict()`: The JSON document, with every key.
  - `AcceptanceResult.meaning()`: The JSON document without the fields that have their default: what a digest is made of. A key that a later version adds does not change it until it is used, so a default can never change within a version.
  - `AcceptanceResult.from_dict(document)`: The object of a JSON document. Missing keys take their default; unknown ones go to ``extra``.
- class `RuleOutcome(rule, status='undetermined', value=None, reason=None, *, extra=<factory>)`: What a rule gave. ``value`` is the metric it looked at; ``reason`` says why it is ``undetermined``.
  - `RuleOutcome.to_dict()`: The JSON document, with every key.
  - `RuleOutcome.meaning()`: The JSON document without the fields that have their default: what a digest is made of. A key that a later version adds does not change it until it is used, so a default can never change within a version.
  - `RuleOutcome.from_dict(document)`: The object of a JSON document. Missing keys take their default; unknown ones go to ``extra``.
- class `ArtifactStore(root, *, disk_bytes=None, min_free_bytes=268435456)`: A folder where runs write their details. ``disk_bytes`` limits what all of it takes, working files included; ``min_free_bytes`` is always left free. Several threads can use it at once.
  - `ArtifactStore.used_bytes` (property): What the store takes on the disk.
  - `ArtifactStore.writer(kind, *, run_id, cancel=None, disk_bytes=None)`: Something to write a detail with, block by block, inside a ``with``.
  - `ArtifactStore.write_batches(kind, batches, *, run_id, cancel=None)`: Write the blocks of a detail as they come. Nothing of it is left when they fail, the run is cancelled or there is no room (``resource_exhausted``); what was there before is not touched.
  - `ArtifactStore.write_file(kind, write, *, run_id, size, disk_bytes=None)`: A Parquet file of the cache that something else writes, of about ``size`` bytes.
  - `ArtifactStore.omitted(kind, row_count)`: The reference of a detail that could not be written.
  - `ArtifactStore.scratch(budget=None)`: Room for working files, inside a ``with``.
  - `ArtifactStore.refresh(ref)`: The reference as it is now: ``evicted`` when its file was deleted, ``persisted`` when it was kept.
  - `ArtifactStore.persist(ref)`: Keep a detail: it is not of the cache any more.
  - `ArtifactStore.running(run_id)`: While it lasts the details of the run are not evicted from this store: it may need them.
  - `ArtifactStore.evict(cache_only=True, *, run_id=None)`: Delete the details of the cache, of every run or of one, and give their ids. With ``cache_only=False``, also those that were kept. One that is being read can stay. Those of a run that has not ended (:meth:`running`) do.
  - `ArtifactStore.dataset(ref)`: A detail as a dataset, to read all of it by blocks.
  - `ArtifactStore.query(ref, *, filters=(), order=(), offset=0, limit=200)`: Some rows of a detail, and how many there are in all with those ``filters``.
- `FILTER_OPERATORS` = `('<', '<=', '>', '>=', '==', '!=', 'in', 'contains', 'is_null', 'not_null')`
- `SESSION_FORMAT` = `'databroom-validation-session'`
- `SESSION_VERSION` = `1`
- `SPEC_FORMAT` = `'databroom-validation-spec'`
- `SPEC_VERSION` = `1`
- `RESULT_FORMAT` = `'databroom-validation-result'`
- `RESULT_VERSION` = `1`
- `load_session(document)`: The session of a JSON document (a dictionary).
- `dump_session(session)`: The JSON document of a session, with every default written.
- `load_spec(document)`: The specification of a run, from its JSON document.
- `dump_spec(spec)`: The JSON document of a specification. Its :func:`canonical_digest` is the ``spec_digest`` of a result.
- `load_result(document)`: The result of a JSON document.
- `dump_result(result)`: The JSON document of a result: its summary, never the rows of its artifacts.
- `canonical_digest(document)`: SHA-256 of what a document means. The order of its keys does not matter. In a session and a specification, neither does whether a default is written; in a session, neither do its name and its ``presentation``. A key this version does not know does matter.
- `session_schema()`: The JSON Schema of a session. :func:`load_session` checks more than it can say.
- `result_schema()`: The JSON Schema of a result. :func:`load_result` also checks that it claims no more than its layers.
- class `ValidationSession(id, name=None, bindings=(), profiles=(), settings=<factory>, presentation=<factory>, *, extra=<factory>)`: The bindings and profiles of a replication. ``presentation`` is what an interface remembers (the tab, the selection): it changes no result.
  - `ValidationSession.to_dict()`: The JSON document, with every key.
  - `ValidationSession.meaning()`: The JSON document without the fields that have their default: what a digest is made of. A key that a later version adds does not change it until it is used, so a default can never change within a version.
  - `ValidationSession.from_dict(document)`: The object of a JSON document. Missing keys take their default; unknown ones go to ``extra``.
- class `SessionSettings(execution_mode='hybrid', engine='inherit', *, extra=<factory>)`: How a session runs. ``hybrid``: the quick checks after each change and the full ones when asked; ``manual``: everything when asked.
  - `SessionSettings.to_dict()`: The JSON document, with every key.
  - `SessionSettings.meaning()`: The JSON document without the fields that have their default: what a digest is made of. A key that a later version adds does not change it until it is used, so a default can never change within a version.
  - `SessionSettings.from_dict(document)`: The object of a JSON document. Missing keys take their default; unknown ones go to ``extra``.
- class `ValidationBinding(id, working, reference, profile_id='strict', mapping=None, matching=<factory>, primary=False, *, extra=<factory>)`: A working state compared with a reference. Several bindings can share either of them. Without ``mapping``, columns are compared by their exact name.
  - `ValidationBinding.to_dict()`: The JSON document, with every key.
  - `ValidationBinding.meaning()`: The JSON document without the fields that have their default: what a digest is made of. A key that a later version adds does not change it until it is used, so a default can never change within a version.
  - `ValidationBinding.from_dict(document)`: The object of a JSON document. Missing keys take their default; unknown ones go to ``extra``.
- class `ValidationProfile(id, revision=1, global_rule=<factory>, type_overrides=<factory>, column_overrides=<factory>, acceptance_rules=(), *, extra=<factory>)`: Tolerances and acceptance rules under a name. The most specific tolerance wins, field by field: project, ``global_rule``, ``type_overrides`` (by logical type), ``column_overrides`` (by reference column).
  - `ValidationProfile.to_dict()`: The JSON document, with every key.
  - `ValidationProfile.meaning()`: The JSON document without the fields that have their default: what a digest is made of. A key that a later version adds does not change it until it is used, so a default can never change within a version.
  - `ValidationProfile.from_dict(document)`: The object of a JSON document. Missing keys take their default; unknown ones go to ``extra``.
- class `ValidationSpec(binding, effective_profile, layers=('structure', 'types', 'profile', 'matching', 'content'), mode='full', sample_config=None, engine='inherit', *, extra=<factory>)`: All that a run is asked for, already resolved: it does not change while the run lasts. ``effective_profile`` is the profile of the binding with the tolerances of the project in it. ``strict`` takes none, not even those of the project.
  - `ValidationSpec.to_dict()`: The JSON document, with every key.
  - `ValidationSpec.meaning()`: The JSON document without the fields that have their default: what a digest is made of. A key that a later version adds does not change it until it is used, so a default can never change within a version.
  - `ValidationSpec.from_dict(document)`: The object of a JSON document. Missing keys take their default; unknown ones go to ``extra``.
- class `SampleConfig(rows, take='random', seed=None, *, extra=<factory>)`: Validate only some rows. What comes out is ``sampled``: it can find differences, never certify equality. Random rows need a ``seed``, so the same ones can be taken again.
  - `SampleConfig.to_dict()`: The JSON document, with every key.
  - `SampleConfig.meaning()`: The JSON document without the fields that have their default: what a digest is made of. A key that a later version adds does not change it until it is used, so a default can never change within a version.
  - `SampleConfig.from_dict(document)`: The object of a JSON document. Missing keys take their default; unknown ones go to ``extra``.
- class `StateRef(dataset_id, step_id=None, revision=None, mode='current', *, extra=<factory>)`: A state of a dataset: after ``step_id`` (a stable id, never a position) or, without it, after its whole history. ``current`` follows the dataset as it changes; ``pinned`` is one ``revision`` and never another.
  - `StateRef.to_dict()`: The JSON document, with every key.
  - `StateRef.meaning()`: The JSON document without the fields that have their default: what a digest is made of. A key that a later version adds does not change it until it is used, so a default can never change within a version.
  - `StateRef.from_dict(document)`: The object of a JSON document. Missing keys take their default; unknown ones go to ``extra``.
- class `ColumnSpec(id, name, physical_dtype, logical_dtype, nullable=None, metadata=<factory>, *, extra=<factory>)`: A column of a dataset. ``id`` tells it apart: it is its ``name``, unless another column has the same one. Mappings, keys, scopes and overrides refer to columns by their ``id``. ``physical_dtype`` is the engine's own name and ``logical_dtype`` the type both engines share.
  - `ColumnSpec.to_dict()`: The JSON document, with every key.
  - `ColumnSpec.meaning()`: The JSON document without the fields that have their default: what a digest is made of. A key that a later version adds does not change it until it is used, so a default can never change within a version.
  - `ColumnSpec.from_dict(document)`: The object of a JSON document. Missing keys take their default; unknown ones go to ``extra``.
- class `ColumnMap(pairs=(), *, extra=<factory>)`: Which working column each reference column is compared with, one to one: ``(reference, working)`` pairs. It renames nothing: a different name stays a difference of the structure.
  - `ColumnMap.to_dict()`: The JSON document, with every key.
  - `ColumnMap.meaning()`: The JSON document without the fields that have their default: what a digest is made of. A key that a later version adds does not change it until it is used, so a default can never change within a version.
  - `ColumnMap.from_dict(document)`: The object of a JSON document. Missing keys take their default; unknown ones go to ``extra``.
- class `MatchingConfig(strategy='none', keys=(), null_policy='reject', *, extra=<factory>)`: How the rows of both datasets are put together. ``keys`` are ``(reference, working)`` columns, for the strategies that use them. ``occurrence`` pairs the first row of a key with the first one, and so on: it depends on the order of the rows. With ``null_policy`` ``reject`` a key with a missing value matches nothing.
  - `MatchingConfig.to_dict()`: The JSON document, with every key.
  - `MatchingConfig.meaning()`: The JSON document without the fields that have their default: what a digest is made of. A key that a later version adds does not change it until it is used, so a default can never change within a version.
  - `MatchingConfig.from_dict(document)`: The object of a JSON document. Missing keys take their default; unknown ones go to ``extra``.
- class `ToleranceRule(atol=0.0, rtol=0.0, allow_compatible_dtype=False, null_equivalence=False, case_sensitive=True, order_required=True, *, extra=<factory>)`: What counts as the same value. A number is accepted when ``abs(working - reference) <= atol + rtol * abs(reference)``. The default tolerates nothing.
  - `ToleranceRule.to_dict()`: The JSON document, with every key.
  - `ToleranceRule.meaning()`: The JSON document without the fields that have their default: what a digest is made of. A key that a later version adds does not change it until it is used, so a default can never change within a version.
  - `ToleranceRule.from_dict(document)`: The object of a JSON document. Missing keys take their default; unknown ones go to ``extra``.
  - `ToleranceRule.override(changes)`: This rule with the fields that ``changes`` gives.
- class `ToleranceOverride(atol=None, rtol=None, allow_compatible_dtype=None, null_equivalence=None, case_sensitive=None, order_required=None, *, extra=<factory>)`: The fields of a :class:`ToleranceRule` that a more specific level changes. ``None``: what the level above says; it is not written in the document.
  - `ToleranceOverride.to_dict()`: The JSON document, with every key.
  - `ToleranceOverride.meaning()`: The JSON document without the fields that have their default: what a digest is made of. A key that a later version adds does not change it until it is used, so a default can never change within a version.
  - `ToleranceOverride.from_dict(document)`: The object of a JSON document. Missing keys take their default; unknown ones go to ``extra``.
- class `AcceptanceRule(metric_id, operator, threshold, scope=<factory>, critical=False, *, extra=<factory>)`: A condition on a metric, such as ``content.rejected <= 0``. It is about whether the result is good enough, not about whether the data is the same.
  - `AcceptanceRule.to_dict()`: The JSON document, with every key.
  - `AcceptanceRule.meaning()`: The JSON document without the fields that have their default: what a digest is made of. A key that a later version adds does not change it until it is used, so a default can never change within a version.
  - `AcceptanceRule.from_dict(document)`: The object of a JSON document. Missing keys take their default; unknown ones go to ``extra``.
- class `Scope(level='global', layer=None, column=None, *, extra=<factory>)`: What a metric or a rule is about: the whole comparison, a layer, or a column (of a layer, if it says one). A metric of only one of the datasets says which one in its id (``profile.nulls.working``).
  - `Scope.to_dict()`: The JSON document, with every key.
  - `Scope.meaning()`: The JSON document without the fields that have their default: what a digest is made of. A key that a later version adds does not change it until it is used, so a default can never change within a version.
  - `Scope.from_dict(document)`: The object of a JSON document. Missing keys take their default; unknown ones go to ``extra``.
- class `ValidationResult(run_id, binding_id, spec_digest, execution, coverage, revisions, equivalence='undetermined', acceptance='undetermined', layers=(), provenance=<factory>, diagnostics=(), artifacts=(), schema_version=1, *, extra=<factory>)`: What a run found, for good: a later change of the data makes it old, it does not change it. A ``full`` run tells about every one of :data:`LAYERS`, also the excluded ones, so what was not looked at can be seen.
  - `ValidationResult.to_dict()`: The JSON document, with every key.
  - `ValidationResult.meaning()`: The JSON document without the fields that have their default: what a digest is made of. A key that a later version adds does not change it until it is used, so a default can never change within a version.
  - `ValidationResult.from_dict(document)`: The object of a JSON document. Missing keys take their default; unknown ones go to ``extra``.
- class `Revisions(reference, working, *, extra=<factory>)`: The exact states that were compared. ``None``: the data has no identity (a table in memory), so the result cannot be used again for it.
  - `Revisions.to_dict()`: The JSON document, with every key.
  - `Revisions.meaning()`: The JSON document without the fields that have their default: what a digest is made of. A key that a later version adds does not change it until it is used, so a default can never change within a version.
  - `Revisions.from_dict(document)`: The object of a JSON document. Missing keys take their default; unknown ones go to ``extra``.
- class `LayerResult(layer_id, execution, coverage, metrics=(), diagnostics=(), artifacts=(), equivalence='undetermined', excluded=False, covered=(), *, extra=<factory>)`: What one layer found. An ``excluded`` layer was left out on purpose (not asked for, or impossible: no key, no content to compare); its ``diagnostics`` say why, and the coverage of the run is about the others. With ``partial`` coverage, ``covered`` are the columns that were looked at whole: what is missing is of others.
  - `LayerResult.to_dict()`: The JSON document, with every key.
  - `LayerResult.meaning()`: The JSON document without the fields that have their default: what a digest is made of. A key that a later version adds does not change it until it is used, so a default can never change within a version.
  - `LayerResult.from_dict(document)`: The object of a JSON document. Missing keys take their default; unknown ones go to ``extra``.
- class `Metric(id, value, unit=None, denominator=None, scope=<factory>, exactness='exact', *, extra=<factory>)`: A measure: a number, a text (a date is ISO text) or true / false, as Python's own types. ``denominator`` is how many things it was measured on. ``None`` means there is no such value, never zero. NaN and infinite numbers are written ``{"non_finite": "nan"}``.
  - `Metric.to_dict()`: The JSON document, with every key.
  - `Metric.meaning()`: The JSON document without the fields that have their default: what a digest is made of. A key that a later version adds does not change it until it is used, so a default can never change within a version.
  - `Metric.from_dict(document)`: The object of a JSON document. Missing keys take their default; unknown ones go to ``extra``.
- class `Diagnostic(code, message, severity='info', details=<factory>, *, extra=<factory>)`: Something to tell about a run: ``code`` for programs, ``message`` (English) for people.
  - `Diagnostic.to_dict()`: The JSON document, with every key.
  - `Diagnostic.meaning()`: The JSON document without the fields that have their default: what a digest is made of. A key that a later version adds does not change it until it is used, so a default can never change within a version.
  - `Diagnostic.from_dict(document)`: The object of a JSON document. Missing keys take their default; unknown ones go to ``extra``.
- class `ArtifactRef(id, kind, format, row_count, detail_state, locator=None, *, extra=<factory>)`: Where the detail of a result is (rows missing, differences...): it is read in pages, never kept inside the result. ``omitted`` and ``evicted`` details have no ``locator``: they were not written, or no longer exist.
  - `ArtifactRef.to_dict()`: The JSON document, with every key.
  - `ArtifactRef.meaning()`: The JSON document without the fields that have their default: what a digest is made of. A key that a later version adds does not change it until it is used, so a default can never change within a version.
  - `ArtifactRef.from_dict(document)`: The object of a JSON document. Missing keys take their default; unknown ones go to ``extra``.
- class `QueryPage(rows, total, offset, limit, *, extra=<factory>)`: Some rows of an artifact, and how many there are in all. Cells are JSON data: who reads the artifact turns dates, decimals and the engine's own numbers into it.
  - `QueryPage.to_dict()`: The JSON document, with every key.
  - `QueryPage.meaning()`: The JSON document without the fields that have their default: what a digest is made of. A key that a later version adds does not change it until it is used, so a default can never change within a version.
  - `QueryPage.from_dict(document)`: The object of a JSON document. Missing keys take their default; unknown ones go to ``extra``.
- class `DatasetHandle(*args, **kwargs)`: A dataset to read, and only to read. It says what it knows without loading it whole. Checking that something is one reads its two properties in Python 3.10 and 3.11, so they must cost nothing.
  - `DatasetHandle.engine` (property): ``pandas`` or ``polars``.
  - `DatasetHandle.capabilities` (property): What it can do besides being read in order.
  - `DatasetHandle.schema()`: Its columns, in order.
  - `DatasetHandle.row_count()`: Its rows, or ``None`` when only reading it whole would tell.
  - `DatasetHandle.iter_batches(columns, batch_rows)`: Its rows in order, at most ``batch_rows`` at a time; ``columns`` are ids, ``None`` all of them.
  - `DatasetHandle.identity()`: What changes when its data does, or ``None`` when nothing tells.
- class `ExecutionContext(budget=<factory>, cancel_token=<factory>, artifact_store=None, progress=None, engine_preference='inherit', run_id=None)`: What surrounds a run: its limits, how to give it up, where details go and who is told about its progress.
- class `ResourceBudget(memory_bytes=None, disk_bytes=None)`: What a run may use. ``None``: no limit of its own. They are limits to plan with, not hard ones.
- class `CancelToken(cancelled=None)`: Asks whether the run was given up. ``cancelled`` is the same function that workflows take (``cancel=``).
  - `CancelToken.check()`: Raise ``cancelled`` when it was. Long work calls it between blocks.
- exception `ValidationError` (ValueError): A validation cannot be read, prepared or run. ``code`` says why (one of :data:`ERROR_CODES`) and ``path`` where in the document, when it is about one (``bindings[0].reference``).
- `STATE_MODES` = `('current', 'pinned')`
- `LAYERS` = `('structure', 'types', 'profile', 'matching', 'content')`
- `STRATEGIES` = `('none', 'positional', 'key', 'multiset', 'group', 'occurrence')`
- `NULL_POLICIES` = `('reject',)`
- `OPERATORS` = `('<', '<=', '>', '>=', '==', '!=')`
- `SCOPE_LEVELS` = `('global', 'layer', 'column')`
- `RUN_MODES` = `('quick', 'full')`
- `EXECUTION_MODES` = `('manual', 'hybrid')`
- `ENGINES` = `('inherit', 'auto', 'pandas', 'polars')`
- `TAKE` = `('first', 'last', 'random')`
- `EXECUTION` = `('pending', 'running', 'completed', 'cancelled', 'error')`
- `COVERAGE` = `('full', 'sampled', 'partial', 'not_evaluated')`
- `EQUIVALENCE` = `('exact', 'accepted', 'rejected', 'undetermined')`
- `ACCEPTANCE` = `('passed', 'rejected', 'undetermined')`
- `FRESHNESS` = `('fresh', 'stale', 'unavailable')`
- `EXACTNESS` = `('exact', 'approximate', 'not_evaluated')`
- `SEVERITIES` = `('info', 'warning', 'error')`
- `DETAIL_STATES` = `('materialized', 'temporary', 'persisted', 'omitted', 'evicted')`
- `MAX_PAGE_ROWS` = `1000`
- `STRICT_PROFILE_ID` = `'strict'`
- `ERROR_CODES` = `('invalid_spec', 'unsupported_version', 'invalid_mapping', 'invalid_key', 'missing_state', 'resource_exhausted', 'cancelled', 'unsupported_capability', 'untranslatable')`

<!-- reference:end -->
