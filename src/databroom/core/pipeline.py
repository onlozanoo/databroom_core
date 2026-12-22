# databroom/core/pipeline.py
"""
CleaningPipeline: runs registered operations on a DataFrame, keeps the history
of what was done (for reproducibility and code generation), snapshots for step
back, and the named datasets used by multi-table operations.
"""

import os
from collections import Counter
from contextlib import nullcontext

from databroom.core import cleaning_ops  # noqa: F401  (registers every operation)
from databroom.core import custom, registry
from databroom.core.datasets import DatasetRegistry
from databroom.core.debug_logger import debug_log
from databroom.core.engine import copy_df, detect_backend, missing_integers_as_float
from databroom.core.history_tracker import build_log_entry, schema_of
from databroom.core.memory import frame_buffers
from databroom.core.pipeline_io import (
    load_pipeline,
    load_pipeline_document,
    migrate,
    save_pipeline,
)

# Every operation of the catalog (original cleaning operations + catalog operations)
available_functions = registry.names()


class CleaningPipeline:
    def __init__(self, df):
        debug_log(f"Initializing CleaningPipeline with DataFrame shape: {df.shape}", "PIPELINE")
        df = missing_integers_as_float(df)  # polars: the types pandas gives (docs/engines.md)
        self.df = df
        self.df_original = copy_df(df)  # Store the original DataFrame
        self.operations = registry.names()
        self.history_list = []
        # The state after 0, 1, 2... steps, for step back. None: released to save memory (see
        # limit_states); it is computed again when it is needed
        self.df_snapshots = [self.df_original]
        self.datasets = DatasetRegistry()
        self.dataset_snapshots = [self.datasets.snapshot()]
        self.state_limit = None  # bytes
        self._step_datasets = []  # the datasets each step could use when it ran
        self._buffers = [None]  # memory blocks of each state, once known
        debug_log(f"Pipeline initialized with {len(self.operations)} operations", "PIPELINE")

    @property
    def engine(self):
        """Engine of the current DataFrame ('pandas' or 'polars')."""
        return detect_backend(self.df)

    def get_current_dataframe(self):
        """Return the current state of the DataFrame."""
        return self.df

    def get_history(self):
        """Return the complete history of operations performed."""
        return self.history_list.copy()

    def get_operation_count(self):
        """Return the number of operations performed."""
        return len(self.history_list)

    def can_step_back(self):
        """Check if step back is possible."""
        return len(self.df_snapshots) > 1

    def step_back(self):
        """
        Step back to the previous DataFrame state (also undoes datasets the
        step produced).

        Raises:
            ValueError: If no previous state is available to step back to
        """
        if not self.can_step_back():
            raise ValueError("No previous state available to step back to")
        return self.rewind(len(self.history_list) - 1)

    def rewind(self, count):
        """Go back to the state after the first ``count`` steps, forgetting the later ones."""
        if count == len(self.history_list):
            return self.df
        state = self.at(count)  # raises before anything changes
        debug_log(f"Going back from {len(self.history_list)} to {count} steps", "PIPELINE")
        datasets = self.datasets
        self.__dict__.update(state.__dict__)
        self.datasets = datasets
        self.datasets.restore_derived(self.dataset_snapshots[-1])
        return self.df

    def at(self, count):
        """
        Another pipeline with the state after the first ``count`` steps (0: the
        original data) and those steps as its history. This one does not change.

        Raises:
            ValueError: there is no such step, or a released state could not be
                computed again as it was.
        """
        steps = len(self.history_list)
        if isinstance(count, bool) or not isinstance(count, int) or not 0 <= count <= steps:
            raise ValueError(f"count must be a whole number between 0 and {steps}")
        other = type(self).__new__(type(self))
        other.operations = self.operations
        other.df_original = self.df_original
        other.history_list = self.history_list[:count]
        other.df_snapshots = self.df_snapshots[:count + 1]
        other.dataset_snapshots = self.dataset_snapshots[:count + 1]
        other.state_limit = self.state_limit
        other._step_datasets = self._step_datasets[:count]
        other._buffers = self._buffers[:count + 1]
        other.datasets = self.datasets.copy()
        other.datasets.restore_derived(other.dataset_snapshots[-1])
        other._compute_released()
        other.df = copy_df(other.df_snapshots[-1])
        return other

    # ------------------------------------------------------------------
    # Memory of the states
    # ------------------------------------------------------------------

    def limit_states(self, max_bytes):
        """
        Limit the memory of the earlier states (``None``: no limit).

        It counts what they add to the original data and the current state,
        which are always kept; columns shared by several states count once. Over
        the limit the oldest states are released. Going back to one of them runs
        its steps again from the closest earlier state, so the DataFrame given
        by ``get_df()`` must not be changed in place. The result of a user's own
        function is never released: running it again could give another one.
        """
        if max_bytes is not None and (isinstance(max_bytes, bool) or not isinstance(max_bytes, int) or max_bytes < 0):
            raise ValueError("the limit must be a whole number of bytes, 0 or more, or None")
        self.state_limit = max_bytes
        self._release_states(len(self.df_snapshots) - 1)

    def _release_states(self, current):
        """Release the oldest states until the ones before ``current`` fit in the limit."""
        if self.state_limit is None:
            return
        states = [i for i in range(current + 1) if self.df_snapshots[i] is not None]
        for i in states:
            if self._buffers[i] is None:
                self._buffers[i] = frame_buffers(self.df_snapshots[i])
        always = self._buffers[0].keys() | self._buffers[current].keys()
        extra = {i: {key: size for key, size in self._buffers[i].items() if key not in always}
                 for i in states if 0 < i < current}
        uses = Counter(key for blocks in extra.values() for key in blocks)
        total = sum({key: size for blocks in extra.values() for key, size in blocks.items()}.values())
        for i, blocks in extra.items():  # oldest first
            if total <= self.state_limit:
                break
            if not blocks or self.history_list[i - 1]["function"] == custom.OPERATION:
                continue  # it takes no memory of its own, or it is the result of a user's function
            self.df_snapshots[i] = self._buffers[i] = None
            for key, size in blocks.items():
                uses[key] -= 1
                if not uses[key]:
                    total -= size

    def _compute_released(self):
        """Compute the last state again if it was released (and the ones on the way, within the limit)."""
        last = len(self.df_snapshots) - 1
        known = max(i for i, state in enumerate(self.df_snapshots) if state is not None)
        for index in range(known, last):
            self.df_snapshots[index + 1] = self._run_again(index, self.df_snapshots[index])
            self._release_states(index + 1)

    def _run_again(self, index, before):
        """The state after step ``index``, from the state before it."""
        record = self.history_list[index]
        if record.get("output"):
            return before  # its result was stored as a dataset
        spec = registry.get(record["function"])
        if spec.legacy:
            result = spec.func(before, *record["args"], **record["kwargs"])
        else:
            result = spec.impl(before, **spec.call_kwargs(record["kwargs"], datasets=self._step_datasets[index],
                                                          engine=detect_backend(before)))
        recorded = (record["shape_change"]["after"], record["columns_after"], record["dtypes_after"])
        if (result.shape, *schema_of(result)) != recorded:
            raise ValueError(f"Step {index + 1} ({record['function']}) no longer gives the result it gave: "
                             "was the data changed outside the pipeline?")
        return result

    def restore(self):
        """Restore the DataFrame to its original state."""
        debug_log("Restoring DataFrame to original state", "PIPELINE")
        self.df = copy_df(self.df_original)
        self.history_list = []
        self.df_snapshots = [self.df_original]
        self.datasets.clear_derived()
        self.dataset_snapshots = [self.datasets.snapshot()]
        self._step_datasets = []
        self._buffers = [None]
        return self.df

    # ------------------------------------------------------------------
    # Execution
    # ------------------------------------------------------------------

    def execute_operation(self, operation, /, *args, **kwargs):
        """
        Execute a registered operation on the current DataFrame.

        Parameters are validated before anything runs. When the operation is
        given ``output="name"``, its result is stored as a named dataset and
        the current DataFrame is left unchanged.

        Returns:
            The current DataFrame after the operation.
        """
        debug_log(f"Pipeline executing operation: {operation} args={args} kwargs={kwargs}", "PIPELINE")
        if not registry.exists(operation):
            raise ValueError(f"Operation '{operation}' is not available in the pipeline.")
        spec = registry.get(operation)

        before = self.df
        extra = {}
        if spec.legacy:
            # Original operations: parameters are recorded exactly as given
            result = missing_integers_as_float(spec.func(before, *args, **kwargs))
            record_args, record_kwargs = args, kwargs
            datasets = self.datasets.copy()
            new_df = result
        else:
            record_kwargs = spec.normalize(before, args, kwargs, datasets=self.datasets)
            record_args = ()
            datasets = self.datasets.copy()  # with the DataFrames just given as parameters
            call = spec.call_kwargs(record_kwargs, datasets=self.datasets, engine=detect_backend(before))
            output = call.pop("output", None)
            if spec.resolve is not None:
                extra["resolved"] = spec.resolve(before, **call)
            if spec.recorded is not None:
                result, extra["resolved"] = spec.recorded(before, **call)
            else:
                result = spec.impl(before, **call)
            result = missing_integers_as_float(result)
            if output:
                self.datasets.add(output, result, derived=True, step=len(self.history_list))
                extra["output"] = {"name": output, "shape": result.shape}
                new_df = before
            else:
                new_df = result

        self.df = new_df
        self.history_list.append(
            build_log_entry(spec.name, record_args, record_kwargs, before, new_df, extra=extra)
        )
        self.df_snapshots.append(copy_df(self.df))
        self.dataset_snapshots.append(self.datasets.snapshot())
        self._step_datasets.append(datasets)
        self._buffers.append(None)
        self._release_states(len(self.df_snapshots) - 1)
        debug_log(f"After {spec.name} - shape {self.df.shape}, history {len(self.history_list)}", "PIPELINE")
        return self.df

    def comment_last(self, comment):
        """Keep ``comment`` (Markdown text, or ``None``) with the last step of the history: it is saved in
        pipeline files and written in the generated code."""
        if comment is not None:
            self.history_list[-1]["comment"] = comment

    # ------------------------------------------------------------------
    # Datasets
    # ------------------------------------------------------------------

    def add_dataset(self, alias, source, **read_options):
        """Register a named dataset from a DataFrame or a file path."""
        if isinstance(source, (str, os.PathLike)):
            return self.datasets.load(alias, os.fspath(source), engine=self.engine, **read_options)
        return self.datasets.add(alias, source)

    def _ensure_datasets(self, sources, base_dir=None, engine=None):
        for alias, source in (sources or {}).items():
            if alias in self.datasets:
                continue
            path = (source or {}).get("path")
            read_options = dict((source or {}).get("read_options") or {})
            read_options.pop("trust_pickle", None)  # a pipeline file cannot grant trust
            if (source or {}).get("file_type") == "pickle" or str(path).lower().endswith((".pkl", ".pickle")):
                raise ValueError(
                    f"Dataset '{alias}' is a pickle file; pickles are never loaded from a pipeline file. "
                    f"Register it explicitly: broom.add_dataset('{alias}', path, trust_pickle=True)."
                )
            if not path:
                raise ValueError(
                    f"The pipeline uses dataset '{alias}', which is not registered and has no source path. "
                    f"Register it first (broom.add_dataset('{alias}', ...) or --dataset {alias}=PATH)."
                )
            self.datasets.load(alias, path, file_type=source.get("file_type"), engine=engine,
                               base_dir=base_dir, sha256=source.get("sha256"), **read_options)

    # ------------------------------------------------------------------
    # Persistence
    # ------------------------------------------------------------------

    def save_pipeline(self, path: str):
        """Save the pipeline (steps + dataset sources). Return True if successful."""
        return save_pipeline(self.history_list, path, datasets=self.datasets.sources())

    def load_pipeline(self, path: str):
        """Load the steps of a pipeline file (v1 or v2)."""
        return load_pipeline(path)

    def load_pipeline_document(self, path: str):
        """Load a pipeline file as a full v2 document (steps + datasets)."""
        return load_pipeline_document(path)

    def run_pipeline(self, path=None, loaded_history=False, trust_code=False):
        """
        Re-run a pipeline from the original DataFrame.

        Args:
            path: pipeline JSON file (used when ``loaded_history`` is not given;
                relative dataset paths are resolved from its folder).
            loaded_history: steps (v1 list) or a v2 document already loaded.
            trust_code: allow the users' own Python functions the pipeline
                carries and run them in this process. Without it, such a
                pipeline raises ``custom.CodeNotAllowedError`` before anything
                runs (unless the caller allowed them with ``custom.use_runner``).
        """
        base_dir = None
        if loaded_history is False or loaded_history is None:
            if not path:
                raise ValueError("run_pipeline needs a pipeline path or loaded steps")
            document = load_pipeline_document(path)
            base_dir = os.path.dirname(os.path.abspath(path))
        else:
            document = migrate(loaded_history)
            if path:
                base_dir = os.path.dirname(os.path.abspath(path))

        steps = document["steps"]
        own = custom.code_in_steps(steps)
        if own and not trust_code and not custom.allowed():
            raise custom.CodeNotAllowedError("', '".join(code["name"] for code in own), own[0]["source"])
        debug_log(f"Running pipeline with {len(steps)} steps", "PIPELINE")
        self._ensure_datasets(document.get("datasets"), base_dir=base_dir, engine=detect_backend(self.df_original))

        self.restore()
        with custom.trusted() if own and trust_code else nullcontext():
            for record in steps:
                self.execute_operation(record["function"], *record.get("args", []), **record.get("kwargs", {}))
                self.comment_last(record.get("comment"))
        debug_log(f"Pipeline reconstructed - shape: {self.df.shape}", "PIPELINE")
