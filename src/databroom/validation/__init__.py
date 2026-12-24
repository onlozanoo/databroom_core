"""Compare a dataset with a reference, layer by layer: structure, types, profile, records and values.

``open_dataset`` opens each one, :class:`ValidationSpec` says what to compare and :func:`validate` gives a
:class:`ValidationResult`: how much was looked at, whether it is the same, and whether it is good enough. What is not in
``__all__`` (each layer on its own, the work by parts) is internal (docs/validation-mvp-integration.md).
"""

from databroom.validation.acceptance import AcceptanceResult, RuleOutcome, evaluate_acceptance
from databroom.validation.adapters import CAPABILITIES, open_dataset
from databroom.validation.artifacts import FILTER_OPERATORS, ArtifactStore, ArtifactWriter
from databroom.validation.content import COMPARISON, ValueComparison, compare_content, compare_value
from databroom.validation.contracts import (ACCEPTANCE, COVERAGE, DESCRIPTIVE_LAYERS, DETAIL_STATES, ENGINES,
                                            EQUIVALENCE, ERROR_CODES, EXACTNESS, EXECUTION, EXECUTION_MODES, FRESHNESS,
                                            KEYED_STRATEGIES, LAYERS, MAX_PAGE_ROWS, NULL_POLICIES, OPERATORS,
                                            RUN_MODES, SCOPE_LEVELS, SEVERITIES, STATE_MODES, STRATEGIES,
                                            STRICT_PROFILE_ID, TAKE, AcceptanceRule, ArtifactRef, CancelToken,
                                            ColumnMap, ColumnSpec, DatasetHandle, Diagnostic, ExecutionContext,
                                            LayerResult, MatchingConfig, MatchingResult, Metric, QueryPage,
                                            ResolvedState, ResourceBudget, Revisions, SampleConfig, Scope,
                                            SessionSettings, StateRef, ToleranceOverride, ToleranceRule,
                                            ValidationBinding, ValidationError, ValidationProfile, ValidationResult,
                                            ValidationSession, ValidationSpec)
from databroom.validation.execution import (ACTIONS, ExecutionPlan, LayerPlan, budget_from_limits, plan_validation,
                                            validate)
from databroom.validation.mapping import MappingCandidate, exact_name_mapping, resolve_mapping, suggest_column_maps
from databroom.validation.matching import (KeyCandidate, KeyDiagnostics, KeyQuality, KeySuggestions, analyze_key,
                                           match_records, matching_layer, suggest_keys)
from databroom.validation.partitioning import PartitionPair, partition_pairs
from databroom.validation.profiling import compare_profiles, profile_dataset
from databroom.validation.revisions import Freshness, StateResolver, cache_key
from databroom.validation.schema import (RESULT_FORMAT, RESULT_VERSION, SESSION_FORMAT, SESSION_VERSION, SPEC_FORMAT,
                                         SPEC_VERSION, canonical_digest, dump_result, dump_session, dump_spec,
                                         load_result, load_session, load_spec, result_schema, session_schema)
from databroom.validation.semantics import LOGICAL_TYPES
from databroom.validation.sessions import (CHANGES, COLUMN_CHANGES, DETAIL_KINDS, DetailChange, HistoryComparison,
                                           MetricChange, SessionManager, binding_spec, compare_history)
from databroom.validation.structure import compare_structure, compare_types
from databroom.validation.tolerances import effective_profile, resolve_tolerance

__all__ = [
    "validate", "plan_validation", "ExecutionPlan", "LayerPlan", "ACTIONS", "budget_from_limits",
    "SessionManager", "StateResolver", "ResolvedState", "binding_spec", "cache_key", "Freshness",
    "compare_history", "HistoryComparison", "MetricChange", "DetailChange", "CHANGES", "COLUMN_CHANGES", "DETAIL_KINDS",
    "open_dataset", "CAPABILITIES", "LOGICAL_TYPES", "suggest_column_maps", "MappingCandidate",
    "analyze_key", "suggest_keys", "KeyDiagnostics", "KeyQuality", "KeyCandidate", "KeySuggestions",
    "resolve_tolerance", "effective_profile", "evaluate_acceptance", "AcceptanceResult", "RuleOutcome",
    "ArtifactStore", "FILTER_OPERATORS",
    "SESSION_FORMAT", "SESSION_VERSION", "SPEC_FORMAT", "SPEC_VERSION", "RESULT_FORMAT", "RESULT_VERSION",
    "load_session", "dump_session", "load_spec", "dump_spec", "load_result", "dump_result", "canonical_digest",
    "session_schema", "result_schema",
    "ValidationSession", "SessionSettings", "ValidationBinding", "ValidationProfile", "ValidationSpec", "SampleConfig",
    "StateRef", "ColumnSpec", "ColumnMap", "MatchingConfig", "ToleranceRule", "ToleranceOverride", "AcceptanceRule",
    "Scope",
    "ValidationResult", "Revisions", "LayerResult", "Metric", "Diagnostic", "ArtifactRef", "QueryPage",
    "DatasetHandle", "ExecutionContext", "ResourceBudget", "CancelToken", "ValidationError",
    "STATE_MODES", "LAYERS", "STRATEGIES", "NULL_POLICIES", "OPERATORS", "SCOPE_LEVELS", "RUN_MODES",
    "EXECUTION_MODES", "ENGINES", "TAKE", "EXECUTION", "COVERAGE", "EQUIVALENCE", "ACCEPTANCE", "FRESHNESS",
    "EXACTNESS", "SEVERITIES", "DETAIL_STATES", "MAX_PAGE_ROWS", "STRICT_PROFILE_ID", "ERROR_CODES",
]
