"""Compare a dataset with a reference: contracts of sessions, runs and results.

Under construction (docs/validation-mvp-integration.md): it is not part of the public API yet and can change in any
version. Today it reads datasets, compares their structure and their types, puts their profiles side by side and matches
their records, compares their values with tolerances and says whether the result is good enough. What does not fit in
memory is compared by parts, and the details go to a store on the disk.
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
from databroom.validation.schema import (RESULT_FORMAT, RESULT_VERSION, SESSION_FORMAT, SESSION_VERSION, SPEC_FORMAT,
                                         SPEC_VERSION, canonical_digest, dump_result, dump_session, dump_spec,
                                         load_result, load_session, load_spec, result_schema, session_schema)
from databroom.validation.semantics import LOGICAL_TYPES
from databroom.validation.structure import compare_structure, compare_types
from databroom.validation.tolerances import effective_profile, resolve_tolerance

__all__ = [
    "validate", "plan_validation", "ExecutionPlan", "LayerPlan", "ACTIONS", "budget_from_limits",
    "open_dataset", "compare_structure", "compare_types", "profile_dataset", "compare_profiles",
    "exact_name_mapping", "resolve_mapping", "suggest_column_maps", "MappingCandidate", "CAPABILITIES", "LOGICAL_TYPES",
    "match_records", "matching_layer", "analyze_key", "suggest_keys", "KeyDiagnostics", "KeyQuality", "KeyCandidate",
    "KeySuggestions",
    "compare_content", "compare_value", "ValueComparison", "COMPARISON", "resolve_tolerance", "effective_profile",
    "evaluate_acceptance", "AcceptanceResult", "RuleOutcome",
    "ArtifactStore", "ArtifactWriter", "FILTER_OPERATORS", "partition_pairs", "PartitionPair",
    "SESSION_FORMAT", "SESSION_VERSION", "SPEC_FORMAT", "SPEC_VERSION", "RESULT_FORMAT", "RESULT_VERSION",
    "load_session", "dump_session", "load_spec", "dump_spec", "load_result", "dump_result", "canonical_digest",
    "session_schema", "result_schema",
    "ValidationSession", "SessionSettings", "ValidationBinding", "ValidationProfile", "ValidationSpec", "SampleConfig",
    "StateRef", "ResolvedState", "ColumnSpec", "ColumnMap", "MatchingConfig", "MatchingResult", "ToleranceRule",
    "ToleranceOverride", "AcceptanceRule", "Scope",
    "ValidationResult", "Revisions", "LayerResult", "Metric", "Diagnostic", "ArtifactRef", "QueryPage",
    "DatasetHandle", "ExecutionContext", "ResourceBudget", "CancelToken", "ValidationError",
    "STATE_MODES", "LAYERS", "DESCRIPTIVE_LAYERS", "STRATEGIES", "KEYED_STRATEGIES", "NULL_POLICIES", "OPERATORS",
    "SCOPE_LEVELS", "RUN_MODES", "EXECUTION_MODES", "ENGINES", "TAKE", "EXECUTION", "COVERAGE", "EQUIVALENCE",
    "ACCEPTANCE", "FRESHNESS", "EXACTNESS", "SEVERITIES", "DETAIL_STATES", "MAX_PAGE_ROWS", "STRICT_PROFILE_ID",
    "ERROR_CODES",
]
