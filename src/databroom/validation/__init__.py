"""Compare a dataset with a reference: contracts of sessions, runs and results.

Under construction (docs/validation-mvp-integration.md): it is not part of the public API yet and can change in any
version. Today it defines and checks the documents; it does not compare data.
"""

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
from databroom.validation.schema import (RESULT_FORMAT, RESULT_VERSION, SESSION_FORMAT, SESSION_VERSION, SPEC_FORMAT,
                                         SPEC_VERSION, canonical_digest, dump_result, dump_session, dump_spec,
                                         load_result, load_session, load_spec, result_schema, session_schema)

__all__ = [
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
