"""Which tolerance each column has."""

from databroom.validation.contracts import ColumnSpec, ToleranceOverride, ToleranceRule, ValidationProfile

_NOTHING = ToleranceOverride()


def column_rule(profile: ValidationProfile, column: ColumnSpec) -> ToleranceRule:
    """The rule for a reference column: what the profile says, then its logical type, then the column itself, field by
    field."""
    rule = ToleranceRule().override(profile.global_rule)
    rule = rule.override(profile.type_overrides.get(column.logical_dtype, _NOTHING))
    return rule.override(profile.column_overrides.get(column.id, _NOTHING))
