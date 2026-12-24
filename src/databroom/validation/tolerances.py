"""Which tolerance each column has: the most specific level wins, field by field."""

from dataclasses import replace
from typing import Optional

from databroom.validation.contracts import (STRICT_PROFILE_ID, ColumnSpec, ToleranceOverride, ToleranceRule,
                                            ValidationProfile)

_NOTHING = ToleranceOverride()


def resolve_tolerance(project: Optional[ToleranceOverride], profile: ValidationProfile, logical_type: str,
                      column_id: str) -> ToleranceRule:
    """The rule for a reference column: what the project says, then the general rule of the profile, its logical type
    and the column itself. A level only changes the fields it gives. The profile ``strict`` takes nothing from the
    project."""
    rule = ToleranceRule()
    for changes in (None if profile.id == STRICT_PROFILE_ID else project, profile.global_rule,
                    profile.type_overrides.get(logical_type), profile.column_overrides.get(column_id)):
        rule = rule.override(changes or _NOTHING)
    return rule


def effective_profile(project: Optional[ToleranceOverride], profile: ValidationProfile) -> ValidationProfile:
    """The profile with the tolerances of the project in it, as a :class:`ValidationSpec` keeps it."""
    if project is None or profile.id == STRICT_PROFILE_ID:
        return profile
    given = {**project.to_dict(), **profile.global_rule.to_dict()}  # only the fields that each one gives
    return replace(profile, global_rule=ToleranceOverride.from_dict(given))


def column_rule(profile: ValidationProfile, column: ColumnSpec) -> ToleranceRule:
    """The rule for a reference column in a profile that already has the tolerances of the project."""
    return resolve_tolerance(None, profile, column.logical_dtype, column.id)
