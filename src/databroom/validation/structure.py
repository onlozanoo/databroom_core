"""The structure and the types of two datasets. Neither reads the data nor needs a key."""

from collections import Counter
from typing import Any, List, Optional

from databroom.validation import contracts as c
from databroom.validation import semantics
from databroom.validation.mapping import resolve_mapping
from databroom.validation.tolerances import column_rule

#: Names that a diagnostic lists; it always tells how many there are.
MAX_LISTED = 100


def _listed(code: str, message: str, columns: List[Any], severity: str = "warning") -> c.Diagnostic:
    return c.Diagnostic(code, message, severity, {"columns": columns[:MAX_LISTED], "count": len(columns)})


def compare_structure(reference: c.DatasetHandle, working: c.DatasetHandle, mapping: Optional[c.ColumnMap] = None, *,
                      profile: Optional[c.ValidationProfile] = None) -> c.LayerResult:
    """Rows, columns, their names and their order. A mapping says which columns go together: the difference between
    their names is still told. Only the order can be tolerated, by a ``profile`` without ``order_required``."""
    pairs = resolve_mapping(reference, working, mapping)
    scope = c.Scope("layer", layer="structure")
    left, right = reference.schema(), working.schema()
    known = {column.id for column, _ in pairs}, {column.id for _, column in pairs}
    missing = [column.id for column in left if column.id not in known[0]]
    extra = [column.id for column in right if column.id not in known[1]]
    renamed = [[one.id, other.id] for one, other in pairs if one.name != other.name]
    repeated = [sorted(name for name, times in Counter(column.name for column in side).items() if times > 1)
                for side in (left, right)]
    places = {column.id: place for place, column in enumerate(right)}
    order = [places[other.id] for _, other in pairs]
    ordered = order == sorted(order)
    rows: List[Any] = [None if rows is None else int(rows) for rows in (reference.row_count(), working.row_count())]

    def metric(name: str, value: Any, unit: Optional[str] = "columns", **more: Any) -> c.Metric:
        return c.Metric(f"structure.{name}", value, unit=unit, scope=scope, **more)

    counted = None not in rows
    metrics = [
        *(metric(f"rows.{side}", count, "rows", exactness="exact" if count is not None else "not_evaluated")
          for side, count in zip(("reference", "working"), rows)),
        metric("rows.delta", rows[1] - rows[0] if counted else None, "rows",
               exactness="exact" if counted else "not_evaluated"),
        metric("columns.reference", len(left)), metric("columns.working", len(right)),
        metric("columns.common", len(pairs), denominator=len(left)),
        metric("columns.missing", len(missing), denominator=len(left)),
        metric("columns.extra", len(extra), denominator=len(right)),
        metric("columns.renamed", len(renamed), denominator=len(pairs)),
        metric("columns.duplicated.reference", len(repeated[0])),
        metric("columns.duplicated.working", len(repeated[1])),
        metric("columns.order_equal", ordered, None),
    ]
    diagnostics = [_listed(code, message, columns) for code, message, columns in (
        ("missing_columns", "The working data has no column for these ones of the reference", missing),
        ("extra_columns", "The reference has no column for these ones of the working data", extra),
        ("renamed_columns", "Columns that go together and have different names", renamed),
        ("duplicated_columns_reference", "Names that several columns of the reference share", repeated[0]),
        ("duplicated_columns_working", "Names that several columns of the working data share", repeated[1]),
    ) if columns]
    if not ordered:
        diagnostics.append(c.Diagnostic("column_order", "The common columns are in another order", "warning"))
    order_matters = profile is None or c.ToleranceRule().override(profile.global_rule).order_required
    if missing or extra or renamed or any(repeated) or (counted and rows[0] != rows[1]) \
            or (not ordered and order_matters):
        equivalence = "rejected"
    elif not counted:
        equivalence = "undetermined"
    else:
        equivalence = "exact" if ordered else "accepted"
    return c.LayerResult("structure", "completed", "full" if counted else "partial", tuple(metrics),
                         tuple(diagnostics), equivalence=equivalence)


def compare_types(reference: c.DatasetHandle, working: c.DatasetHandle, mapping: Optional[c.ColumnMap],
                  profile: c.ValidationProfile) -> c.LayerResult:
    """The types of the columns that go together. The name that each engine gives to a type is not a difference; its
    size, precision, unit or zone is. A compatible type is accepted only where the profile has
    ``allow_compatible_dtype``."""
    pairs = resolve_mapping(reference, working, mapping)
    if not pairs:
        return c.LayerResult("types", "completed", "not_evaluated", excluded=True, diagnostics=(
            c.Diagnostic("no_common_columns", "No column of the reference goes with one of the working data"),))
    layer = c.Scope("layer", layer="types")
    metrics: List[c.Metric] = []
    diagnostics: List[c.Diagnostic] = []
    counts = dict.fromkeys((semantics.SAME, semantics.COMPATIBLE, semantics.DIFFERENT, semantics.UNKNOWN), 0)
    accepted = rejected = 0
    for one, other in pairs:
        status = semantics.type_status(one, other)
        counts[status] += 1
        scope = c.Scope("column", layer="types", column=one.id)
        metrics += [c.Metric("types.status", status, scope=scope)]
        metrics += [c.Metric(f"types.{name}.{side}", value, scope=scope)
                    for side, column in (("reference", one), ("working", other))
                    for name, value in (("physical", column.physical_dtype), ("logical", column.logical_dtype))]
        if status == semantics.SAME:
            continue
        tolerated = status == semantics.COMPATIBLE and column_rule(profile, one).allow_compatible_dtype
        accepted += tolerated
        rejected += not tolerated and status != semantics.UNKNOWN
        reasons = [column.metadata[semantics.NOT_EVALUABLE] for column in (one, other)
                   if semantics.NOT_EVALUABLE in column.metadata]
        diagnostics.append(c.Diagnostic(f"type_{status}", {
            semantics.COMPATIBLE: "The types are different and their values can be compared",
            semantics.DIFFERENT: "The types are different and their values cannot be compared",
            semantics.UNKNOWN: "The values of the column cannot be read"}[status], "info" if tolerated else "warning", {
                "reference": one.id, "working": other.id, "accepted": tolerated,
                "reference_type": {"logical": one.logical_dtype, **semantics.type_details(one)},
                "working_type": {"logical": other.logical_dtype, **semantics.type_details(other)},
                **({"reasons": reasons} if reasons else {})}))
    metrics += [c.Metric(f"types.{name}", value, unit="columns", denominator=len(pairs), scope=layer)
                for name, value in (*counts.items(), ("accepted", accepted), ("rejected", rejected))]
    if rejected:
        equivalence = "rejected"
    elif counts[semantics.UNKNOWN]:
        equivalence = "undetermined"
    else:
        equivalence = "accepted" if accepted else "exact"
    lost = counts[semantics.UNKNOWN]
    covered = tuple(one.id for one, other in pairs if semantics.type_status(one, other) != semantics.UNKNOWN)
    return c.LayerResult("types", "completed", "partial" if lost else "full", tuple(metrics), tuple(diagnostics),
                         equivalence=equivalence, covered=covered if lost else ())
