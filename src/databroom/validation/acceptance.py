"""Whether a result is good enough: the rules of a profile over the metrics of the layers.

It reads metrics and nothing else, so other rules can be tried without comparing the data again. It is apart from
whether the data is the same: a rejected difference can be acceptable, and an accepted one can be too much.
"""

import math
import operator
from dataclasses import dataclass
from fractions import Fraction
from typing import Any, Dict, List, Optional, Sequence, Tuple

from databroom.validation import contracts as c

_OPERATORS = {"<": operator.lt, "<=": operator.le, ">": operator.gt, ">=": operator.ge, "==": operator.eq,
              "!=": operator.ne}
_COUNTS = ("cells", "rows", "columns", "values", "keys")
#: Why a rule could not be decided.
UNDETERMINED_REASONS = ("metric_missing", "not_evaluated", "no_value", "approximate", "type_mismatch", "coverage")


@dataclass(frozen=True)
class RuleOutcome(c._Contract):
    """What a rule gave. ``value`` is the metric it looked at; ``reason`` says why it is ``undetermined``."""

    rule: c.AcceptanceRule = c._read(c._one(c.AcceptanceRule))
    status: str = "undetermined"
    value: Any = c._read(c._decode, default=None)
    reason: Optional[str] = None

    def _check(self) -> None:
        c._is(self.rule, c.AcceptanceRule, "rule")
        c._choice(self.status, c.ACCEPTANCE, "status")
        c._set(self, "value", c._freeze(self.value, "'value'", non_finite=True))
        if self.reason is not None:
            c._choice(self.reason, UNDETERMINED_REASONS, "reason")
        if (self.status == "undetermined") != (self.reason is not None):
            raise c.ValidationError("invalid_spec", "'reason' goes with an undetermined rule, and only with it",
                                    "reason")


@dataclass(frozen=True)
class AcceptanceResult(c._Contract):
    """``passed`` when every rule is, ``rejected`` when one is, ``undetermined`` otherwise. It is ``undetermined`` too
    when every rule passed and a part of what they are about was not looked at (``not_certified``). The ``outcomes``
    have the critical rules first."""

    status: str
    outcomes: Tuple[RuleOutcome, ...] = c._read(c._list_of(RuleOutcome), default=())
    diagnostics: Tuple[c.Diagnostic, ...] = c._read(c._list_of(c.Diagnostic), default=())

    def _check(self) -> None:
        c._choice(self.status, c.ACCEPTANCE, "status")
        c._set(self, "outcomes", c._all(self.outcomes, RuleOutcome, "outcomes"))
        c._set(self, "diagnostics", c._all(self.diagnostics, c.Diagnostic, "diagnostics"))
        status = _together([outcome.status for outcome in self.outcomes])
        if status == "passed" and any(item.code == "not_certified" for item in self.diagnostics):
            status = "undetermined"
        if self.outcomes and self.status != status:
            raise c.ValidationError("invalid_spec", f"The rules do not add up to '{self.status}'", "status")


def _together(statuses: Sequence[str]) -> str:
    return next((status for status in ("rejected", "undetermined") if status in statuses), "passed")


def _layer_of(rule: c.AcceptanceRule) -> str:
    return rule.scope.layer or rule.metric_id.split(".")[0]


def _applies(rule: c.AcceptanceRule, scope: c.Scope) -> bool:
    if scope.layer is not None and _layer_of(rule) != scope.layer:
        return False
    return scope.column is None or rule.scope.column == scope.column


def _find(rule: c.AcceptanceRule, layers: Sequence[c.LayerResult]) -> Tuple[Optional[c.LayerResult],
                                                                            Optional[c.Metric]]:
    layer = next((layer for layer in layers if layer.layer_id == _layer_of(rule)), None)
    metrics = () if layer is None else layer.metrics
    return layer, next((metric for metric in metrics if metric.id == rule.metric_id
                        and metric.scope.column == rule.scope.column), None)


def _comparable(metric: c.Metric, threshold: Any) -> Optional[Tuple[Any, Any]]:
    """The value and the threshold when they are of the same kind. A decimal is written as text and is a number."""
    value = metric.value
    if metric.unit == "decimal" and isinstance(value, str) and not isinstance(threshold, bool):
        try:
            return Fraction(value), Fraction(str(threshold))  # 0.1 means one tenth
        except (ValueError, ZeroDivisionError):
            return None
    if isinstance(threshold, (bool, str)):
        return (value, threshold) if type(value) is type(threshold) else None
    return (value, threshold) if isinstance(value, (int, float)) and not isinstance(value, bool) else None


def _is_certain(rule: c.AcceptanceRule, layer: c.LayerResult, metric: c.Metric) -> bool:
    """Whether a rule that fails on a part of the data fails on all of it: a count over its limit only grows. What a
    sample does not have, rows or categories, may be in the rest."""
    counted = metric.unit in _COUNTS and not metric.id.endswith(".delta")
    grows = counted or metric.id in ("content.error.max_abs", "content.error.max_relative")
    return grows and rule.operator in ("<", "<=", "==") and metric.value >= rule.threshold \
        and layer.layer_id != "profile" and not (layer.layer_id == "matching" and layer.coverage == "sampled")


def _decide(rule: c.AcceptanceRule, layers: Sequence[c.LayerResult]) -> RuleOutcome:
    layer, metric = _find(rule, layers)

    def unknown(reason: str) -> RuleOutcome:
        return RuleOutcome(rule, "undetermined", None if metric is None else metric.value, reason)

    if layer is not None and layer.coverage == "not_evaluated":
        return unknown("not_evaluated")
    if layer is None or metric is None:
        return unknown("metric_missing")
    if metric.exactness != "exact":
        return unknown("approximate" if metric.exactness == "approximate" else "not_evaluated")
    if metric.value is None or (isinstance(metric.value, float) and math.isnan(metric.value)):
        return unknown("no_value")
    sides = _comparable(metric, rule.threshold)
    if sides is None:
        return unknown("type_mismatch")
    passed = _OPERATORS[rule.operator](*sides)
    whole = layer.coverage == "full" or rule.scope.column in layer.covered
    if not whole and (passed or not _is_certain(rule, layer, metric)):
        return unknown("coverage")
    return RuleOutcome(rule, "passed" if passed else "rejected", metric.value)


def _without_rules(layers: Sequence[c.LayerResult], scope: c.Scope) -> str:
    """Nothing was asked for: the comparison itself is the only rule, so what is not certified does not pass."""
    if scope.column is not None:
        return "undetermined"
    names = [name for name in c.LAYERS if name not in c.DESCRIPTIVE_LAYERS and scope.layer in (None, name)]
    found: Dict[str, str] = {layer.layer_id: layer.equivalence for layer in layers}
    states = [found.get(name, "undetermined") for name in names] or ["undetermined"]
    return _together(["passed" if state in ("exact", "accepted") else state for state in states])


def evaluate_acceptance(layers: Sequence[c.LayerResult], profile: c.ValidationProfile,
                        scope: Optional[c.Scope] = None) -> AcceptanceResult:
    """Apply the acceptance rules of ``profile`` to the metrics of ``layers``; with a ``scope``, only those about that
    layer or column.

    All of them have to pass. One that fails rejects the result; one that cannot be decided (its metric is not there,
    or was measured on a part of the data) leaves it ``undetermined``: it never passes. A rule on a column depends on
    that column only, and passes when the layer is ``partial`` because of others; the result of the whole is then
    ``undetermined``, unless the ``scope`` is the column. ``critical`` rules are told first. A rule of scope ``global``
    reads the metric of the whole layer. Without rules the layers themselves have to be ``exact`` or ``accepted``.
    """
    layers = c._all(layers, c.LayerResult, "layers")
    c._unique([layer.layer_id for layer in layers], "The layer")
    scope = scope or c.Scope()
    rules = sorted((rule for rule in profile.acceptance_rules if _applies(rule, scope)),
                   key=lambda rule: not rule.critical)
    if not rules:
        return AcceptanceResult(_without_rules(layers, scope), diagnostics=(c.Diagnostic(
            "no_rules", "No rule says what is good enough here: every compared layer has to be exact or accepted"),))
    outcomes: List[RuleOutcome] = [_decide(rule, layers) for rule in rules]
    status = _together([outcome.status for outcome in outcomes])
    used = {_layer_of(rule) for rule in rules}
    partial = [layer.layer_id for layer in layers if layer.layer_id in used and layer.coverage != "full"]
    if status == "passed" and partial and scope.column is None:
        return AcceptanceResult("undetermined", tuple(outcomes), (c.Diagnostic(
            "not_certified", "Every rule passes, but some columns of these layers were not looked at", "warning",
            {"layers": partial}),))
    return AcceptanceResult(status, tuple(outcomes))
