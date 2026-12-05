"""
elevata - Metadata-driven Data Platform Framework
Copyright © 2025-2026 Ilona Tag

This file is part of elevata.

elevata is free software: you can redistribute it and/or modify
it under the terms of the GNU Affero General Public License as
published by the Free Software Foundation, either version 3 of
the License, or (at your option) any later version.

elevata is distributed in the hope that it will be useful,
but WITHOUT ANY WARRANTY; without even the implied warranty of
MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the
GNU Affero General Public License for more details.

You should have received a copy of the GNU Affero General Public License
along with elevata. If not, see <https://www.gnu.org/licenses/>.

Contact: <https://github.com/elevata-labs/elevata>.
"""

from __future__ import annotations

from dataclasses import dataclass

from django.core.exceptions import ValidationError
from django.db import transaction

from metadata.services.calendar_contracts import (
  CALENDAR_PATHS, validate_calendar_relationship, validate_calendar_hierarchy,
)

from metadata.models import (
  SemanticHierarchy, SemanticHierarchyLevel, SemanticMetricExpressionNode,
  SemanticMetricTimeContext, SemanticRelationship,
)

RANGE_STRATEGIES = frozenset({
  "current", "year_to_date", "quarter_to_date", "month_to_date", "rolling",
})
SHIFT_STRATEGIES = frozenset({"none", "previous_period", "previous_year"})


def required_time_period(range_strategy: str, calendar_kind: str) -> str | None:
  """The period required by a cumulative range; current and rolling are independent."""
  period = {
    "year_to_date": "year", "quarter_to_date": "quarter", "month_to_date": "month",
  }.get(range_strategy)
  return f"fiscal_{period}" if period and calendar_kind == "fiscal" else period


def supported_time_ranges(hierarchy: SemanticHierarchy) -> frozenset[str]:
  """Offer only ranges with the necessary declared periods, without asserting readiness."""
  path = CALENDAR_PATHS.get(hierarchy.calendar_kind)
  if not path:
    return frozenset()
  periods = set(hierarchy.levels.values_list("calendar_period", flat=True))
  return frozenset(strategy for strategy in RANGE_STRATEGIES if (
    (strategy == "rolling" and bool(periods.intersection(path))) or
    (strategy != "rolling" and (required_time_period(strategy, hierarchy.calendar_kind) is None
      or required_time_period(strategy, hierarchy.calendar_kind) in periods))
  ))


@dataclass(frozen=True)
class TimeContextIssue:
  code: str
  message: str


@dataclass(frozen=True)
class TimeContextValidationResult:
  valid: bool
  issues: tuple[TimeContextIssue, ...]


@dataclass(frozen=True)
class TimeContextPlan:
  """Logical time intent only; no platform SQL or implicit today's date."""
  relationship_id: int
  hierarchy_id: int
  range_strategy: str
  shift_strategy: str
  rolling_count: int | None
  rolling_level_id: int | None


def validate_time_context(context: SemanticMetricTimeContext) -> TimeContextValidationResult:
  """Validate against authoritative Calendar metadata, never UI-supplied flags."""
  issues = []
  def add(code, message):
    issues.append(TimeContextIssue(code, message))

  if not context.metric_reference_id:
    add("METRIC_REFERENCE_REQUIRED", "Choose a Metric Reference.")
  elif context.metric_reference.node_type != "metric_reference":
    add("REFERENCE_TYPE", "Time Intelligence applies only to Metric References.")
  if not context.relationship_id:
    add("RELATIONSHIP_REQUIRED", "Choose a Calendar Relationship Role.")
  elif context.metric_reference_id and (
      context.relationship.semantic_model_id != context.metric_reference.metric.semantic_model_id):
    add("RELATIONSHIP_MODEL", "Choose a Relationship Role from this Derived Metric's Model.")
  if not context.hierarchy_id:
    add("HIERARCHY_REQUIRED", "Choose a Calendar Hierarchy.")
  elif context.relationship_id and context.hierarchy.dimension_id != context.relationship.dimension_id:
    add("HIERARCHY_DIMENSION", "The selected Hierarchy does not belong to the Relationship's Dimension.")
  if context.range_strategy not in RANGE_STRATEGIES:
    add("RANGE_INVALID", "Choose a supported Time Range strategy.")
  if context.shift_strategy not in SHIFT_STRATEGIES:
    add("SHIFT_INVALID", "Choose NONE, PREVIOUS_PERIOD or PREVIOUS_YEAR.")
  if context.range_strategy == "rolling":
    if context.rolling_count is None or context.rolling_count <= 0:
      add("ROLLING_COUNT", "Enter a positive number of Calendar periods for ROLLING.")
    if not context.rolling_level_id:
      add("ROLLING_LEVEL", "Choose a Calendar Level for ROLLING.")
    elif context.hierarchy_id and context.rolling_level.hierarchy_id != context.hierarchy_id:
      add("ROLLING_HIERARCHY", "The rolling Level must belong to the selected Calendar Hierarchy.")
  elif context.rolling_count is not None or context.rolling_level_id:
    add("ROLLING_ONLY", "Clear rolling fields for a non-ROLLING Time Range.")

  if context.relationship_id:
    for issue in validate_calendar_relationship(context.relationship):
      add(issue.code, issue.message)
  if context.hierarchy_id:
    for issue in validate_calendar_hierarchy(context.hierarchy):
      add(issue.code, issue.message)
  if context.hierarchy_id:
    required = required_time_period(context.range_strategy, context.hierarchy.calendar_kind)
    if required and not context.hierarchy.levels.filter(calendar_period=required).exists():
      add('TIME_PERIOD_UNSUPPORTED', f'The selected Calendar hierarchy does not define {required}.')
  if context.range_strategy == 'rolling' and context.rolling_level_id and context.hierarchy_id:
    if context.rolling_level.calendar_period not in CALENDAR_PATHS.get(context.hierarchy.calendar_kind, ()):
      add('ROLLING_PERIOD_INVALID', 'Choose a typed Calendar level for ROLLING.')

  return TimeContextValidationResult(not issues, tuple(issues))


def describe_time_context(context: SemanticMetricTimeContext) -> TimeContextPlan:
  """Return declarative intent; the Calendar-aware evaluator must validate before execution."""
  problems = validate_time_context_structure(context)
  if problems:
    raise ValidationError([issue.message for issue in problems])
  return TimeContextPlan(
    relationship_id=context.relationship_id, hierarchy_id=context.hierarchy_id,
    range_strategy=context.range_strategy, shift_strategy=context.shift_strategy,
    rolling_count=context.rolling_count, rolling_level_id=context.rolling_level_id,
  )


def validate_time_context_structure(context: SemanticMetricTimeContext) -> tuple[TimeContextIssue, ...]:
  """Use for editing before Calendar publication is complete; not a publication gate."""
  result = validate_time_context(context)
  # Draft editing may proceed while Calendar publication is incomplete.
  # Publication uses validate_time_context() without exclusions.
  calendar_codes = {
    'NO_CALENDAR', 'CALENDAR_NOT_READY', 'NOT_SERVING', 'INVALID_BIZCORE',
    'SERVING_LINEAGE', 'CALENDAR_INACTIVE', 'CALENDAR_GRAIN', 'CALENDAR_DIMENSION_KEY',
    'FISCAL_DISABLED',
    'CALENDAR_LEVELS', 'CALENDAR_LEVEL_KEY', 'CALENDAR_CARDINALITY',
    'CALENDAR_KEYS',
  }
  return tuple(issue for issue in result.issues if issue.code not in calendar_codes)


@transaction.atomic
def set_metric_time_context(*, metric_reference: SemanticMetricExpressionNode,
    relationship: SemanticRelationship, hierarchy: SemanticHierarchy,
    range_strategy: str = "current", shift_strategy: str = "none",
    rolling_count: int | None = None,
    rolling_level: SemanticHierarchyLevel | None = None) -> SemanticMetricTimeContext:
  """Maintain one Time Context per Metric Reference without replacing its identity."""
  metric_reference = SemanticMetricExpressionNode.objects.select_for_update().get(pk=metric_reference.pk)
  relationship = SemanticRelationship.objects.select_for_update().filter(pk=relationship.pk).first()
  if relationship is None:
    raise ValidationError("The selected Relationship Role no longer exists.")
  hierarchy = SemanticHierarchy.objects.select_for_update().filter(pk=hierarchy.pk).first()
  if hierarchy is None:
    raise ValidationError("The selected Calendar Hierarchy no longer exists.")
  if rolling_level is not None:
    rolling_level = SemanticHierarchyLevel.objects.filter(pk=rolling_level.pk).first()
    if rolling_level is None:
      raise ValidationError("The selected Calendar Level no longer exists.")
  candidate = SemanticMetricTimeContext(
    metric_reference=metric_reference, relationship=relationship, hierarchy=hierarchy,
    range_strategy=range_strategy, shift_strategy=shift_strategy,
    rolling_count=rolling_count, rolling_level=rolling_level,
  )
  issues = validate_time_context_structure(candidate)
  if issues:
    raise ValidationError([issue.message for issue in issues])
  existing = SemanticMetricTimeContext.objects.select_for_update().filter(
    metric_reference=metric_reference,
  ).first()
  if existing:
    for field in (
      "relationship", "hierarchy", "range_strategy", "shift_strategy",
      "rolling_count", "rolling_level",
    ):
      setattr(existing, field, getattr(candidate, field))
    existing.full_clean()
    existing.save()
    return existing
  candidate.full_clean()
  candidate.save()
  return candidate


@transaction.atomic
def clear_metric_time_context(*, metric_reference: SemanticMetricExpressionNode) -> None:
  SemanticMetricTimeContext.objects.filter(metric_reference=metric_reference).delete()
