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

from metadata.constants import (
  SEMANTIC_AGGREGATION_CHOICES,
  SEMANTIC_ROLLUP_STRATEGY_CHOICES,
)
from metadata.services.calendar_contracts import validate_calendar_relationship, validate_calendar_hierarchy
from metadata.services.semantic_relationships import validate_semantic_relationship

from metadata.models import (
  SemanticMetric,
  SemanticDimension,
  SemanticMetricRollupBehavior,
  SemanticRelationship,
  TargetColumn,
)


NUMERIC_TYPES = frozenset({"INTEGER", "BIGINT", "DECIMAL", "FLOAT"})
ORDERABLE_TYPES = NUMERIC_TYPES | frozenset({"DATE", "TIME", "TIMESTAMP", "STRING"})
VALID_AGGREGATIONS = frozenset(value for value, _ in SEMANTIC_AGGREGATION_CHOICES)
VALID_ROLLUPS = frozenset(value for value, _ in SEMANTIC_ROLLUP_STRATEGY_CHOICES)
ORDERED_ROLLUPS = frozenset({"last_available", "first_available"})


@dataclass(frozen=True)
class MetricValidationResult:
  valid: bool
  issues: tuple[str, ...]


@dataclass(frozen=True)
class RollupValidationResult:
  valid: bool
  issues: tuple[str, ...]


def validate_base_metric(metric: SemanticMetric) -> MetricValidationResult:
  """Validate a structured Base Metric without changing metadata."""
  issues = []
  if metric.metric_type != "base":
    issues.append("This validator accepts Base Metrics only; Derived Metrics have a separate contract.")
  if not metric.semantic_model_id:
    issues.append("Assign the Metric to a Semantic Model.")
  else:
    model = metric.semantic_model
    if model.fact_dataset.target_schema.short_name != "serving":
      issues.append("Choose a Serving Fact Dataset for the Semantic Model.")
    if not model.fact_dataset.active:
      issues.append("Activate the Fact Dataset before publishing this Metric.")
    if not model.active:
      issues.append("Activate the Semantic Model before publishing its Metrics.")
  if not metric.source_column_id:
    issues.append("Choose a source column from the Model's Serving Fact Dataset.")
  else:
    column = metric.source_column
    if metric.semantic_model_id and column.target_dataset_id != metric.semantic_model.fact_dataset_id:
      issues.append("The Metric source must belong to its Model's Fact Dataset.")
    if not column.active:
      issues.append("Choose an active Serving column; this source field is retired.")
    if metric.base_aggregation in {"sum", "average"} and column.datatype not in NUMERIC_TYPES:
      issues.append("SUM and AVERAGE require a numeric Serving column.")
    if metric.base_aggregation in {"min", "max"} and column.datatype not in ORDERABLE_TYPES:
      issues.append("MIN and MAX require an orderable Serving column.")
  if metric.base_aggregation not in VALID_AGGREGATIONS:
    issues.append("Select SUM, COUNT, COUNT DISTINCT, AVERAGE, MIN or MAX.")
  if not metric.active:
    issues.append("Reactivate the Metric before publishing it.")
  return MetricValidationResult(valid=not issues, issues=tuple(dict.fromkeys(issues)))


def validate_metric_rollup(behavior: SemanticMetricRollupBehavior) -> RollupValidationResult:
  """Validate relationship-scoped rollup, failing closed on unproven time ordering."""
  issues = []
  if behavior.strategy not in VALID_ROLLUPS:
    issues.append("Select a supported relationship-specific Rollup Strategy.")
  if not behavior.metric_id or not behavior.relationship_id:
    issues.append("Choose both a Metric and a Relationship Role.")
    return RollupValidationResult(False, tuple(issues))
  if behavior.metric.metric_type != "base":
    issues.append("Assign Rollup Behavior to a Base Metric, not a Derived Metric.")
  if behavior.metric.semantic_model_id != behavior.relationship.semantic_model_id:
    issues.append("Choose a Relationship Role belonging to the same Semantic Model as the Metric.")
  if behavior.strategy != "default":
    issues.extend(validate_semantic_relationship(behavior.relationship).issues)
    if behavior.relationship.cardinality not in {"n_to_1", "1_to_1"}:
      issues.append("Rollup Behavior requires a many-to-one or one-to-one Relationship.")
  if behavior.strategy == "average" and behavior.metric.source_column_id and (
      behavior.metric.base_aggregation in {"min", "max"}
      and behavior.metric.source_column.datatype not in NUMERIC_TYPES):
    issues.append("AVERAGE rollup requires numeric Metric results.")
  if behavior.strategy in ORDERED_ROLLUPS:
    for issue in validate_calendar_relationship(behavior.relationship):
      issues.append(issue.message)
    # A Calendar relationship is ordered only when a valid typed date hierarchy
    # is declared; ordinary Dimensions or name conventions do not qualify.
    hierarchies = behavior.relationship.dimension.hierarchies.exclude(calendar_kind="")
    if not any(not validate_calendar_hierarchy(hierarchy) for hierarchy in hierarchies):
      issues.append(
        "Define a valid typed Calendar hierarchy before using FIRST_AVAILABLE or LAST_AVAILABLE."
      )
  return RollupValidationResult(valid=not issues, issues=tuple(dict.fromkeys(issues)))


def derive_base_metric_additivity(metric: SemanticMetric) -> str:
  """Derive a catalog classification; never persist another source of truth."""
  result = validate_base_metric(metric)
  if not result.valid:
    return "unknown"
  behaviors = list(metric.rollup_behaviors.exclude(strategy="default"))
  if any(not validate_metric_rollup(behavior).valid for behavior in behaviors):
    return "unknown"
  special = [behavior.strategy for behavior in behaviors]
  if metric.base_aggregation == "sum" and not special:
    return "additive"
  if metric.base_aggregation == "sum" and special and all(
    strategy in ORDERED_ROLLUPS for strategy in special
  ):
    return "semi_additive"
  return "non_additive"


@transaction.atomic
def create_base_metric(
  *, semantic_model, name: str, source_column: TargetColumn,
  base_aggregation: str, description: str = "", format: str = "", unit: str = "",
) -> SemanticMetric:
  """Create one Base Metric after checking its complete local source contract."""
  if not (name or "").strip():
    raise ValidationError("Give the Metric a business name.")
  metric = SemanticMetric(
    semantic_model=semantic_model, name=name.strip(), description=description,
    metric_type="base", source_column=source_column, base_aggregation=base_aggregation,
    format=format, unit=unit,
  )
  metric.full_clean()
  result = validate_base_metric(metric)
  # Incomplete *model* readiness may remain repairable, but the source and
  # aggregation definition of a newly created Base Metric must be valid.
  if any(issue in result.issues for issue in (
    "The Metric source must belong to its Model's Fact Dataset.",
    "Choose an active Serving column; this source field is retired.",
    "SUM and AVERAGE require a numeric Serving column.",
    "MIN and MAX require an orderable Serving column.",
    "Select SUM, COUNT, COUNT DISTINCT, AVERAGE, MIN or MAX.",
  )):
    raise ValidationError(result.issues)
  metric.save()
  return metric


@transaction.atomic
def set_metric_rollup(
  *, metric: SemanticMetric, relationship: SemanticRelationship, strategy: str,
) -> SemanticMetricRollupBehavior | None:
  """Set one override for one Relationship Role; DEFAULT stores no redundant row."""
  if strategy not in VALID_ROLLUPS:
    raise ValidationError("Choose a supported Rollup Strategy.")
  metric = SemanticMetric.objects.select_for_update().get(pk=metric.pk)
  if metric.metric_type != "base":
    raise ValidationError("Rollup Behavior may only be assigned to a Base Metric.")
  relationship = SemanticRelationship.objects.select_for_update().filter(pk=relationship.pk).first()
  if relationship is None:
    raise ValidationError("The selected Relationship Role no longer exists.")
  if relationship.semantic_model_id != metric.semantic_model_id:
    raise ValidationError("Choose a Relationship Role from this Metric's Semantic Model.")
  # Serialize ordered-rollup authoring with deletion of a Calendar hierarchy.
  SemanticDimension.objects.select_for_update().get(pk=relationship.dimension_id)
  if strategy == "default":
    SemanticMetricRollupBehavior.objects.filter(metric=metric, relationship=relationship).delete()
    return None
  proposed = SemanticMetricRollupBehavior(
    metric=metric, relationship=relationship, strategy=strategy,
  )
  result = validate_metric_rollup(proposed)
  if not result.valid:
    raise ValidationError(result.issues)
  existing = SemanticMetricRollupBehavior.objects.filter(
    metric=metric, relationship=relationship,
  ).first()
  if existing:
    existing.strategy = strategy
    existing.full_clean()
    existing.save(update_fields=["strategy", "updated_at"])
    return existing
  proposed.full_clean()
  proposed.save()
  return proposed
