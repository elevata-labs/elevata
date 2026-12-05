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

from metadata.models import (
  SemanticHierarchy, SemanticHierarchyLevel, SemanticMetricContextOverride,
  SemanticMetricExpressionNode, SemanticRelationship,
)


@dataclass(frozen=True)
class ContextValidationResult:
  valid: bool
  issues: tuple[str, ...]


@dataclass(frozen=True)
class EffectiveRelationshipContext:
  level_id: int | None
  include_grouping: bool
  filter_action: str


def validate_context_override(override: SemanticMetricContextOverride) -> ContextValidationResult:
  """Validate metadata-level relationships; ancestry depends on the current query context."""
  issues = []
  if override.state not in {"current", "roll_up", "remove"}:
    issues.append("Choose CURRENT, ROLL_UP or REMOVE.")
  if not override.metric_reference_id or override.metric_reference.node_type != "metric_reference":
    issues.append("Select a Metric Reference node in the Derived Metric expression.")
  if not override.relationship_id:
    issues.append("Select a Relationship Role.")
  elif override.metric_reference_id and override.relationship.semantic_model_id != override.metric_reference.metric.semantic_model_id:
    issues.append("The Relationship Role must belong to the Derived Metric's Model.")
  if override.state == "roll_up":
    if not override.hierarchy_id or not override.target_level_id:
      issues.append("ROLL_UP requires a Hierarchy and target Level.")
    else:
      if override.relationship_id and override.hierarchy.dimension_id != override.relationship.dimension_id:
        issues.append("The Hierarchy must belong to this Relationship's Dimension.")
      if override.target_level.hierarchy_id != override.hierarchy_id:
        issues.append("The target Level must belong to the selected Hierarchy.")
  elif override.hierarchy_id or override.target_level_id:
    issues.append("CURRENT and REMOVE do not specify a target Hierarchy or Level.")
  return ContextValidationResult(not issues, tuple(dict.fromkeys(issues)))


def resolve_relationship_context(*, override: SemanticMetricContextOverride | None,
    current_level: SemanticHierarchyLevel | None) -> EffectiveRelationshipContext:
  """A rollup coarsens only. Unaffected relationships are handled by the caller."""
  if override is None:
    return EffectiveRelationshipContext(current_level.pk if current_level else None, True, "keep")
  result = validate_context_override(override)
  if not result.valid:
    raise ValidationError(result.issues)
  if override.state == "current":
    return EffectiveRelationshipContext(current_level.pk if current_level else None, True, "keep")
  if override.state == "remove":
    return EffectiveRelationshipContext(None, False, "remove_role_grouping_and_filters")
  if current_level is None or current_level.hierarchy_id != override.hierarchy_id:
    raise ValidationError("ROLL_UP requires a current Level in the selected Hierarchy.")
  target = override.target_level
  if current_level.ordinal_position >= target.ordinal_position:
    return EffectiveRelationshipContext(current_level.pk, True, "keep")
  return EffectiveRelationshipContext(target.pk, True, "lift_finer_role_filters")


@transaction.atomic
def set_metric_context_override(*, metric_reference: SemanticMetricExpressionNode,
    relationship: SemanticRelationship, state: str,
    hierarchy: SemanticHierarchy | None = None,
    target_level: SemanticHierarchyLevel | None = None) -> SemanticMetricContextOverride | None:
  """Store at most one declarative context override per reference and role."""
  if state not in {"current", "roll_up", "remove"}:
    raise ValidationError("Choose CURRENT, ROLL_UP or REMOVE.")
  if metric_reference.node_type != "metric_reference":
    raise ValidationError("Only Metric References can have context overrides.")
  relationship = SemanticRelationship.objects.select_for_update().filter(pk=relationship.pk).first()
  if relationship is None:
    raise ValidationError("The selected Relationship Role no longer exists.")
  if metric_reference.metric.semantic_model_id != relationship.semantic_model_id:
    raise ValidationError("Choose a Relationship Role from the Derived Metric's Model.")
  if state == "current":
    if hierarchy is not None or target_level is not None:
      raise ValidationError("CURRENT cannot specify a Hierarchy or Level.")
    SemanticMetricContextOverride.objects.filter(
      metric_reference=metric_reference, relationship=relationship,
    ).delete()
    return None
  if hierarchy is not None:
    hierarchy = SemanticHierarchy.objects.select_for_update().filter(pk=hierarchy.pk).first()
    if hierarchy is None:
      raise ValidationError("The selected Hierarchy no longer exists.")
  if target_level is not None:
    target_level = SemanticHierarchyLevel.objects.filter(pk=target_level.pk).first()
    if target_level is None:
      raise ValidationError("The selected Hierarchy Level no longer exists.")
  candidate = SemanticMetricContextOverride(
    metric_reference=metric_reference, relationship=relationship, state=state,
    hierarchy=hierarchy, target_level=target_level,
  )
  validity = validate_context_override(candidate)
  if not validity.valid:
    raise ValidationError(validity.issues)
  existing = SemanticMetricContextOverride.objects.select_for_update().filter(
    metric_reference=metric_reference, relationship=relationship,
  ).first()
  if existing:
    existing.state, existing.hierarchy, existing.target_level = state, hierarchy, target_level
    existing.full_clean()
    existing.save()
    return existing
  candidate.full_clean()
  candidate.save()
  return candidate
