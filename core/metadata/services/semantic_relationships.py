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

from collections.abc import Iterable
from dataclasses import dataclass

from django.core.exceptions import ValidationError
from django.db import transaction

from metadata.constants import RELATIONSHIP_TYPE_CHOICES
from metadata.models import (
  SemanticDimension,
  SemanticModel,
  SemanticRelationship,
  SemanticRelationshipComponent,
  TargetColumn,
)
from metadata.services.semantic_nullability import (
  require_nonnullable_semantic_keys, semantic_key_nullability_issue,
)


@dataclass(frozen=True)
class RelationshipValidationResult:
  valid: bool
  issues: tuple[str, ...]


def relationship_name_issues(rows):
  """Validate names across one Model, independent of ORM or consumer."""
  by_dimension = {}
  names = set()
  issues = []
  for dimension_id, dimension_name, role in rows:
    role = (role or "").strip()
    by_dimension.setdefault(dimension_id, []).append(role)
    name = (role or dimension_name).strip().casefold()
    if name in names:
      issues.append("Analytical Relationship names must be unique within a Semantic Model.")
    names.add(name)
  if any(len(roles) > 1 and not all(roles) for roles in by_dimension.values()):
    issues.append("Assign distinct business roles to all Relationships using the same Dimension.")
  return list(dict.fromkeys(issues))


def _column_map(
  model: SemanticModel,
  dimension: SemanticDimension,
  pairs: Iterable[tuple[int, int]],
) -> tuple[tuple[TargetColumn, TargetColumn], ...]:
  """Resolve explicit source-to-target key pairs without inferring their business meaning."""
  pairs = tuple((int(source), int(target)) for source, target in pairs)
  if not pairs:
    raise ValidationError("Choose at least one Fact-to-Dimension key mapping.")
  sources = [source for source, _ in pairs]
  targets = [target for _, target in pairs]
  if len(sources) != len(set(sources)) or len(targets) != len(set(targets)):
    raise ValidationError("Each Fact and Dimension key field may occur only once in a Relationship.")
  source_columns = {
    column.pk: column for column in TargetColumn.objects.filter(
      pk__in=sources, target_dataset=model.fact_dataset, active=True,
    )
  }
  target_columns = {
    column.pk: column for column in TargetColumn.objects.filter(
      pk__in=targets, target_dataset=dimension.source_dataset, active=True,
    )
  }
  if len(source_columns) != len(sources):
    raise ValidationError("Choose active source columns from the Model's Serving Fact Dataset.")
  if len(target_columns) != len(targets):
    raise ValidationError("Choose active target columns from the Dimension's Serving Dataset.")
  require_nonnullable_semantic_keys(target_columns.values(), "Dimension-side Relationship key")
  return tuple((source_columns[source], target_columns[target]) for source, target in pairs)


def validate_semantic_relationship(relationship: SemanticRelationship) -> RelationshipValidationResult:
  """Read-only contract validation; incomplete metadata remains repairable."""
  issues = []
  model = relationship.semantic_model
  dimension = relationship.dimension
  if model.fact_dataset.target_schema.short_name != "serving":
    issues.append("Choose a Serving Fact Dataset for the Semantic Model.")
  if dimension.source_dataset.target_schema.short_name != "serving":
    issues.append("Choose a Serving dataset for the Dimension.")
  if not model.fact_dataset.active or not dimension.source_dataset.active:
    issues.append("Activate both Serving datasets before using this Relationship.")
  if not dimension.active:
    issues.append("Activate the Dimension before using this Relationship.")
  if relationship.cardinality not in dict(RELATIONSHIP_TYPE_CHOICES):
    issues.append("Choose an explicit Relationship cardinality.")
  issues.extend(relationship_name_issues([
    (r.dimension_id, r.dimension.name, r.role)
    for r in model.relationships.select_related("dimension")
  ]))
  pairs = list(relationship.components.select_related("source_column", "target_column"))
  if not pairs:
    issues.append("Map at least one Fact key to its corresponding Dimension key.")
  seen_sources = set()
  seen_targets = set()
  for pair in pairs:
    if pair.source_column.target_dataset_id != model.fact_dataset_id or not pair.source_column.active:
      issues.append("A source mapping does not belong to the active Serving Fact fields; repair it.")
    if pair.target_column.target_dataset_id != dimension.source_dataset_id or not pair.target_column.active:
      issues.append("A target mapping does not belong to the active Serving Dimension fields; repair it.")
    issue = semantic_key_nullability_issue(pair.target_column, "Dimension-side Relationship key")
    if issue:
      issues.append(issue)
    if pair.source_column_id in seen_sources or pair.target_column_id in seen_targets:
      issues.append("A key field is mapped more than once; remove the duplicate mapping.")
    seen_sources.add(pair.source_column_id)
    seen_targets.add(pair.target_column_id)
  expected_keys = set(dimension.key_components.values_list("target_column_id", flat=True))
  if not expected_keys:
    issues.append("Define the Dimension key before using this Relationship.")
  elif seen_targets != expected_keys:
    issues.append("Map every Dimension key component exactly once; do not use unrelated attributes as keys.")
  return RelationshipValidationResult(valid=not issues, issues=tuple(dict.fromkeys(issues)))


@transaction.atomic
def create_semantic_relationship(
  *,
  semantic_model: SemanticModel,
  dimension: SemanticDimension,
  role: str,
  cardinality: str,
  column_pairs: Iterable[tuple[int, int]],
) -> SemanticRelationship:
  """Create an explicitly declared role and its full key mapping atomically."""
  role = (role or "").strip()
  SemanticModel.objects.select_for_update().get(pk=semantic_model.pk)
  if cardinality not in dict(RELATIONSHIP_TYPE_CHOICES):
    raise ValidationError("Choose a valid source-to-target cardinality.")
  if semantic_model.fact_dataset.target_schema.short_name != "serving":
    raise ValidationError("A Semantic Model requires a Serving Fact Dataset.")
  if dimension.source_dataset.target_schema.short_name != "serving":
    raise ValidationError("A Semantic Dimension requires a Serving dataset.")
  pairs = _column_map(semantic_model, dimension, column_pairs)
  keys = set(dimension.key_components.values_list("target_column_id", flat=True))
  if not keys or {target.pk for _, target in pairs} != keys:
    raise ValidationError("Map the complete Dimension key, with no extra target fields.")
  relationship = SemanticRelationship(
    semantic_model=semantic_model, dimension=dimension,
    role=role, cardinality=cardinality,
  )
  relationship.full_clean()
  relationship.save()
  for source, target in pairs:
    SemanticRelationshipComponent.objects.create(
      relationship=relationship, source_column=source, target_column=target,
    )
  return relationship


@transaction.atomic
def set_semantic_relationship_mapping(
  relationship: SemanticRelationship,
  *,
  column_pairs: Iterable[tuple[int, int]],
) -> None:
  """Replace the mapping in one transaction; do not silently change the selected Role."""
  locked = SemanticRelationship.objects.select_for_update().get(pk=relationship.pk)
  pairs = _column_map(locked.semantic_model, locked.dimension, column_pairs)
  keys = set(locked.dimension.key_components.values_list("target_column_id", flat=True))
  if not keys or {target.pk for _, target in pairs} != keys:
    raise ValidationError("Map every current Dimension key field exactly once.")
  desired = {(source.pk, target.pk) for source, target in pairs}
  existing = {
    (component.source_column_id, component.target_column_id): component
    for component in locked.components.all()
  }
  # A changed pairing can violate either unique constraint during incremental edits.
  # Remove the obsolete pairs first, then insert only missing pairs.
  for key, component in existing.items():
    if key not in desired:
      component.delete()
  for source, target in pairs:
    if (source.pk, target.pk) not in existing:
      SemanticRelationshipComponent.objects.create(
        relationship=locked, source_column=source, target_column=target,
      )
