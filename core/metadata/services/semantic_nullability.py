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

from django.core.exceptions import ValidationError


# These semantic roles require an explicitly non-null Serving contract.
# Other references are not automatically assumed to be safe.
SEMANTIC_KEY_REFERENCES = {
  ("SemanticDimensionKeyComponent", "target_column"): "Dimension key",
  ("SemanticHierarchyLevelKeyComponent", "target_column"): "Hierarchy level key",
  ("SemanticRelationshipComponent", "target_column"): "Dimension-side Relationship key",
}

NULLABLE_SEMANTIC_REFERENCES = frozenset({
  ("SemanticDimensionAttribute", "target_column"),
  ("SemanticDimension", "label_column"),
  ("SemanticHierarchyLevel", "label_column"),
  ("SemanticRelationshipComponent", "source_column"),
  ("SemanticMetric", "source_column"),
})


def semantic_key_nullability_issue(column, role):
  if column.nullable:
    return (f"{role} '{column.target_column_name}' must be declared NOT NULL. "
            "Choose a non-nullable Serving field or establish its non-null contract upstream.")
  return None


def require_nonnullable_semantic_keys(columns, role):
  issues = [message for column in columns
            if (message := semantic_key_nullability_issue(column, role))]
  if issues:
    raise ValidationError(issues)


def semantic_key_usages(column):
  """Find required non-null roles, including retained/inactive semantic definitions."""
  if not column.pk:
    return ()
  roles = []
  for relation in column._meta.related_objects:
    role = SEMANTIC_KEY_REFERENCES.get((relation.related_model.__name__, relation.field.name))
    if role and relation.related_model._base_manager.filter(**{relation.field.name: column.pk}).exists():
      roles.append(role)
  return tuple(roles)


def validate_semantic_column_nullability(column):
  if not column.nullable:
    return
  roles = semantic_key_usages(column)
  if roles:
    raise ValidationError(semantic_key_nullability_issue(column, ", ".join(roles)))
