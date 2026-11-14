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

from django.core.exceptions import ValidationError
from django.db import transaction
from django.db.models import F, Max

from metadata.models import (
  SemanticHierarchy,
  SemanticHierarchyLevel,
  SemanticHierarchyLevelKeyComponent,
  TargetColumn,
)


def _level_columns(level: SemanticHierarchyLevel, ids: Iterable[int]) -> tuple[TargetColumn, ...]:
  ids = tuple(int(value) for value in ids)
  if len(ids) != len(set(ids)):
    raise ValidationError("Each Hierarchy level key must be selected only once.")
  columns = tuple(
    TargetColumn.objects.filter(
      pk__in=ids,
      target_dataset=level.hierarchy.dimension.source_dataset,
      active=True,
    ).order_by("ordinal_position", "pk")
  )
  if len(columns) != len(ids):
    raise ValidationError("Hierarchy level keys must be active fields of the Dimension Serving dataset.")
  return columns


@transaction.atomic
def set_hierarchy_level_keys(level: SemanticHierarchyLevel, *, column_ids: Iterable[int]) -> None:
  columns = _level_columns(level, column_ids)
  if not columns:
    raise ValidationError("Select at least one key field for this Hierarchy level.")
  ids = {column.pk for column in columns}
  level.key_components.exclude(target_column_id__in=ids).delete()
  existing = set(level.key_components.values_list("target_column_id", flat=True))
  for column in columns:
    if column.pk not in existing:
      SemanticHierarchyLevelKeyComponent.objects.create(hierarchy_level=level, target_column=column)


@transaction.atomic
def reorder_hierarchy_levels(hierarchy: SemanticHierarchy, *, level_ids: Iterable[int]) -> None:
  """Set one complete detail-to-coarse path, preserving logical level identities."""
  ids = tuple(int(value) for value in level_ids)
  if len(ids) != len(set(ids)):
    raise ValidationError("A Hierarchy level may occur only once in the requested order.")
  # Lock the owning hierarchy so concurrent level writes through this service serialize.
  SemanticHierarchy.objects.select_for_update().get(pk=hierarchy.pk)
  levels = list(hierarchy.levels.select_for_update().all())
  current_ids = {level.pk for level in levels}
  if set(ids) != current_ids or len(ids) != len(levels):
    raise ValidationError("Include each level of this Hierarchy exactly once when reordering.")
  if not ids:
    return
  # Move every ordinal into a distinct temporary range first. This avoids
  # the unique(hierarchy, ordinal_position) constraint during swaps on SQLite.
  max_position = max(level.ordinal_position for level in levels)
  offset = max_position + len(levels) + 1
  hierarchy.levels.update(ordinal_position=F("ordinal_position") + offset)
  for index, level_id in enumerate(ids, 1):
    SemanticHierarchyLevel.objects.filter(pk=level_id, hierarchy=hierarchy).update(
      ordinal_position=index,
    )


@transaction.atomic
def add_hierarchy_level(
  hierarchy: SemanticHierarchy,
  *,
  name: str,
  key_column_ids: Iterable[int],
  label_column_id: int | None = None,
  after_level_id: int | None = None,
) -> SemanticHierarchyLevel:
  """Append a level, then optionally place it after an existing level."""
  SemanticHierarchy.objects.select_for_update().get(pk=hierarchy.pk)
  previous = list(hierarchy.levels.order_by("ordinal_position", "pk"))
  previous_ids = [level.pk for level in previous]
  if after_level_id is not None and after_level_id not in previous_ids:
    raise ValidationError("The selected insertion point does not belong to this Hierarchy.")
  label = None
  if label_column_id is not None:
    label = TargetColumn.objects.filter(
      pk=label_column_id,
      target_dataset=hierarchy.dimension.source_dataset,
      active=True,
    ).first()
    if label is None:
      raise ValidationError("Select a label field from the Dimension Serving dataset.")
  next_position = (max((level.ordinal_position for level in previous), default=0) + 1)
  level = SemanticHierarchyLevel(
    hierarchy=hierarchy, name=(name or "").strip(),
    label_column=label, ordinal_position=next_position,
  )
  level.full_clean()
  level.save()
  set_hierarchy_level_keys(level, column_ids=key_column_ids)
  if after_level_id is not None:
    insert_at = previous_ids.index(after_level_id) + 1
    previous_ids.insert(insert_at, level.pk)
  else:
    previous_ids.append(level.pk)
  reorder_hierarchy_levels(hierarchy, level_ids=previous_ids)
  return level


@transaction.atomic
def remove_hierarchy_level(level: SemanticHierarchyLevel) -> None:
  hierarchy = level.hierarchy
  SemanticHierarchy.objects.select_for_update().get(pk=hierarchy.pk)
  level.delete()
  remaining_ids = list(hierarchy.levels.order_by("ordinal_position", "pk").values_list("pk", flat=True))
  reorder_hierarchy_levels(hierarchy, level_ids=remaining_ids)
