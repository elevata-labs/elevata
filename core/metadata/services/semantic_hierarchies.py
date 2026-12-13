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
from django.db.models import F, Q

from metadata.models import (
  SemanticHierarchy,
  SemanticDimension,
  SemanticMetricRollupBehavior,
  SemanticHierarchyLevel,
  SemanticHierarchyLevelKeyComponent,
  TargetColumn,
  SemanticMetricContextOverride,
  SemanticMetricTimeContext,
)
from metadata.services.semantic_nullability import require_nonnullable_semantic_keys


def hierarchy_is_referenced(hierarchy: SemanticHierarchy) -> bool:
  return (
    SemanticMetricContextOverride.objects.filter(
      Q(hierarchy=hierarchy) | Q(target_level__hierarchy=hierarchy),
    ).exists()
    or SemanticMetricTimeContext.objects.filter(
      Q(hierarchy=hierarchy) | Q(rolling_level__hierarchy=hierarchy),
    ).exists()
  )


def hierarchy_required_by_ordered_rollup(hierarchy: SemanticHierarchy) -> bool:
  """Protect the last verified Calendar path, not an arbitrary hierarchy identity."""
  if not hierarchy.calendar_kind:
    return False
  from metadata.services.semantic_metrics import ORDERED_ROLLUPS
  from metadata.services.calendar_contracts import validate_calendar_hierarchy
  if not SemanticMetricRollupBehavior.objects.filter(
      relationship__dimension_id=hierarchy.dimension_id,
      strategy__in=ORDERED_ROLLUPS,
  ).exists():
    return False
  if validate_calendar_hierarchy(hierarchy):
    return False
  return not any(
    not validate_calendar_hierarchy(other)
    for other in hierarchy.dimension.hierarchies.exclude(pk=hierarchy.pk).exclude(calendar_kind="")
  )


def _locked_hierarchy(hierarchy):
  return SemanticHierarchy.objects.select_for_update().get(pk=hierarchy.pk)


def _require_structure_change(hierarchy):
  if hierarchy.calendar_kind:
    raise ValidationError("Calendar hierarchy levels follow the generated period path.")
  if hierarchy_is_referenced(hierarchy):
    raise ValidationError("This Hierarchy is used by a Metric context. Remove the context reference before changing its level keys or path.")


@transaction.atomic
def delete_hierarchy(hierarchy: SemanticHierarchy) -> None:
  SemanticDimension.objects.select_for_update().get(pk=hierarchy.dimension_id)
  hierarchy = _locked_hierarchy(hierarchy)
  if hierarchy_is_referenced(hierarchy):
    raise ValidationError("This Hierarchy cannot be deleted while referenced by a Metric context.")
  if hierarchy_required_by_ordered_rollup(hierarchy):
    raise ValidationError("This is the last valid Calendar hierarchy required by First Available or Last Available Rollup Behavior.")
  hierarchy.delete()


@transaction.atomic
def edit_hierarchy_level(level: SemanticHierarchyLevel, *, name: str,
    label_column_id: int | None, key_column_ids: Iterable[int] | None = None) -> None:
  hierarchy = _locked_hierarchy(level.hierarchy)
  level = hierarchy.levels.select_for_update().get(pk=level.pk)
  level.name = (name or "").strip()
  if label_column_id is not None and not TargetColumn.objects.filter(
      pk=label_column_id, target_dataset=hierarchy.dimension.source_dataset, active=True,
  ).exists():
    raise ValidationError("Select an active label field from the Dimension Serving dataset.")
  level.label_column_id = label_column_id
  if key_column_ids is not None:
    set_hierarchy_level_keys(level, column_ids=key_column_ids)
  level.full_clean()
  level.save(update_fields=["name", "label_column", "updated_at"])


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
  hierarchy = _locked_hierarchy(level.hierarchy)
  columns = _level_columns(level, column_ids)
  if not columns:
    raise ValidationError("Select at least one key field for this Hierarchy level.")
  require_nonnullable_semantic_keys(columns, "Hierarchy level key")
  ids = {column.pk for column in columns}
  existing = set(level.key_components.values_list("target_column_id", flat=True))
  if ids == existing:
    return
  _require_structure_change(hierarchy)
  _replace_level_keys(level, columns)


def _replace_level_keys(level, columns):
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
  hierarchy = _locked_hierarchy(hierarchy)
  levels = list(hierarchy.levels.select_for_update().all())
  current_ids = {level.pk for level in levels}
  if set(ids) != current_ids or len(ids) != len(levels):
    raise ValidationError("Include each level of this Hierarchy exactly once when reordering.")
  if (ids == tuple(level.pk for level in levels)
      and [level.ordinal_position for level in levels] == list(range(1, len(levels) + 1))):
    return
  _require_structure_change(hierarchy)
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
  hierarchy = _locked_hierarchy(hierarchy)
  _require_structure_change(hierarchy)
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
  hierarchy = _locked_hierarchy(hierarchy)
  _require_structure_change(hierarchy)
  level.delete()
  remaining_ids = list(hierarchy.levels.order_by("ordinal_position", "pk").values_list("pk", flat=True))
  reorder_hierarchy_levels(hierarchy, level_ids=remaining_ids)


@transaction.atomic
def initialize_calendar_hierarchy(hierarchy: SemanticHierarchy) -> None:
  """Initialize a complete typed path from existing Calendar column lineage."""
  from metadata.constants import CALENDAR_PERIOD_CHOICES
  from metadata.services.calendar_contracts import (
    CALENDAR_PATHS, CALENDAR_PERIOD_SOURCE_KEYS, _is_calendar_field,
    resolve_calendar_source, validate_calendar_dimension, validate_calendar_hierarchy,
  )

  hierarchy = SemanticHierarchy.objects.select_for_update().get(pk=hierarchy.pk)
  if hierarchy.levels.exists() or hierarchy_is_referenced(hierarchy):
    raise ValidationError("Calendar hierarchy initialization requires an empty, unreferenced hierarchy.")
  dimension = hierarchy.dimension
  issues = validate_calendar_dimension(dimension)
  if issues:
    raise ValidationError([issue.message for issue in issues])
  definition = resolve_calendar_source(dimension.source_dataset).definition
  path = CALENDAR_PATHS.get(hierarchy.calendar_kind)
  if not path or (hierarchy.calendar_kind == "fiscal" and not definition.fiscal_enabled):
    raise ValidationError("Choose a Calendar hierarchy supported by this Calendar Definition.")
  columns = list(dimension.source_dataset.target_columns.filter(active=True))
  names = dict(CALENDAR_PERIOD_CHOICES)
  for position, period in enumerate(path, 1):
    if period == "date":
      candidates = [dimension.key_components.get().target_column]
    else:
      candidates = [column for column in columns if _is_calendar_field(
        dimension, definition, column, CALENDAR_PERIOD_SOURCE_KEYS[period],
      )]
    if len(candidates) != 1:
      raise ValidationError(f"Publish exactly one unchanged {names[period]} period key in the Serving Calendar.")
    level = SemanticHierarchyLevel(
      hierarchy=hierarchy, name=names[period], calendar_period=period,
      ordinal_position=position,
    )
    level.full_clean()
    level.save()
    _replace_level_keys(level, _level_columns(level, [candidates[0].pk]))
  issues = validate_calendar_hierarchy(hierarchy)
  if issues:
    raise ValidationError([issue.message for issue in issues])
