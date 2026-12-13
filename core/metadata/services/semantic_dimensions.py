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
from collections.abc import Iterable

from django.core.exceptions import ValidationError
from django.db import transaction

from metadata.models import (
  SemanticDimension,
  SemanticDimensionAttribute,
  SemanticDimensionKeyComponent,
  TargetColumn,
  TargetDataset,
)
from metadata.services.semantic_nullability import require_nonnullable_semantic_keys


@dataclass(frozen=True)
class DimensionInitializationSuggestion:
  dataset_id: int
  suggested_key_column_ids: tuple[int, ...]
  suggested_label_column_id: int | None
  candidate_attribute_column_ids: tuple[int, ...]


def suggest_dimension_initialization(dataset: TargetDataset) -> DimensionInitializationSuggestion:
  """Read-only proposal based on published Serving columns; never creates metadata."""
  if dataset.target_schema.short_name != "serving":
    raise ValidationError("Select a Serving dataset to initialize a Semantic Dimension.")
  columns = list(
    TargetColumn.objects.filter(target_dataset=dataset, active=True)
    .order_by("ordinal_position", "pk")
  )
  eligible = [col for col in columns if (col.system_role or "").strip() in ("", "business_key")]
  surrogate_keys = [col.pk for col in columns if col.system_role == "surrogate_key"]
  business_keys = [col.pk for col in columns if col.system_role == "business_key"]
  key_columns = surrogate_keys if len(surrogate_keys) == 1 else business_keys if not surrogate_keys else []
  # Do not suggest a partial composite key or an invalid non-null guarantee.
  if any(col.nullable for col in columns if col.pk in key_columns):
    key_columns = []
  # The label remains an explicit choice: field names cannot prove semantic meaning.
  return DimensionInitializationSuggestion(
    dataset_id=dataset.pk,
    suggested_key_column_ids=tuple(key_columns),
    suggested_label_column_id=None,
    candidate_attribute_column_ids=tuple(col.pk for col in eligible),
  )


def _validate_columns(dataset: TargetDataset, values: Iterable[int]) -> tuple[TargetColumn, ...]:
  ids = tuple(int(value) for value in values)
  if len(ids) != len(set(ids)):
    raise ValidationError("Select each Serving field only once.")
  columns = list(
    TargetColumn.objects.filter(pk__in=ids, target_dataset=dataset, active=True)
    .order_by("ordinal_position", "pk")
  )
  if len(columns) != len(ids):
    raise ValidationError("All selected fields must be active columns of the selected Serving dataset.")
  return tuple(columns)


@transaction.atomic
def initialize_semantic_dimension(
  *,
  name: str,
  source_dataset: TargetDataset,
  key_column_ids: Iterable[int],
  attribute_column_ids: Iterable[int],
  label_column_id: int | None = None,
  description: str = "",
) -> SemanticDimension:
  """Persist an explicitly confirmed guided selection; no implicit attribute membership."""
  if source_dataset.target_schema.short_name != "serving":
    raise ValidationError("A Semantic Dimension must use a Serving dataset.")
  if not source_dataset.active:
    raise ValidationError("Activate the Serving dataset before creating a Semantic Dimension.")
  keys = _validate_columns(source_dataset, key_column_ids)
  attributes = _validate_columns(source_dataset, attribute_column_ids)
  if not keys:
    raise ValidationError("Choose at least one Dimension key column.")
  require_nonnullable_semantic_keys(keys, "Dimension key")
  label = None
  if label_column_id is not None:
    label_columns = _validate_columns(source_dataset, (label_column_id,))
    label = label_columns[0]

  dimension = SemanticDimension(
    name=(name or "").strip(),
    description=(description or "").strip(),
    source_dataset=source_dataset,
    label_column=label,
  )
  dimension.full_clean()
  dimension.save()
  for column in keys:
    SemanticDimensionKeyComponent.objects.create(dimension=dimension, target_column=column)
  for column in attributes:
    SemanticDimensionAttribute.objects.create(dimension=dimension, target_column=column)
  return dimension


@transaction.atomic
def set_dimension_attributes(
  dimension: SemanticDimension,
  *,
  attribute_column_ids: Iterable[int],
) -> None:
  """Explicitly replace semantic membership; later Serving additions never auto-publish."""
  columns = _validate_columns(dimension.source_dataset, attribute_column_ids)
  desired = {column.pk for column in columns}
  dimension.attributes.exclude(target_column_id__in=desired).delete()
  existing = set(dimension.attributes.values_list("target_column_id", flat=True))
  for column in columns:
    if column.pk not in existing:
      SemanticDimensionAttribute.objects.create(dimension=dimension, target_column=column)


@transaction.atomic
def set_dimension_key(
  dimension: SemanticDimension,
  *,
  key_column_ids: Iterable[int],
) -> None:
  columns = _validate_columns(dimension.source_dataset, key_column_ids)
  if not columns:
    raise ValidationError("A Dimension needs at least one key column.")
  require_nonnullable_semantic_keys(columns, "Dimension key")
  desired = {column.pk for column in columns}
  dimension.key_components.exclude(target_column_id__in=desired).delete()
  existing = set(dimension.key_components.values_list("target_column_id", flat=True))
  for column in columns:
    if column.pk not in existing:
      SemanticDimensionKeyComponent.objects.create(dimension=dimension, target_column=column)
