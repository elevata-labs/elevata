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

from metadata.models import DatasetGrain, DatasetGrainComponent, TargetColumn, TargetDataset
from metadata.services.grain_analysis import GrainAnalysisResult, analyze_dataset_grain


@transaction.atomic
def set_dataset_grain(
  target_dataset: TargetDataset,
  *,
  name: str,
  description: str = "",
  component_ids: Iterable[int],
  provenance: str = "manual",
  status: str = "confirmed",
) -> DatasetGrain:
  """
  Create or replace one Dataset Grain Contract explicitly.

  The mutation is atomic and validates that every component is an active
  TargetColumn of the same TargetDataset. No component order is persisted;
  canonical column order belongs to TargetColumn.
  """
  normalized_ids = tuple(dict.fromkeys(int(value) for value in component_ids))
  components = _load_valid_components(target_dataset, normalized_ids)
  _validate_structured_grain(
    name=name,
    components=components,
    status=status,
  )

  grain, _created = DatasetGrain.objects.select_for_update().get_or_create(
    target_dataset=target_dataset,
    defaults={
      "name": (name or "").strip(),
      "description": (description or "").strip(),
      "status": status,
      "provenance": provenance,
    },
  )
  grain.name = (name or "").strip()
  grain.description = (description or "").strip()
  grain.status = status
  grain.provenance = provenance
  grain.full_clean()
  grain.save()

  existing_by_column = {
    component.target_column_id: component
    for component in grain.components.select_for_update().all()
  }
  desired_ids = {column.id for column in components}

  grain.components.exclude(target_column_id__in=desired_ids).delete()
  for column in components:
    if column.id in existing_by_column:
      continue
    component = DatasetGrainComponent(grain=grain, target_column=column)
    component.full_clean()
    component.save()

  return grain


@transaction.atomic
def apply_grain_suggestion(
  target_dataset: TargetDataset,
  *,
  analysis: GrainAnalysisResult | None = None,
  name: str | None = None,
  description: str | None = None,
) -> DatasetGrain:
  """Persist suggested components without discarding authored business text.

  Explicit form values take priority over analyzer guesses. Omitted values
  preserve an existing contract; a new contract may use the suggested name.
  Suggestions always require explicit confirmation for semantic usage.
  """
  result = analysis or analyze_dataset_grain(target_dataset)
  if result.outcome not in {"suggested", "extended", "reduced"}:
    raise ValidationError(
      "The current Grain analysis does not provide a deterministic suggestion to persist."
    )
  if not result.suggested_component_ids and result.outcome != "reduced":
    raise ValidationError(
      "The current Grain suggestion does not contain structured Grain components."
    )

  existing = DatasetGrain.objects.filter(target_dataset=target_dataset).first()
  if existing is not None and existing.status == "confirmed":
    raise ValidationError(
      "A confirmed Grain Contract already exists. Review it explicitly instead of overwriting it with a suggestion."
    )

  return set_dataset_grain(
    target_dataset,
    name=(
      name if name is not None
      else existing.name if existing is not None and existing.name
      else result.suggested_name
    ),
    description=(
      description if description is not None
      else existing.description if existing is not None else ""
    ),
    component_ids=result.suggested_component_ids,
    provenance=result.provenance,
    status="suggested",
  )


@transaction.atomic
def confirm_dataset_grain(grain: DatasetGrain) -> DatasetGrain:
  """Confirm an existing structured Grain Contract after canonical validation."""
  locked = DatasetGrain.objects.select_for_update().get(pk=grain.pk)
  components = tuple(
    TargetColumn.objects
    .filter(grain_components__grain=locked, active=True)
    .order_by("ordinal_position", "id")
  )
  _validate_structured_grain(
    name=locked.name,
    components=components,
    status="confirmed",
  )
  locked.status = "confirmed"
  locked.full_clean()
  locked.save(update_fields=["status", "updated_at", "updated_by"])
  return locked


@transaction.atomic
def mark_dataset_grain_needs_review(
  grain: DatasetGrain,
) -> DatasetGrain:
  """Mark an existing Grain Contract as requiring explicit business review."""
  locked = DatasetGrain.objects.select_for_update().get(pk=grain.pk)
  locked.status = "needs_review"
  locked.full_clean()
  locked.save(update_fields=["status", "updated_at", "updated_by"])
  return locked


def _load_valid_components(
  target_dataset: TargetDataset,
  component_ids: tuple[int, ...],
) -> tuple[TargetColumn, ...]:
  if not component_ids:
    return ()

  components = tuple(
    TargetColumn.objects
    .filter(
      target_dataset=target_dataset,
      active=True,
      id__in=component_ids,
    )
    .order_by("ordinal_position", "id")
  )
  found_ids = {column.id for column in components}
  missing_ids = [value for value in component_ids if value not in found_ids]
  if missing_ids:
    raise ValidationError({
      "components": (
        "Grain components must be active TargetColumns of the same TargetDataset. "
        "Invalid column ids: " + ", ".join(str(value) for value in missing_ids)
      )
    })
  return components


def _validate_structured_grain(
  *,
  name: str,
  components: tuple[TargetColumn, ...],
  status: str,
) -> None:
  if status not in {"undefined", "suggested", "confirmed", "needs_review"}:
    raise ValidationError({"status": "Unsupported Dataset Grain status."})

  if status == "confirmed":
    if not (name or "").strip():
      raise ValidationError({
        "name": "A confirmed Grain Contract requires a business Grain name."
      })
    if not components:
      raise ValidationError({
        "components": "A confirmed Grain Contract requires at least one Grain component."
      })
