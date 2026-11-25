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
from django.db import transaction
from django.db.models import Max

from metadata.generation.hashing import build_surrogate_expression
from metadata.generation.naming import build_surrogate_key_name
from metadata.models import TargetColumn, TargetDataset


def _active_bk_columns(dataset):
  return list(
    dataset.target_columns.filter(active=True, system_role="business_key")
    .order_by("ordinal_position", "pk")
  )


def _generated_sk_columns(dataset):
  return dataset.target_columns.filter(
    active=True, system_role="surrogate_key", is_system_managed=True,
  ).exclude(surrogate_expression__isnull=True).exclude(surrogate_expression="")


def validate_generate_bizcore_sk(dataset):
  """Validate authoring prerequisites without requiring a physical uniqueness scan."""
  if dataset.target_schema.short_name != "bizcore":
    raise ValidationError("Surrogate Key generation is available only for Bizcore datasets.")
  if not dataset.active:
    raise ValidationError("The Bizcore dataset must be active.")
  if not dataset.target_schema.surrogate_keys_enabled:
    raise ValidationError("Surrogate Key generation is disabled for this schema.")
  if dataset.target_columns.filter(active=True, system_role="surrogate_key").exists():
    raise ValidationError("This dataset already has a declared Surrogate Key.")
  bks = _active_bk_columns(dataset)
  if not bks:
    raise ValidationError("Declare at least one active Business Key before generating a Surrogate Key.")
  name = build_surrogate_key_name(dataset.target_dataset_name)
  if dataset.target_columns.filter(target_column_name=name).exists():
    raise ValidationError(f"A column named '{name}' already exists.")
  return bks


def generate_bizcore_surrogate_key(dataset_id, *, actor=None):
  """Create the optional generated SK after the completed Bizcore query output.

  The output key is managed by elevata, unlike an adopted SK. The query graph
  remains untouched. Rendering composes a final projection on top of its plan.
  """
  with transaction.atomic():
    dataset = TargetDataset.objects.select_for_update().select_related("target_schema").get(pk=dataset_id)
    bks = validate_generate_bizcore_sk(dataset)

    # Query-backed datasets must expose every declared BK in the *final* plan.
    from metadata.rendering.builder import build_logical_select_for_target, _get_plan_output_column_names
    plan = build_logical_select_for_target(dataset)
    names = {name.lower() for name in _get_plan_output_column_names(plan)}
    proposed_name = build_surrogate_key_name(dataset.target_dataset_name)
    if proposed_name.lower() in names:
      raise ValidationError(f"Query output already contains reserved Surrogate Key name '{proposed_name}'.")
    missing = [col.target_column_name for col in bks if col.target_column_name.lower() not in names]
    if missing:
      raise ValidationError("Business Key fields are absent from the final dataset output: " + ", ".join(missing))

    schema = dataset.target_schema
    expr = build_surrogate_expression(
      natural_key_cols=[col.target_column_name for col in bks],
      pepper="",  # The runtime pepper must never enter persisted metadata.
      null_token=schema.surrogate_key_null_token,
      pair_sep=schema.surrogate_key_pair_separator,
      comp_sep=schema.surrogate_key_component_separator,
    )

    # Stage all existing ordinal positions outside their current range to
    # avoid the composite unique constraint, then compact from position 2.
    columns = list(dataset.target_columns.select_for_update().order_by("ordinal_position", "pk"))
    safe_base = (dataset.target_columns.aggregate(m=Max("ordinal_position"))["m"] or 0) + len(columns) + 2
    for idx, column in enumerate(columns):
      TargetColumn.objects.filter(pk=column.pk).update(ordinal_position=safe_base + idx)
    for idx, column in enumerate(columns, start=2):
      TargetColumn.objects.filter(pk=column.pk).update(ordinal_position=idx)

    key = TargetColumn(
      target_dataset=dataset,
      target_column_name=build_surrogate_key_name(dataset.target_dataset_name),
      ordinal_position=1,
      datatype="STRING",
      max_length=64,
      nullable=False,
      active=True,
      system_role="surrogate_key",
      lineage_origin="surrogate_key",
      surrogate_expression=expr,
      is_system_managed=True,
    )
    if actor is not None and getattr(actor, "is_authenticated", False):
      key.created_by = actor
      key.updated_by = actor
    key.full_clean()
    key.save()
    return key


def reconcile_generated_bizcore_sk(dataset_id, *, lost_bk=False, removal_reason=None):
  """Reconcile ONLY an elevata-generated Bizcore SK against the active BK.

  A lost BK component invalidates the previously generated identity: remove
  the generated column instead of silently hashing a reduced key. An explicit
  BK addition or rename updates the deterministic expression in place.
  Adopted SKs are never touched. Call inside the transaction that changes the
  BK contract so PROTECT dependencies can roll the whole change back.
  """
  from django.db.models.deletion import ProtectedError

  with transaction.atomic():
    dataset = TargetDataset.objects.select_related("target_schema").get(pk=dataset_id)
    if dataset.target_schema.short_name != "bizcore":
      return None
    key = _generated_sk_columns(dataset).select_for_update().first()
    if key is None:
      return None
    bks = _active_bk_columns(dataset)
    if lost_bk or not bks:
      try:
        key.delete()
      except ProtectedError as exc:
        raise ValidationError(
          f"{removal_reason or 'Removing a Business Key component'} would require deleting "
          f"the generated Surrogate Key '{key.target_column_name}'. "
          "This key is still referenced by other objects. "
          "Remove or update the dependent references before changing the Business Key."
        ) from exc
      return "deleted"

    schema = dataset.target_schema
    expected = build_surrogate_expression(
      natural_key_cols=[col.target_column_name for col in bks],
      pepper="",
      null_token=schema.surrogate_key_null_token,
      pair_sep=schema.surrogate_key_pair_separator,
      comp_sep=schema.surrogate_key_component_separator,
    )
    if key.surrogate_expression != expected:
      TargetColumn.objects.filter(pk=key.pk).update(surrogate_expression=expected)
      return "updated"
    return "unchanged"
