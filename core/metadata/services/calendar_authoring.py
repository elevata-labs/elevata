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

from django.core.exceptions import ValidationError
from django.db.models.deletion import ProtectedError
from django.db import transaction

from metadata.models import (
  CalendarDefinition, DatasetGrain, DatasetGrainComponent,
  TargetColumn, TargetColumnInput, TargetDataset, TargetDatasetInput, TargetSchema,
)
from metadata.services.calendar_contracts import bind_calendar_dataset
from metadata.generation.validators import (
  validate_or_raise, serving_clean_identifier, serving_normalize_identifier,
)


def calendar_managed_layer(instance):
  """Identify Calendar-owned datasets/columns independently of the managed flag.

  A Serving dataset is Calendar-owned only when its upstream is the generated
  Bizcore Calendar. This keeps ordinary Serving datasets outside this policy.
  """
  dataset = instance
  if isinstance(instance, TargetColumn):
    if instance.target_dataset_id is None:
      return None
    dataset = instance.target_dataset
  if not isinstance(dataset, TargetDataset) or not dataset.pk:
    return None
  if CalendarDefinition.objects.filter(generated_dataset_id=dataset.pk).exists():
    return "bizcore"
  if (dataset.target_schema.short_name == "serving" and
      CalendarDefinition.objects.filter(
        generated_dataset__downstream_input_links__target_dataset_id=dataset.pk,
      ).exists()):
    return "serving"
  return None


def calendar_managed_parent(instance):
  """Resolve the Calendar-owned parent of an editable scoped object."""
  if instance is None:
    return None
  if isinstance(instance, (TargetDataset, TargetColumn)):
    return calendar_managed_layer(instance)
  dataset = getattr(instance, "target_dataset", None)
  if dataset is not None:
    return calendar_managed_layer(dataset)
  column = getattr(instance, "target_column", None)
  if column is not None:
    return calendar_managed_layer(column)
  return None


def _serving_calendar_field_name(technical_name):
  """Offer human-readable Serving names without changing their source lineage."""
  # Preserve familiar consumer-facing labels for the canonical date components.
  display_names = {
    "calendar_date": "Date", "calendar_code": "Calendar Code",
    "calendar_day": "Day", "calendar_month": "Month",
    "calendar_quarter": "Quarter", "calendar_year": "Year",
  }
  if technical_name in display_names:
    return serving_clean_identifier(display_names[technical_name], kind="Column")
  parts = technical_name.split("_")
  candidate = " ".join(part.upper() if part in {"iso", "utc"} else part.capitalize() for part in parts)
  return serving_clean_identifier(candidate, kind="Column")


def _available_name(schema, name):
  if not name or len(name) > 63:
    raise ValidationError("Dataset name must contain between 1 and 63 characters.")
  if schema.short_name == "serving":
    name = serving_clean_identifier(name, kind="Dataset")
    normalized = serving_normalize_identifier(name)
    conflict = any(
      serving_normalize_identifier(other) == normalized
      for other in TargetDataset.objects.filter(target_schema=schema).values_list("target_dataset_name", flat=True)
    )
  else:
    validate_or_raise(name, context="target_dataset_name")
    conflict = TargetDataset.objects.filter(
      target_schema=schema, target_dataset_name__iexact=name,
    ).exists()
  if conflict:
    raise ValidationError(f"A dataset named '{name}' already exists in {schema.short_name}.")


@transaction.atomic
def create_calendar_architecture(*, definition, bizcore_name, serving_name):
  """Create ordinary Bizcore and Serving datasets with explicit, direct lineage.

  This service is intended only for a new Calendar Definition. The normal load
  owns physical Calendar rows and the existing SQL renderer owns Serving views.
  """
  if definition.pk or definition.generated_dataset_id:
    raise ValidationError("Calendar architecture can only be generated for a new definition.")
  bizcore = TargetSchema.objects.get(short_name="bizcore")
  serving = TargetSchema.objects.get(short_name="serving")
  _available_name(bizcore, bizcore_name)
  _available_name(serving, serving_name)
  definition.full_clean()
  definition.save()
  source = TargetDataset.objects.create(
    target_schema=bizcore, target_dataset_name=bizcore_name,
    description=f"Generated Calendar for {definition.name}.",
    biz_entity_role="dimension", materialization_type="table",
    incremental_strategy="full", active=True, is_system_managed=True,
  )
  bind_calendar_dataset(definition=definition, dataset=source)
  publication = TargetDataset.objects.create(
    target_schema=serving, target_dataset_name=serving_name,
    description=definition.description or f"Published Calendar {definition.name}.",
    materialization_type="view", active=True, is_system_managed=True,
  )
  TargetDatasetInput.objects.create(
    target_dataset=publication, upstream_target_dataset=source, role="primary",
  )
  columns = list(source.target_columns.order_by("ordinal_position", "pk"))
  if not columns:
    raise ValidationError("Calendar source has no generated columns.")
  published_names = [_serving_calendar_field_name(col.target_column_name) for col in columns]
  normalized = [serving_normalize_identifier(value) for value in published_names]
  if len(normalized) != len(set(normalized)):
    raise ValidationError("Generated Calendar column names are not unique in Serving.")
  for source_column, published_name in zip(columns, published_names):
    published = TargetColumn.objects.create(
      target_dataset=publication,
      target_column_name=published_name,
      ordinal_position=source_column.ordinal_position,
      datatype=source_column.datatype,
      nullable=source_column.nullable,
      system_role="business_key" if source_column.target_column_name == "calendar_date" else "",
      is_system_managed=True,
    )
    TargetColumnInput.objects.create(
      target_column=published, upstream_target_column=source_column,
    )
  date_column = publication.target_columns.get(target_column_name="Date")
  grain = DatasetGrain.objects.create(
    target_dataset=publication, name="Calendar Date",
    description="One observation per calendar date.",
    status="confirmed", provenance="inherited",
  )
  DatasetGrainComponent.objects.create(grain=grain, target_column=date_column)
  return definition, source, publication


# Prior generated Calendar contracts remain eligible for deletion when untouched.
# This is deliberately limited to the canonical pre-4.0 naming revision, not
# arbitrary user-defined column names or partially migrated structures.
_LEGACY_CALENDAR_NAMES = {
  "calendar_date": "date", "calendar_code": "date_key",
  "calendar_day": "day", "calendar_month": "month",
  "calendar_quarter": "quarter", "calendar_year": "year",
}


def _generated_calendar_source_contract(names, expected):
  current_names = tuple(expected)
  legacy_names = tuple(_LEGACY_CALENDAR_NAMES.get(name, name) for name in current_names)
  actual_names = tuple(names)
  if actual_names == current_names:
    return "current"
  if actual_names == legacy_names:
    return "legacy"
  return None


def calendar_delete_blockers(definition):
  """Conservatively require an untouched, unreferenced generated architecture."""
  source = definition.generated_dataset
  if source is None:
    return ["No generated Bizcore dataset is bound to this Calendar."]
  inputs = list(source.downstream_input_links.select_related("target_dataset__target_schema"))
  publications = [link.target_dataset for link in inputs if link.target_dataset.target_schema.short_name == "serving"]
  if len(inputs) != 1 or len(publications) != 1:
    return ["The generated Bizcore dataset has other or unrecognized downstream dependencies."]
  publication = publications[0]
  if publication.input_links.count() != 1:
    return ["The Serving dataset has additional inputs."]
  blockers = []
  for dataset in (source, publication):
    if dataset.former_names:
      blockers.append(f"{dataset.target_dataset_name} has been renamed.")
    if dataset.semantic_dimensions.exists() or dataset.fact_semantic_models.exists():
      blockers.append(f"{dataset.target_dataset_name} is used by semantic metadata.")
    if dataset.outgoing_references.exists() or dataset.incoming_references.exists():
      blockers.append(f"{dataset.target_dataset_name} participates in dataset references.")
    if dataset.query_nodes.exists() or dataset.joins.exists() or dataset.target_dataset_ownerships.exists():
      blockers.append(f"{dataset.target_dataset_name} has additional modeling or ownership metadata.")
    if dataset != source and dataset.downstream_input_links.exists():
      blockers.append(f"{dataset.target_dataset_name} has downstream datasets.")
  if definition.semantic_dimensions.exists():
    blockers.append("This Calendar is referenced by a Semantic Dimension.")
  # Only automatically generated direct column projections can be removed here.
  source_columns = list(source.target_columns.order_by("ordinal_position", "pk"))
  publication_columns = list(publication.target_columns.order_by("ordinal_position", "pk"))
  from metadata.services.calendar_contracts import CALENDAR_COLUMNS, FISCAL_COLUMNS
  expected = [name for name, _ in CALENDAR_COLUMNS]
  if definition.fiscal_enabled:
    expected += [name for name, _ in FISCAL_COLUMNS]
  contract = _generated_calendar_source_contract(
    (column.target_column_name for column in source_columns), expected,
  )
  if contract is None or len(publication_columns) != len(source_columns):
    blockers.append("Generated Calendar columns have been customized.")
  else:
    for source_column, published_column in zip(source_columns, publication_columns):
      links = list(published_column.input_links.all())
      readable_name = _serving_calendar_field_name(source_column.target_column_name)
      if (published_column.target_column_name not in (
            source_column.target_column_name, readable_name,
          )
          or len(links) != 1 or links[0].upstream_target_column_id != source_column.pk
          or links[0].portable_expression is not None):
        blockers.append("The Serving projection has been customized.")
        break
  return blockers


@transaction.atomic
def delete_calendar_architecture(definition):
  """Remove unused generated metadata, without issuing physical DROP statements."""
  definition = CalendarDefinition.objects.select_for_update().select_related("generated_dataset").get(pk=definition.pk)
  blockers = calendar_delete_blockers(definition)
  if blockers:
    raise ValidationError(blockers)
  source = definition.generated_dataset
  publication = source.downstream_input_links.get().target_dataset
  # Inbound direct input PROTECT constraints require the publication to go first.
  for dataset in (publication, source):
    if hasattr(dataset, "grain_contract"):
      dataset.grain_contract.components.all().delete()
  publication.delete()
  definition.delete()
  source.delete()
