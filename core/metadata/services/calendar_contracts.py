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
  CalendarDefinition, SemanticDimension, SemanticHierarchy,
  SemanticRelationship, TargetDataset, TargetDatasetInput,
)

# Typed paths in detail-to-coarse order. Physical keys and labels remain
# TargetColumn references, never duplicate Calendar column names in the model.
CALENDAR_PERIOD_SOURCE_KEYS = {
  'date': ('calendar_date', 'calendar_code'),
  'month': ('year_month',), 'quarter': ('year_quarter',), 'year': ('calendar_year',),
  'iso_week': ('iso_year_week',), 'iso_week_year': ('iso_week_year',),
  'fiscal_month': ('fiscal_year_month',),
  'fiscal_quarter': ('fiscal_year_quarter',), 'fiscal_year': ('fiscal_year',),
}

CALENDAR_PATHS = {
  'gregorian': ('date', 'month', 'quarter', 'year'),
  'iso_week': ('date', 'iso_week', 'iso_week_year'),
  'fiscal': ('date', 'fiscal_month', 'fiscal_quarter', 'fiscal_year'),
}


@dataclass(frozen=True)
class CalendarIssue:
  code: str
  message: str


def validate_calendar_dimension(dimension: SemanticDimension) -> tuple[CalendarIssue, ...]:
  issues = []
  if not dimension.calendar_definition_id:
    return (CalendarIssue('NO_CALENDAR', 'Bind the Dimension to a generated Calendar definition.'),)
  definition = dimension.calendar_definition
  if not definition.active or not definition.generated_dataset_id:
    issues.append(CalendarIssue('CALENDAR_NOT_READY', 'Activate the Calendar and bind its Bizcore Dimension dataset.'))
  if dimension.source_dataset.target_schema.short_name != 'serving':
    issues.append(CalendarIssue('NOT_SERVING', 'Calendar Dimension must publish a Serving dataset.'))
  if definition.generated_dataset_id:
    dataset = definition.generated_dataset
    if dataset.target_schema.short_name != 'bizcore' or dataset.biz_entity_role != 'dimension':
      issues.append(CalendarIssue('INVALID_BIZCORE', 'The Calendar source must be a Bizcore Dimension.'))
    elif not TargetDatasetInput.objects.filter(
        target_dataset_id=dimension.source_dataset_id,
        upstream_target_dataset_id=dataset.pk, active=True,
      ).exists():
      issues.append(CalendarIssue('SERVING_LINEAGE', 'Publish the generated Bizcore Calendar through a direct active Serving input.'))
  if not dimension.active or not dimension.source_dataset.active:
    issues.append(CalendarIssue('CALENDAR_INACTIVE', 'Reactivate the Calendar Dimension and Serving dataset.'))
  return tuple(issues)


def validate_calendar_hierarchy(hierarchy: SemanticHierarchy) -> tuple[CalendarIssue, ...]:
  issues = list(validate_calendar_dimension(hierarchy.dimension))
  kind = hierarchy.calendar_kind
  if kind not in CALENDAR_PATHS:
    issues.append(CalendarIssue('CALENDAR_KIND', 'Select Gregorian, ISO Week or Fiscal as Calendar hierarchy kind.'))
    return tuple(issues)
  if kind == 'fiscal' and hierarchy.dimension.calendar_definition_id and not hierarchy.dimension.calendar_definition.fiscal_enabled:
    issues.append(CalendarIssue('FISCAL_DISABLED', 'Enable Fiscal Calendar before using its hierarchy.'))
  levels = list(hierarchy.levels.order_by('ordinal_position', 'id'))
  expected = CALENDAR_PATHS[kind]
  if tuple(level.calendar_period for level in levels) != expected:
    issues.append(CalendarIssue('CALENDAR_LEVELS', f'Set the detail-to-coarse Calendar levels to: {", ".join(expected)}.'))
  for level in levels:
    keys = list(level.key_components.select_related('target_column'))
    if len(keys) != 1:
      issues.append(CalendarIssue('CALENDAR_LEVEL_KEY', f'Assign exactly one unique period key to Calendar level {level.name}.'))
    elif hierarchy.dimension.calendar_definition_id and hierarchy.dimension.calendar_definition.generated_dataset_id:
      if not _is_calendar_field(hierarchy.dimension, keys[0].target_column,
          CALENDAR_PERIOD_SOURCE_KEYS.get(level.calendar_period, ())):
        issues.append(CalendarIssue(
          'CALENDAR_LEVEL_LINEAGE',
          f'Calendar level {level.name} must map directly to its corresponding generated Bizcore period key.',
        ))
  return tuple(issues)


def validate_calendar_relationship(relationship: SemanticRelationship) -> tuple[CalendarIssue, ...]:
  issues = list(validate_calendar_dimension(relationship.dimension))
  if relationship.cardinality not in {'n_to_1', '1_to_1'}:
    issues.append(CalendarIssue('CALENDAR_CARDINALITY', 'Calendar role requires a many-to-one or one-to-one Relationship.'))
  components = list(relationship.components.select_related('target_column'))
  if len(components) != 1:
    issues.append(CalendarIssue('CALENDAR_KEYS', 'Calendar Relationship requires one mapped Calendar date identifier.'))
  elif relationship.dimension.calendar_definition_id and relationship.dimension.calendar_definition.generated_dataset_id:
    if not _is_calendar_field(relationship.dimension, components[0].target_column, ('calendar_date', 'calendar_code')):
      issues.append(CalendarIssue('CALENDAR_DATE_KEY', 'Map the Relationship to the published Calendar Date or Calendar Code.'))
  return tuple(issues)


def _is_calendar_field(dimension: SemanticDimension, column, source_names: tuple[str, ...]) -> bool:
  """Require direct architectural column lineage, never field-name inference."""
  if not source_names or column.target_dataset_id != dimension.source_dataset_id:
    return False
  from metadata.models import TargetColumnInput
  return TargetColumnInput.objects.filter(
    target_column=column, active=True, portable_expression__isnull=True,
    upstream_target_column__target_dataset_id=dimension.calendar_definition.generated_dataset_id,
    upstream_target_column__target_column_name__in=source_names,
  ).exists()


@transaction.atomic
def bind_calendar_dimension(*, dimension: SemanticDimension,
    definition: CalendarDefinition) -> SemanticDimension:
  """Bind to a verified existing Serving publication; never invent physical lineage."""
  dimension = SemanticDimension.objects.select_for_update().get(pk=dimension.pk)
  previous = dimension.calendar_definition
  dimension.calendar_definition = definition
  problems = validate_calendar_dimension(dimension)
  if problems:
    dimension.calendar_definition = previous
    raise ValidationError([problem.message for problem in problems])
  dimension.full_clean()
  dimension.save(update_fields=['calendar_definition', 'updated_at'])
  return dimension


@transaction.atomic
def bind_calendar_dataset(*, definition: CalendarDefinition,
    dataset: TargetDataset) -> CalendarDefinition:
  definition = CalendarDefinition.objects.select_for_update().get(pk=definition.pk)
  definition.generated_dataset = dataset
  definition.full_clean()
  definition.save(update_fields=['generated_dataset', 'updated_at'])
  # The authoring-side binding establishes the generated column and Grain
  # metadata automatically. Physical rows are handled by the normal load.
  initialize_calendar_metadata(definition=definition)
  return definition

# Canonical generated column definitions. Serving may rename columns as its
# consumer-facing contract; the Calendar source retains these stable fields.
CALENDAR_COLUMNS = (
  ('calendar_date', 'DATE'), ('calendar_code', 'INTEGER'), ('calendar_day', 'INTEGER'),
  ('day_of_week', 'INTEGER'), ('day_name', 'STRING'),
  ('day_of_year', 'INTEGER'), ('calendar_month', 'INTEGER'),
  ('month_number', 'INTEGER'), ('month_name', 'STRING'),
  ('calendar_quarter', 'INTEGER'), ('calendar_year', 'INTEGER'),
  ('year_month', 'STRING'), ('year_quarter', 'STRING'),
  ('weekend_flag', 'BOOLEAN'),
  ('month_start', 'DATE'), ('month_end', 'DATE'),
  ('quarter_start', 'DATE'), ('quarter_end', 'DATE'),
  ('year_start', 'DATE'), ('year_end', 'DATE'),
  ('iso_week', 'INTEGER'), ('iso_week_year', 'INTEGER'),
  ('iso_year_week', 'STRING'),
)
FISCAL_COLUMNS = (
  ('fiscal_month', 'INTEGER'), ('fiscal_quarter', 'INTEGER'),
  ('fiscal_year', 'INTEGER'), ('fiscal_year_month', 'STRING'),
  ('fiscal_year_quarter', 'STRING'),
)


@transaction.atomic
def initialize_calendar_metadata(*, definition: CalendarDefinition):
  """Populate a bound Bizcore Calendar dataset without overwriting user columns.

  Physical table creation, insertion, rebuild and pruning are deliberately
  owned by the normal target materialization and dialect-backed load runtime.
  """
  from metadata.models import TargetColumn, DatasetGrain, DatasetGrainComponent
  definition = CalendarDefinition.objects.select_for_update().get(pk=definition.pk)
  definition.full_clean()
  if not definition.generated_dataset_id:
    raise ValidationError('Bind an existing Bizcore Dimension dataset before Initialize.')
  dataset = TargetDataset.objects.select_for_update().get(pk=definition.generated_dataset_id)
  if dataset.target_schema.short_name != 'bizcore' or dataset.biz_entity_role != 'dimension':
    raise ValidationError('The generated Calendar dataset must be a Bizcore Dimension.')
  if not dataset.active:
    raise ValidationError('Reactivate the Bizcore Calendar dataset before initializing it.')
  expected = CALENDAR_COLUMNS + (FISCAL_COLUMNS if definition.fiscal_enabled else ())
  names = {name for name, datatype in expected}
  existing = {col.target_column_name: col for col in dataset.target_columns.select_for_update()}
  for position, (name, datatype) in enumerate(expected, start=1):
    column = existing.get(name)
    if column:
      if column.datatype != datatype:
        raise ValidationError(f'Calendar field {name} has datatype {column.datatype}; expected {datatype}.')
      if not column.active:
        raise ValidationError(f'Reactivate Calendar field {name} before Initialize.')
      if name == 'calendar_date' and column.system_role != 'business_key':
        raise ValidationError('Calendar Date must use the existing business_key row-identity role.')
      continue
    TargetColumn.objects.create(
      target_dataset=dataset, target_column_name=name, datatype=datatype,
      ordinal_position=position, nullable=False, is_system_managed=True,
      system_role='business_key' if name == 'calendar_date' else '',
    )
  unexpected_fiscal = set(name for name, _ in FISCAL_COLUMNS) - names
  if unexpected_fiscal & existing.keys():
    raise ValidationError('Fiscal Calendar is disabled, but fiscal columns already exist. Review before changing the definition.')
  date_col = dataset.target_columns.get(target_column_name='calendar_date')
  grain, _ = DatasetGrain.objects.get_or_create(
    target_dataset=dataset,
    defaults={
      'name': 'Calendar Date', 'description': 'One observation per calendar date.',
      'status': 'confirmed', 'provenance': 'derived',
    },
  )
  if grain.status != 'confirmed' or grain.provenance != 'derived':
    raise ValidationError('Calendar Grain has an incompatible manual contract; review before initializing.')
  current = list(grain.components.values_list('target_column_id', flat=True))
  if current and set(current) != {date_col.pk}:
    raise ValidationError('Calendar Grain differs from Date; review its components before Initialize.')
  DatasetGrainComponent.objects.get_or_create(grain=grain, target_column=date_col)
  return dataset
