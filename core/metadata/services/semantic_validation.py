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

from django.core.exceptions import ObjectDoesNotExist, ValidationError

from metadata.models import SemanticDomain, SemanticModel, SemanticDimension, SemanticMetric
from metadata.services.semantic_models import validate_semantic_model
from metadata.services.semantic_relationships import validate_semantic_relationship
from metadata.services.semantic_metrics import validate_base_metric, validate_metric_rollup
from metadata.services.semantic_derived_metrics import validate_derived_metric
from metadata.services.semantic_context import validate_context_override
from metadata.services.semantic_time import validate_time_context
from metadata.services.calendar_contracts import (
  resolve_calendar_source, validate_calendar_dimension, validate_calendar_hierarchy,
  validate_calendar_relationship,
)
from metadata.services.semantic_nullability import semantic_key_nullability_issue


@dataclass(frozen=True)
class SemanticValidationIssue:
  code: str
  object_type: str
  object_id: int | None
  message: str
  repair_hint: str
  severity: str = 'error'


@dataclass(frozen=True)
class SemanticValidationReport:
  issues: tuple[SemanticValidationIssue, ...]

  @property
  def valid(self):
    return not any(item.severity == 'error' for item in self.issues)

  def raise_for_publication(self):
    if not self.valid:
      raise ValidationError([f'{item.message} {item.repair_hint}'.strip()
        for item in self.issues if item.severity == 'error'])


class _ReportBuilder:
  def __init__(self):
    self.issues = []
    self.seen = set()

  def add(self, code, obj, message, repair_hint):
    identity = (code, obj._meta.label_lower, obj.pk, message)
    if identity in self.seen:
      return
    self.seen.add(identity)
    self.issues.append(SemanticValidationIssue(
      code=code, object_type=obj._meta.label_lower,
      object_id=obj.pk, message=message, repair_hint=repair_hint,
    ))

  def from_messages(self, prefix, obj, messages, repair_hint):
    for index, message in enumerate(messages, 1):
      self.add(f'{prefix}_{index}', obj, str(message), repair_hint)

  def result(self):
    return SemanticValidationReport(tuple(self.issues))


def _check_dimension(builder, dimension):
  if dimension.source_dataset.target_schema.short_name != 'serving':
    builder.add('DIMENSION_NOT_SERVING', dimension,
      'Dimension source must be a Serving dataset.', 'Select a Serving dataset.')
  if not dimension.active or not dimension.source_dataset.active:
    builder.add('DIMENSION_INACTIVE', dimension,
      'Dimension or its Serving dataset is retired.', 'Reactivate or choose an active source.')
  if dimension.label_column_id and (
      dimension.label_column.target_dataset_id != dimension.source_dataset_id or
      not dimension.label_column.active):
    builder.add('DIMENSION_LABEL', dimension,
      'Dimension label is not an active column of its Serving dataset.',
      'Select an active Serving label column.')
  keys = list(dimension.key_components.select_related('target_column'))
  if not keys:
    builder.add('DIMENSION_KEY_EMPTY', dimension,
      'Dimension has no declared key.', 'Select one or more Serving key columns.')
  for key in keys:
    issue = semantic_key_nullability_issue(key.target_column, "Dimension key")
    if issue:
      builder.add('DIMENSION_KEY_NULLABLE', dimension, issue,
        'Choose a non-nullable key or establish the non-null contract upstream.')
    if key.target_column.target_dataset_id != dimension.source_dataset_id or not key.target_column.active:
      builder.add('DIMENSION_KEY_SOURCE', dimension,
        'Dimension key contains a column outside its active Serving dataset.',
        'Replace the invalid key component.')
  for attribute in dimension.attributes.select_related('target_column'):
    if (attribute.target_column.target_dataset_id != dimension.source_dataset_id or
        not attribute.target_column.active):
      builder.add('DIMENSION_ATTRIBUTE_SOURCE', dimension,
        'A selected Dimension attribute is not an active source column.',
        'Remove or replace the affected attribute.')
  if resolve_calendar_source(dimension.source_dataset).definitions:
    builder.from_messages('CALENDAR_DIMENSION', dimension,
      (item.message for item in validate_calendar_dimension(dimension)),
      'Repair the Calendar definition or Serving lineage.')
  for hierarchy in dimension.hierarchies.all():
    levels = list(hierarchy.levels.order_by('ordinal_position', 'pk'))
    if not levels:
      builder.add('HIERARCHY_EMPTY', hierarchy,
        'Hierarchy contains no levels.', 'Add ordered levels from this Dimension.')
    if levels and [level.ordinal_position for level in levels] != list(range(1, len(levels) + 1)):
      builder.add('HIERARCHY_ORDER', hierarchy,
        'Hierarchy level positions are not contiguous.', 'Reorder the levels using the hierarchy editor.')
    for level in levels:
      if level.label_column_id and (
          level.label_column.target_dataset_id != dimension.source_dataset_id or
          not level.label_column.active):
        builder.add('HIERARCHY_LABEL', level,
          'Hierarchy level label is not a valid Serving column.',
          'Choose a column from this Dimension.')
      components = list(level.key_components.select_related('target_column'))
      if not components:
        builder.add('HIERARCHY_KEY_EMPTY', level,
          'Hierarchy level has no key.', 'Choose one or more level key columns.')
      for component in components:
        issue = semantic_key_nullability_issue(component.target_column, "Hierarchy level key")
        if issue:
          builder.add('HIERARCHY_KEY_NULLABLE', level, issue,
            'Choose a non-nullable level key or establish the non-null contract upstream.')
        if (component.target_column.target_dataset_id != dimension.source_dataset_id or
            not component.target_column.active):
          builder.add('HIERARCHY_KEY_SOURCE', level,
            'Hierarchy level key is not an active column of its Dimension.',
            'Repair the key component.')
    if hierarchy.calendar_kind:
      builder.from_messages('CALENDAR_HIERARCHY', hierarchy,
        (item.message for item in validate_calendar_hierarchy(hierarchy)),
        'Use an explicitly typed and correctly ordered Calendar hierarchy.')


def _check_metric(builder, metric):
  if metric.metric_type == 'base':
    builder.from_messages('BASE_METRIC', metric, validate_base_metric(metric).issues,
      'Correct the source column or aggregation in the Metric editor.')
  elif metric.metric_type == 'derived':
    result = validate_derived_metric(metric)
    for issue in result.issues:
      builder.add(f'DERIVED_{issue.code}', metric, issue.message,
        'Repair the expression and metric references.')
    for reference in metric.expression_nodes.filter(node_type='metric_reference'):
      for override in reference.context_overrides.all():
        builder.from_messages('EVALUATION_CONTEXT', override,
          validate_context_override(override).issues,
          'Choose a valid Role, Hierarchy and target Level.')
      try:
        context = reference.time_context
      except ObjectDoesNotExist:
        context = None
      if context is not None:
        _check_time_context(builder, context)
  else:
    builder.add('METRIC_TYPE', metric,
      'Metric type is not BASE or DERIVED.', 'Select a supported Metric type.')
  if not metric.active:
    builder.add('METRIC_RETIRED', metric,
      'Metric is retired.', 'Reactivate it before publication.')
  for behavior in metric.rollup_behaviors.all():
    builder.from_messages('METRIC_ROLLUP', behavior,
      validate_metric_rollup(behavior).issues,
      'Choose a compatible Role or repair its Calendar source contract.')


def _check_time_context(builder, context):
  result = validate_time_context(context)
  for issue in result.issues:
    builder.add(f'TIME_{issue.code}', context, issue.message,
      'Choose a verified Calendar Role, hierarchy and compatible period strategy.')


def validate_semantic_dimension(dimension: SemanticDimension) -> SemanticValidationReport:
  builder = _ReportBuilder()
  _check_dimension(builder, dimension)
  return builder.result()


def validate_semantic_metric(metric: SemanticMetric) -> SemanticValidationReport:
  builder = _ReportBuilder()
  _check_metric(builder, metric)
  return builder.result()


def validate_semantic_model_contract(model: SemanticModel) -> SemanticValidationReport:
  """Publication gate: aggregate existing canonical validators without side effects."""
  builder = _ReportBuilder()
  builder.from_messages('MODEL', model, validate_semantic_model(model).issues,
    'Correct the Fact Dataset, its confirmed Grain, or the Domain.')
  if not model.active:
    builder.add('MODEL_RETIRED', model, 'Semantic Model is retired.',
      'Reactivate the Model before publication.')
  dimensions = {}
  for relationship in model.relationships.select_related('dimension').all():
    builder.from_messages('RELATIONSHIP', relationship,
      validate_semantic_relationship(relationship).issues,
      'Repair Relationship cardinality or the complete Fact-to-Dimension key mapping.')
    if relationship.dimension_id not in dimensions:
      dimensions[relationship.dimension_id] = relationship.dimension
    if resolve_calendar_source(relationship.dimension.source_dataset).definitions:
      builder.from_messages('CALENDAR_ROLE', relationship,
        (item.message for item in validate_calendar_relationship(relationship)),
        'Repair the Calendar relationship key and cardinality.')
  for dimension in dimensions.values():
    _check_dimension(builder, dimension)
  for metric in model.metrics.all():
    _check_metric(builder, metric)
  return builder.result()


def validate_semantic_domain(domain: SemanticDomain) -> SemanticValidationReport:
  builder = _ReportBuilder()
  if not domain.active:
    builder.add('DOMAIN_RETIRED', domain, 'Semantic Domain is retired.',
      'Reactivate the Domain before publication.')
  for model in domain.semantic_models.all():
    for issue in validate_semantic_model_contract(model).issues:
      identity = (issue.code, issue.object_type, issue.object_id, issue.message)
      if identity not in builder.seen:
        builder.seen.add(identity)
        builder.issues.append(issue)
  return builder.result()


def validate_semantic_model_for_publication(model: SemanticModel) -> None:
  validate_semantic_model_contract(model).raise_for_publication()
