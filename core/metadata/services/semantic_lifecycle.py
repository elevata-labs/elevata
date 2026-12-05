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
from django.db import transaction

from metadata.models import (
  SemanticModel, SemanticMetric, SemanticMetricExpressionNode,
  SemanticRelationship, SemanticMetricContextOverride, SemanticMetricTimeContext,
  SemanticMetricRollupBehavior,
)


def _reference_names(nodes):
  return tuple(sorted({f"{model} · {metric}" for model, metric in nodes.values_list(
    "metric__semantic_model__name", "metric__name",
  )}))


def metric_delete_blockers(metric):
  return _reference_names(SemanticMetricExpressionNode.objects.filter(
    referenced_metric_id=metric.pk,
  ).exclude(metric_id=metric.pk))


def relationship_delete_blockers(relationship):
  """List all explicit Metric dependencies, including retired Metrics."""
  names = set()
  for context in (SemanticMetricContextOverride, SemanticMetricTimeContext):
    names.update(_reference_names(SemanticMetricExpressionNode.objects.filter(
      pk__in=context.objects.filter(relationship_id=relationship.pk).values("metric_reference_id"),
    )))
  names.update(f"{model} · {metric}" for model, metric in
    SemanticMetricRollupBehavior.objects.filter(relationship_id=relationship.pk).values_list(
      "metric__semantic_model__name", "metric__name",
    ))
  return tuple(sorted(names))


@transaction.atomic
def delete_semantic_relationship(relationship):
  """Remove a Role and its owned mapping only, never dependent Metrics."""
  SemanticModel.objects.select_for_update().get(pk=relationship.semantic_model_id)
  relationship = SemanticRelationship.objects.select_for_update().filter(pk=relationship.pk).first()
  if relationship is None:
    raise ValidationError("Relationship no longer exists.")
  blockers = relationship_delete_blockers(relationship)
  if blockers:
    raise ValidationError("Relationship cannot be deleted while referenced by: " + ", ".join(blockers))
  relationship.delete()


def model_delete_blockers(model):
  return _reference_names(SemanticMetricExpressionNode.objects.filter(
    referenced_metric__semantic_model_id=model.pk,
  ).exclude(metric__semantic_model_id=model.pk))


def _check_external_children(nodes, **owner):
  # Guard even against malformed imported metadata crossing ownership boundaries.
  if SemanticMetricExpressionNode.objects.filter(parent__in=nodes).exclude(**owner).exists():
    raise ValidationError("Cannot delete: an Expression Node owned by another Metric depends on this expression.")


@transaction.atomic
def delete_semantic_metric(metric):
  """Delete only the selected Metric and its owned expression/context metadata."""
  metric = SemanticMetric.objects.select_for_update().get(pk=metric.pk)
  blockers = metric_delete_blockers(metric)
  if blockers:
    raise ValidationError("Metric cannot be deleted while referenced by: " + ", ".join(blockers))
  nodes = SemanticMetricExpressionNode.objects.filter(metric_id=metric.pk)
  _check_external_children(nodes, metric_id=metric.pk)
  # Explicitly remove owned nodes first: PROTECT also rejects internal references.
  nodes.delete()
  metric.delete()


@transaction.atomic
def delete_semantic_model(model):
  """Delete one owned graph, never its shared datasets or dimensions."""
  model = SemanticModel.objects.select_for_update().get(pk=model.pk)
  list(SemanticMetric.objects.select_for_update().filter(semantic_model_id=model.pk).order_by("pk"))
  list(SemanticRelationship.objects.select_for_update().filter(semantic_model_id=model.pk).order_by("pk"))
  blockers = model_delete_blockers(model)
  if blockers:
    raise ValidationError("Semantic Model cannot be deleted while its Metrics are referenced by: " + ", ".join(blockers))
  nodes = SemanticMetricExpressionNode.objects.filter(metric__semantic_model_id=model.pk)
  _check_external_children(nodes, metric__semantic_model_id=model.pk)
  for context in (SemanticMetricContextOverride, SemanticMetricTimeContext):
    if context.objects.filter(relationship__semantic_model_id=model.pk).exclude(
      metric_reference__metric__semantic_model_id=model.pk,
    ).exists():
      raise ValidationError("Semantic Model cannot be deleted while its Relationships are used by another Model's Metric contexts.")
  if SemanticMetricRollupBehavior.objects.filter(relationship__semantic_model_id=model.pk).exclude(
    metric__semantic_model_id=model.pk,
  ).exists():
    raise ValidationError("Semantic Model cannot be deleted while its Relationships are used by another Model's Rollup Behavior.")
  # Remove owned expressions and their contexts before deleting Metrics and Roles.
  # Django PROTECT does not distinguish internal references in a cascade.
  nodes.delete()
  model.delete()
