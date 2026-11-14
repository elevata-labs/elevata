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
from decimal import Decimal, InvalidOperation

from django.core.exceptions import ValidationError
from django.db import transaction

from metadata.models import SemanticMetric, SemanticMetricExpressionNode


BINARY_OPERATORS = frozenset({"add", "subtract", "multiply", "divide"})
UNARY_OPERATORS = frozenset({"negate"})


@dataclass(frozen=True)
class DerivedMetricIssue:
  code: str
  message: str
  node_key: str = ""


@dataclass(frozen=True)
class DerivedMetricValidationResult:
  valid: bool
  issues: tuple[DerivedMetricIssue, ...]


def validate_derived_metric(metric: SemanticMetric) -> DerivedMetricValidationResult:
  """Validate full tree shape, reference scope, and cross-Metric cycles without mutation."""
  issues = []
  def issue(code, message, node=None):
    issues.append(DerivedMetricIssue(code, message, str(node.logical_key) if node else ""))

  if metric.metric_type != "derived":
    issue("NOT_DERIVED", "Choose a Derived Metric for expression validation.")
    return DerivedMetricValidationResult(False, tuple(issues))
  nodes = list(metric.expression_nodes.select_related("referenced_metric").all())
  if not nodes:
    issue("EXPRESSION_EMPTY", "Add a structured expression to this Derived Metric.")
    return DerivedMetricValidationResult(False, tuple(issues))
  by_id = {node.pk: node for node in nodes}
  children = {}
  roots = []
  for node in nodes:
    if node.parent_id is None:
      roots.append(node)
    elif node.parent_id not in by_id:
      issue("INVALID_PARENT", "Choose an expression parent belonging to the same Metric.", node)
    else:
      children.setdefault(node.parent_id, []).append(node)
    if node.node_type == "metric_reference":
      if not node.referenced_metric_id or node.literal_value is not None:
        issue("REFERENCE_PAYLOAD", "Choose exactly one referenced Metric.", node)
      elif node.referenced_metric.semantic_model_id != metric.semantic_model_id:
        issue("CROSS_MODEL", "Cross-model Metric references are not supported in 4.0.", node)
      elif not node.referenced_metric.active:
        issue("RETIRED_REFERENCE", "Select an active referenced Metric.", node)
    elif node.node_type == "literal":
      if node.literal_value is None or node.referenced_metric_id:
        issue("LITERAL_PAYLOAD", "Enter a numeric literal without a Metric reference.", node)
    elif node.node_type in BINARY_OPERATORS | UNARY_OPERATORS:
      if node.referenced_metric_id or node.literal_value is not None:
        issue("OPERATOR_PAYLOAD", "Arithmetic operators do not carry Metric or literal values.", node)
    else:
      issue("UNKNOWN_NODE", "Choose a supported arithmetic expression operation.", node)
  if len(roots) != 1:
    issue("ROOT_COUNT", "A Derived Metric must have exactly one expression root.")
  visiting = set()
  visited = set()

  def walk(node):
    if node.pk in visiting:
      issue("EXPRESSION_CYCLE", "Expression nodes form a cycle.", node)
      return
    if node.pk in visited:
      return
    visiting.add(node.pk)
    operands = sorted(children.get(node.pk, ()), key=lambda item: item.ordinal_position)
    count = 2 if node.node_type in BINARY_OPERATORS else 1 if node.node_type in UNARY_OPERATORS else 0
    if len(operands) != count:
      issue("OPERAND_COUNT", f"{node.node_type} requires {count} operand(s).", node)
    if [child.ordinal_position for child in operands] != list(range(1, len(operands) + 1)):
      issue("OPERAND_ORDER", "Expression operands must be ordered consecutively from 1.", node)
    for child in operands:
      walk(child)
    visiting.remove(node.pk)
    visited.add(node.pk)

  for root in roots:
    walk(root)
  if len(visited) != len(nodes):
    issue("ORPHAN_NODE", "Some expression nodes are not reachable from the expression root.")

  checked = set()
  path = set()
  def visit(current):
    if current.pk in path:
      issue("METRIC_CYCLE", "Derived Metrics cannot reference themselves directly or indirectly.")
      return
    if current.pk in checked:
      return
    path.add(current.pk)
    if current.metric_type == "derived":
      refs = current.expression_nodes.filter(
        node_type="metric_reference", referenced_metric__isnull=False,
      ).values_list("referenced_metric_id", flat=True)
      for reference_id in refs:
        referenced = SemanticMetric.objects.filter(pk=reference_id).first()
        if referenced:
          visit(referenced)
    path.remove(current.pk)
    checked.add(current.pk)

  visit(metric)
  return DerivedMetricValidationResult(not issues, tuple(issues))


def parse_metric_expression(spec):
  """Validate a small declarative arithmetic tree, not arbitrary SQL or expressions."""
  if not isinstance(spec, dict) or set(spec) - {"type", "metric_id", "value", "operands"}:
    raise ValidationError("Supply a supported structured Metric expression; SQL is not allowed.")
  kind = spec.get("type")
  if kind == "metric_reference" and set(spec) == {"type", "metric_id"}:
    return (kind, spec["metric_id"], None, ())
  if kind == "literal" and set(spec) == {"type", "value"}:
    try:
      value = Decimal(str(spec["value"]))
    except (InvalidOperation, ValueError, TypeError):
      raise ValidationError("Enter a valid numeric Literal.")
    integer_digits = max(0, len(value.as_tuple().digits) + value.as_tuple().exponent)
    if not value.is_finite() or integer_digits > 26 or -value.as_tuple().exponent > 12:
      raise ValidationError("Enter a finite Literal representable as DECIMAL(38,12).")
    return (kind, None, value, ())
  if kind in BINARY_OPERATORS | UNARY_OPERATORS and set(spec) == {"type", "operands"}:
    operands = spec["operands"]
    expected = 2 if kind in BINARY_OPERATORS else 1
    if not isinstance(operands, (list, tuple)) or len(operands) != expected:
      raise ValidationError(f"{kind} requires exactly {expected} operand(s).")
    return (kind, None, None, tuple(parse_metric_expression(child) for child in operands))
  raise ValidationError("Choose a supported Metric Reference, Literal, or arithmetic operator.")


@transaction.atomic
def create_derived_expression(*, metric: SemanticMetric, expression: dict):
  """Create a new expression. Existing trees must be edited with identity-preserving mutations."""
  metric = SemanticMetric.objects.select_for_update().get(pk=metric.pk)
  if metric.metric_type != "derived":
    raise ValidationError("An expression belongs to a Derived Metric.")
  if metric.expression_nodes.exists():
    raise ValidationError("An expression already exists. Edit its nodes without replacing their stable identities.")
  tree = parse_metric_expression(expression)
  reference_ids = set()
  def gather(node):
    if node[0] == "metric_reference":
      reference_ids.add(node[1])
    for child in node[3]:
      gather(child)
  gather(tree)
  references = {item.pk: item for item in SemanticMetric.objects.filter(pk__in=reference_ids)}
  if len(references) != len(reference_ids):
    raise ValidationError("Some referenced Metrics do not exist.")
  for reference in references.values():
    if reference.semantic_model_id != metric.semantic_model_id:
      raise ValidationError("Cross-model Metric references are not supported in 4.0.")
    if not reference.active:
      raise ValidationError("Choose active referenced Metrics.")

  def create(node, parent=None, position=1):
    kind, ref_id, literal, operands = node
    record = SemanticMetricExpressionNode(
      metric=metric, parent=parent, ordinal_position=position, node_type=kind,
      referenced_metric=references.get(ref_id), literal_value=literal,
    )
    record.full_clean()
    record.save()
    for index, operand in enumerate(operands, 1):
      create(operand, record, index)
    return record
  root = create(tree)
  result = validate_derived_metric(metric)
  if not result.valid:
    raise ValidationError([item.message for item in result.issues])
  return root


@transaction.atomic
def create_derived_metric(*, semantic_model, name: str, expression: dict,
    description: str = "", format: str = "", unit: str = "") -> SemanticMetric:
  """Create a Derived Metric and its expression as one atomic metadata mutation."""
  if not (name or "").strip():
    raise ValidationError("Give the Derived Metric a business name.")
  metric = SemanticMetric(
    semantic_model=semantic_model, name=name.strip(), description=description,
    metric_type="derived", source_column=None, base_aggregation="",
    format=format, unit=unit,
  )
  metric.full_clean()
  metric.save()
  create_derived_expression(metric=metric, expression=expression)
  return metric


@transaction.atomic
def update_metric_reference(*, node: SemanticMetricExpressionNode,
    referenced_metric: SemanticMetric) -> SemanticMetricExpressionNode:
  """Preserve stable node identity and context overrides when changing one reference."""
  node = SemanticMetricExpressionNode.objects.select_for_update().get(pk=node.pk)
  if node.node_type != "metric_reference":
    raise ValidationError("Only Metric Reference nodes can change their referenced Metric.")
  if referenced_metric.semantic_model_id != node.metric.semantic_model_id:
    raise ValidationError("Cross-model Metric references are not supported in 4.0.")
  if not referenced_metric.active:
    raise ValidationError("Choose an active referenced Metric.")
  node.referenced_metric = referenced_metric
  node.full_clean()
  node.save()
  result = validate_derived_metric(node.metric)
  if not result.valid:
    raise ValidationError([item.message for item in result.issues])
  return node
