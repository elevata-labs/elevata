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

from dataclasses import dataclass


METRIC_FORMAT_CHOICES = (
  ("integer", "Integer"), ("decimal", "Decimal"),
  ("currency", "Currency"), ("percentage", "Percentage"),
)


@dataclass(frozen=True)
class PresentationValue:
  value: str = ""
  origin: str = "unspecified"


@dataclass(frozen=True)
class MetricPresentation:
  format: PresentationValue = PresentationValue()
  unit: PresentationValue = PresentationValue()


def resolve_metric_presentation(metric) -> MetricPresentation:
  """Resolve display metadata, not arithmetic or unit conversion.

  Only references and homogeneous addition/subtraction propagate presentation.
  Explicit values win independently. Cyclic or incomplete expressions do not
  supply inferred values. Memoization is local to this resolution.
  """
  memo = {}
  visiting = set()
  empty = MetricPresentation()

  def combine(left, right):
    def common(a, b):
      return PresentationValue(a.value, "inherited") if a.value and a.value == b.value else PresentationValue()
    return MetricPresentation(common(left.format, right.format), common(left.unit, right.unit))

  def inherit(value):
    return PresentationValue(value.value, "inherited") if value.value else PresentationValue()

  def resolve(current):
    key = current.pk
    if key in visiting:
      return empty
    if key in memo:
      return memo[key]
    visiting.add(key)
    derived = empty
    if current.metric_type == "derived" and not (current.format and current.unit):
      nodes = list(current.expression_nodes.select_related("referenced_metric").all())
      children = {}
      for node in nodes:
        children.setdefault(node.parent_id, []).append(node)
      roots = children.get(None, [])
      seen = set()

      def evaluate(node):
        if node.pk in seen:
          return empty
        seen.add(node.pk)
        operands = children.get(node.pk, [])
        if node.node_type == "metric_reference" and node.referenced_metric_id and not operands:
          return resolve(node.referenced_metric)
        if node.node_type in {"add", "subtract"} and len(operands) == 2:
          return combine(evaluate(operands[0]), evaluate(operands[1]))
        return empty

      if len(roots) == 1:
        derived = evaluate(roots[0])
    result = MetricPresentation(
      PresentationValue(current.format, "explicit") if current.format else inherit(derived.format),
      PresentationValue(current.unit, "explicit") if current.unit else inherit(derived.unit),
    )
    visiting.remove(key)
    memo[key] = result
    return result

  return resolve(metric)
