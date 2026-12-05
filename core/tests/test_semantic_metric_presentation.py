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

from types import SimpleNamespace
from unittest import TestCase

from metadata.services.semantic_metric_presentation import resolve_metric_presentation


class Nodes(list):
  def select_related(self, *args):
    return self

  def all(self):
    return self


def metric(pk, fmt="", unit="", nodes=None):
  return SimpleNamespace(pk=pk, metric_type="base" if nodes is None else "derived",
    format=fmt, unit=unit, expression_nodes=Nodes(nodes or []))


def node(pk, kind, parent=None, reference=None):
  return SimpleNamespace(pk=pk, node_type=kind, parent_id=parent,
    referenced_metric=reference, referenced_metric_id=reference.pk if reference else None)


class MetricPresentationTests(TestCase):
  def test_reference_inheritance_tracks_changes_and_respects_override(self):
    base = metric(1, "currency", "EUR")
    derived = metric(2, nodes=[node(1, "metric_reference", reference=base)])
    nested = metric(3, nodes=[node(2, "metric_reference", reference=derived)])
    result = resolve_metric_presentation(nested)
    self.assertEqual((result.format.value, result.unit.value), ("currency", "EUR"))
    self.assertEqual(result.unit.origin, "inherited")
    base.unit = "USD"
    derived.format = "decimal"
    result = resolve_metric_presentation(derived)
    self.assertEqual((result.format.value, result.format.origin), ("decimal", "explicit"))
    self.assertEqual(result.unit.value, "USD")
    self.assertEqual(nested.unit, "")

  def test_arithmetic_only_inherits_matching_values_for_add_subtract(self):
    left, right = metric(1, "currency", "EUR"), metric(2, "currency", "USD")
    for op in ("add", "subtract", "multiply", "divide"):
      with self.subTest(op=op):
        derived = metric(3, nodes=[node(10, op), node(11, "metric_reference", 10, left),
          node(12, "metric_reference", 10, right)])
        result = resolve_metric_presentation(derived)
        self.assertEqual(result.format.value, "currency" if op in ("add", "subtract") else "")
        self.assertEqual(result.unit.value, "")
        right.unit = "EUR"
        self.assertEqual(resolve_metric_presentation(derived).unit.value,
          "EUR" if op in ("add", "subtract") else "")
        right.unit = "USD"

  def test_cycle_and_missing_root_do_not_infer_values(self):
    a, b = metric(1, nodes=[]), metric(2, nodes=[])
    a.expression_nodes.append(node(1, "metric_reference", reference=b))
    b.expression_nodes.append(node(2, "metric_reference", reference=a))
    self.assertEqual(resolve_metric_presentation(a).format.value, "")
    self.assertEqual(resolve_metric_presentation(metric(3, nodes=[])).unit.value, "")
