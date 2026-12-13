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
from django.test import TestCase

from metadata.models import (
  DatasetGrain, DatasetGrainComponent, SemanticModel, SemanticMetric,
  SemanticMetricExpressionNode, TargetSchema, TargetDataset, TargetColumn,
)
from metadata.promotion.canonical import canonical_json
from metadata.promotion.snapshot_builder import MetadataIdentityResolver
from metadata.services.semantic_consumer_contract import build_semantic_consumer_contract


class SemanticConsumerContractTests(TestCase):
  @classmethod
  def setUpTestData(cls):
    schema, _ = TargetSchema.objects.get_or_create(short_name="serving", defaults={
      "schema_name": "serving", "display_name": "Serving",
    })
    cls.fact = TargetDataset.objects.create(target_schema=schema, target_dataset_name="Consumer Sales")
    cls.field = TargetColumn.objects.create(target_dataset=cls.fact,
      target_column_name="Amount", datatype="INTEGER", ordinal_position=1)
    grain = DatasetGrain.objects.create(target_dataset=cls.fact, status="confirmed")
    DatasetGrainComponent.objects.create(grain=grain, target_column=cls.field)
    cls.model = SemanticModel.objects.create(name="Consumer Sales", fact_dataset=cls.fact)
    cls.base = SemanticMetric.objects.create(semantic_model=cls.model, name="Amount",
      source_column=cls.field, base_aggregation="sum", format="integer")
    cls.derived = SemanticMetric.objects.create(semantic_model=cls.model,
      name="Referenced Amount", metric_type="derived")
    SemanticMetricExpressionNode.objects.create(metric=cls.derived,
      node_type="metric_reference", referenced_metric=cls.base)

  def test_contract_uses_portable_references_and_effective_presentation(self):
    contract = build_semantic_consumer_contract(self.model)
    resolver = MetadataIdentityResolver()
    field = resolver.object_key_for(self.field)
    self.assertEqual(contract["contract_version"], "1")
    self.assertEqual(contract["model"]["key"], str(self.model.logical_key))
    self.assertEqual(contract["model"]["fact_dataset"], resolver.object_key_for(self.fact))
    self.assertEqual(contract["datasets"][0]["grain"]["components"], [field])
    metrics = {m["key"]: m for m in contract["metrics"]}
    base = metrics[str(self.base.logical_key)]
    derived = metrics[str(self.derived.logical_key)]
    self.assertEqual(base["source_field"], field)
    self.assertEqual(base["additivity"], "additive")
    self.assertEqual(derived["expression_nodes"][0]["metric"], str(self.base.logical_key))
    self.assertEqual(derived["presentation"]["format"], {"value": "integer", "origin": "inherited"})
    self.assertEqual(canonical_json(contract), canonical_json(build_semantic_consumer_contract(self.model)))

  def test_invalid_contract_is_not_exported(self):
    self.model.active = False
    self.model.save()
    with self.assertRaises(ValidationError):
      build_semantic_consumer_contract(self.model)
