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

from django.contrib.auth import get_user_model
from django.core.exceptions import ValidationError
from django.test import TestCase, override_settings
from django.urls import reverse

from metadata.models import (
  SemanticDomain, SemanticModel, SemanticMetric, SemanticMetricExpressionNode,
  SemanticDimension, SemanticRelationship, SemanticMetricContextOverride,
  SemanticMetricRollupBehavior, SemanticMetricTimeContext, SemanticHierarchy,
  SemanticRelationshipComponent, TargetDataset, TargetSchema, TargetColumn,
)
from metadata.services.semantic_lifecycle import (
  delete_semantic_model, delete_semantic_metric, delete_semantic_relationship,
  relationship_delete_blockers,
)


@override_settings(ELEVATA_RUNTIME_MODE="authoring")
class SemanticLifecycleTests(TestCase):
  @classmethod
  def setUpTestData(cls):
    schema, _ = TargetSchema.objects.get_or_create(short_name="serving", defaults={
      "schema_name": "serving", "display_name": "Serving",
    })
    cls.fact = TargetDataset.objects.create(target_schema=schema, target_dataset_name="Lifecycle Sales")
    cls.field = TargetColumn.objects.create(target_dataset=cls.fact, target_column_name="Amount", datatype="INTEGER", ordinal_position=1)
    cls.dim_source = TargetDataset.objects.create(target_schema=schema, target_dataset_name="Lifecycle Customer")
    cls.dimension = SemanticDimension.objects.create(name="Lifecycle Customer", source_dataset=cls.dim_source)
    cls.domain = SemanticDomain.objects.create(name="Lifecycle")
    cls.model = SemanticModel.objects.create(name="Lifecycle Sales", domain=cls.domain, fact_dataset=cls.fact)
    cls.other = SemanticModel.objects.create(name="Other Sales", domain=cls.domain, fact_dataset=cls.fact)
    cls.role = SemanticRelationship.objects.create(semantic_model=cls.model, dimension=cls.dimension, role="Customer", cardinality="n_to_1")
    cls.base = SemanticMetric.objects.create(semantic_model=cls.model, name="Amount", source_column=cls.field, base_aggregation="sum")
    cls.derived = SemanticMetric.objects.create(semantic_model=cls.model, name="Share", metric_type="derived")
    cls.node = SemanticMetricExpressionNode.objects.create(metric=cls.derived, node_type="metric_reference", referenced_metric=cls.base)
    cls.context = SemanticMetricContextOverride.objects.create(metric_reference=cls.node, relationship=cls.role, state="remove")
    cls.user = get_user_model().objects.create_superuser(username="lifecycle_author", email="lifecycle@example.test", password="test-password")

  def setUp(self):
    self.client.force_login(self.user)

  def test_relationship_delete_protects_all_metric_dependencies(self):
    self.derived.active = False
    self.derived.save(update_fields=["active"])
    rollup = SemanticMetricRollupBehavior.objects.create(metric=self.base, relationship=self.role, strategy="average")
    hierarchy = SemanticHierarchy.objects.create(dimension=self.dimension, name="Test")
    time = SemanticMetricTimeContext.objects.create(metric_reference=self.node, relationship=self.role, hierarchy=hierarchy)
    url = reverse("semantic_relationship_delete", args=[self.model.pk, self.role.pk])
    detail = reverse("semantic_relationship_detail", args=[self.model.pk, self.role.pk])
    self.assertEqual(self.client.get(url).status_code, 405)
    self.assertEqual(relationship_delete_blockers(self.role), ("Lifecycle Sales · Amount", "Lifecycle Sales · Share"))
    response = self.client.get(detail)
    self.assertContains(response, "Relationship cannot be deleted while referenced by:")
    self.assertContains(response, 'disabled>Delete</button>')
    for dependency in (self.context, time, rollup):
      with self.assertRaises(ValidationError):
        delete_semantic_relationship(self.role)
      self.assertRedirects(self.client.post(url), detail)
      self.assertTrue(type(dependency).objects.filter(pk=dependency.pk).exists())
      dependency.delete()
    self.assertEqual(relationship_delete_blockers(self.role), ())
    self.assertNotContains(self.client.get(detail), 'disabled>Delete</button>')
    key = TargetColumn.objects.create(target_dataset=self.dim_source, target_column_name="Key", datatype="INTEGER")
    mapping = SemanticRelationshipComponent.objects.create(relationship=self.role, source_column=self.field, target_column=key)
    self.assertRedirects(self.client.post(url), reverse("semantic_model_detail", args=[self.model.pk]))
    self.assertFalse(SemanticRelationship.objects.filter(pk=self.role.pk).exists())
    self.assertFalse(SemanticRelationshipComponent.objects.filter(pk=mapping.pk).exists())
    for obj in (self.base, self.derived, self.node, self.dimension, hierarchy, self.fact, self.dim_source, self.field, key):
      self.assertTrue(type(obj).objects.filter(pk=obj.pk).exists())

  def test_relationship_delete_rejects_wrong_model(self):
    self.assertEqual(self.client.post(reverse("semantic_relationship_delete", args=[self.other.pk, self.role.pk])).status_code, 404)

  def test_reference_blocks_metric_even_when_consumer_retired(self):
    self.derived.active = False
    self.derived.save()
    with self.assertRaisesMessage(ValidationError, "Lifecycle Sales · Share"):
      delete_semantic_metric(self.base)
    self.assertTrue(SemanticMetric.objects.filter(pk=self.base.pk).exists())
    self.assertTrue(SemanticMetricContextOverride.objects.filter(pk=self.context.pk).exists())

  def test_delete_derived_then_base_preserves_shared_metadata(self):
    url = reverse("semantic_metric_delete", args=[self.model.pk, self.derived.pk])
    self.assertEqual(self.client.get(url).status_code, 405)
    self.assertRedirects(self.client.post(url), reverse("semantic_model_detail", args=[self.model.pk]))
    self.assertFalse(SemanticMetric.objects.filter(pk=self.derived.pk).exists())
    self.assertFalse(SemanticMetricExpressionNode.objects.filter(pk=self.node.pk).exists())
    self.assertFalse(SemanticMetricContextOverride.objects.filter(pk=self.context.pk).exists())
    self.assertTrue(SemanticMetric.objects.filter(pk=self.base.pk).exists())
    self.client.post(reverse("semantic_metric_delete", args=[self.model.pk, self.base.pk]))
    self.assertFalse(SemanticMetric.objects.filter(pk=self.base.pk).exists())
    self.assertTrue(SemanticRelationship.objects.filter(pk=self.role.pk).exists())
    self.assertTrue(TargetColumn.objects.filter(pk=self.field.pk).exists())

  def test_model_delete_removes_internal_graph_only(self):
    url = reverse("semantic_model_delete", args=[self.model.pk])
    self.assertEqual(self.client.get(url).status_code, 405)
    self.assertRedirects(self.client.post(url), reverse("semantic_catalog"))
    self.assertFalse(SemanticModel.objects.filter(pk=self.model.pk).exists())
    self.assertFalse(SemanticMetric.objects.filter(semantic_model_id=self.model.pk).exists())
    self.assertFalse(SemanticRelationship.objects.filter(pk=self.role.pk).exists())
    self.assertFalse(SemanticMetricContextOverride.objects.filter(pk=self.context.pk).exists())
    for obj in (self.other, self.fact, self.field, self.dim_source, self.dimension, self.domain):
      self.assertTrue(type(obj).objects.filter(pk=obj.pk).exists())

  def test_external_reference_blocks_entire_model_without_partial_deletion(self):
    external = SemanticMetric.objects.create(semantic_model=self.other, name="External", metric_type="derived")
    # Simulate imported inconsistent metadata; normal authoring disallows cross-model references.
    SemanticMetricExpressionNode.objects.create(metric=external, node_type="metric_reference", referenced_metric=self.base)
    with self.assertRaisesMessage(ValidationError, "Other Sales · External"):
      delete_semantic_model(self.model)
    self.assertTrue(SemanticMetricExpressionNode.objects.filter(pk=self.node.pk).exists())
    self.assertTrue(SemanticMetricContextOverride.objects.filter(pk=self.context.pk).exists())
    self.assertTrue(SemanticModel.objects.filter(pk=self.model.pk).exists())

  def test_external_rollup_blocks_model_delete(self):
    external = SemanticMetric.objects.create(semantic_model=self.other, name="Other Amount", source_column=self.field, base_aggregation="sum")
    SemanticMetricRollupBehavior.objects.create(metric=external, relationship=self.role, strategy="average")
    with self.assertRaisesMessage(ValidationError, "Rollup Behavior"):
      delete_semantic_model(self.model)
    self.assertTrue(SemanticMetricExpressionNode.objects.filter(pk=self.node.pk).exists())

  def test_metric_endpoint_rejects_wrong_model_and_referenced_metric(self):
    self.assertEqual(self.client.post(reverse("semantic_metric_delete", args=[self.other.pk, self.base.pk])).status_code, 404)
    url = reverse("semantic_metric_delete", args=[self.model.pk, self.base.pk])
    self.assertRedirects(self.client.post(url), reverse("semantic_metric_detail", args=[self.model.pk, self.base.pk]))
    self.assertTrue(SemanticMetric.objects.filter(pk=self.base.pk).exists())

  @override_settings(ELEVATA_RUNTIME_MODE="promotion_target")
  def test_delete_forbidden_on_promotion_target(self):
    self.assertEqual(self.client.post(reverse("semantic_model_delete", args=[self.model.pk])).status_code, 403)
    self.assertEqual(self.client.post(reverse("semantic_metric_delete", args=[self.model.pk, self.derived.pk])).status_code, 403)
    self.assertEqual(self.client.post(reverse("semantic_relationship_delete", args=[self.model.pk, self.role.pk])).status_code, 403)

  def test_delete_permissions_required(self):
    self.user.is_superuser = False
    self.user.save(update_fields=["is_superuser"])
    self.client.force_login(self.user)
    self.assertEqual(self.client.post(reverse("semantic_model_delete", args=[self.model.pk])).status_code, 403)
    self.assertEqual(self.client.post(reverse("semantic_metric_delete", args=[self.model.pk, self.derived.pk])).status_code, 403)
    self.assertEqual(self.client.post(reverse("semantic_relationship_delete", args=[self.model.pk, self.role.pk])).status_code, 403)
