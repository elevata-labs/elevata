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

from uuid import uuid4
from unittest.mock import patch

from django.contrib.auth import get_user_model
from django.contrib.auth.models import Permission
from django.test import TestCase, override_settings
from django.urls import reverse

from metadata.models import (
  DatasetGrain, DatasetGrainComponent, SemanticModel, SemanticMetric,
  TargetSchema, TargetDataset, TargetColumn,
)
from metadata.services.semantic_consumer_contract import build_semantic_consumer_contract
from metadata.views_semantic import TMDL_EXPORT_PERMISSIONS


class SemanticConsumerAPITests(TestCase):
  @classmethod
  def setUpTestData(cls):
    schema, _ = TargetSchema.objects.get_or_create(short_name="serving", defaults={
      "schema_name": "serving", "display_name": "Serving",
    })
    fact = TargetDataset.objects.create(target_schema=schema, target_dataset_name="Consumer API Sales")
    field = TargetColumn.objects.create(target_dataset=fact, target_column_name="Amount",
      datatype="INTEGER", ordinal_position=1)
    grain = DatasetGrain.objects.create(target_dataset=fact, status="confirmed")
    DatasetGrainComponent.objects.create(grain=grain, target_column=field)
    cls.model = SemanticModel.objects.create(name="Consumer API Sales", fact_dataset=fact)
    SemanticMetric.objects.create(semantic_model=cls.model, name="Amount", source_column=field,
      base_aggregation="sum", format="integer")
    cls.reader = get_user_model().objects.create_user(username="consumer_api_reader", password="test-password")
    cls.reader.user_permissions.add(*Permission.objects.filter(content_type__app_label="metadata",
      codename__in=[permission.split(".", 1)[1] for permission in TMDL_EXPORT_PERMISSIONS]))
    cls.model_reader = get_user_model().objects.create_user(username="consumer_model_reader", password="test-password")
    cls.model_reader.user_permissions.add(Permission.objects.get(content_type__app_label="metadata",
      codename="view_semanticmodel"))

  def setUp(self):
    self.client.force_login(self.reader)
    self.list_url = reverse("semantic_consumer_models")
    self.contract_url = reverse("semantic_consumer_contract", args=[self.model.logical_key])
    self.validation_url = reverse("semantic_consumer_validation", args=[self.model.logical_key])

  def test_list_uses_portable_keys_and_excludes_retired_models(self):
    retired = SemanticModel.objects.create(name="Retired API Model", fact_dataset=self.model.fact_dataset, active=False)
    response = self.client.get(self.list_url)
    self.assertEqual(response.status_code, 200)
    self.assertEqual(response.json()["contract_version"], "1")
    models = response.json()["models"]
    self.assertIn({"key": str(self.model.logical_key), "name": self.model.name,
      "description": self.model.description}, models)
    self.assertNotIn(str(retired.logical_key), [model["key"] for model in models])
    self.assertEqual([model["key"] for model in models], sorted(model["key"] for model in models))

  def test_contract_matches_canonical_service_without_wrapper(self):
    response = self.client.get(self.contract_url)
    self.assertEqual(response.status_code, 200)
    self.assertEqual(response.json(), build_semantic_consumer_contract(self.model))
    self.assertEqual(response.content, self.client.get(self.contract_url).content)
    self.assertIn("no-store", response["Cache-Control"])
    self.assertEqual(self.client.head(self.contract_url).status_code, 200)

  def test_validation_and_invalid_publication_gate(self):
    self.assertEqual(self.client.get(self.validation_url).json(), {
      "contract_version": "1", "model_key": str(self.model.logical_key), "valid": True, "issues": [],
    })
    self.model.active = False
    self.model.save(update_fields=["active"])
    response = self.client.get(self.contract_url)
    self.assertEqual(response.status_code, 409)
    self.assertEqual(response.json()["error"], "invalid_semantic_contract")
    self.assertNotIn("datasets", response.json())
    report = self.client.get(self.validation_url)
    self.assertEqual(report.status_code, 200)
    self.assertFalse(report.json()["valid"])
    self.assertIn("MODEL_RETIRED", [issue["code"] for issue in report.json()["issues"]])

  def test_unknown_model(self):
    for name in ("semantic_consumer_contract", "semantic_consumer_validation"):
      response = self.client.get(reverse(name, args=[uuid4()]))
      self.assertEqual(response.status_code, 404)
      self.assertEqual(response.json(), {"error": "not_found"})

  def test_read_only_and_non_cacheable(self):
    for url in (self.list_url, self.contract_url, self.validation_url):
      self.assertIn("no-store", self.client.get(url)["Cache-Control"])
      for method in (self.client.post, self.client.put, self.client.patch, self.client.delete):
        self.assertEqual(method(url).status_code, 405)
    self.model.refresh_from_db()
    self.assertTrue(self.model.active)

  def test_requires_full_read_permissions_before_contract_resolution(self):
    self.client.force_login(self.model_reader)
    with patch("metadata.views_semantic_consumer_api.build_semantic_consumer_contract") as build:
      for url in (self.list_url, self.contract_url, self.validation_url):
        response = self.client.get(url)
        self.assertEqual(response.status_code, 403)
        self.assertEqual(response.json(), {"error": "forbidden"})
      build.assert_not_called()

  def test_anonymous_requests_use_existing_login_boundary(self):
    self.client.logout()
    for url in (self.list_url, self.contract_url, self.validation_url):
      self.assertEqual(self.client.get(url).status_code, 302)

  @override_settings(ELEVATA_RUNTIME_MODE="promotion_target")
  def test_promotion_target_does_not_expose_consumer_api(self):
    for url in (self.list_url, self.contract_url, self.validation_url):
      self.assertEqual(self.client.get(url).status_code, 404)
